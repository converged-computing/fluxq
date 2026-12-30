package agentlink

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"path/filepath"
	"testing"
	"time"

	"github.com/converged-computing/fluxq/pkg/identity"
	"github.com/converged-computing/fluxq/pkg/protocol"
	"github.com/converged-computing/fluxq/pkg/queue"
	queuepkg "github.com/converged-computing/fluxq/pkg/queue"
)

type clock struct{ t time.Time }

func (c *clock) now() time.Time { return c.t }

func enrolled(t *testing.T, store Store, c *clock) (*Link, string) {
	t.Helper()
	l := New(store, Config{HeartbeatInterval: 10 * time.Second})
	l.Now = c.now
	secret, _, err := l.Enroll(EnrollRequest{Cluster: "hazel", Manager: "flux"}, "k_owner")
	if err != nil {
		t.Fatal(err)
	}
	pub, _, _ := identity.GenerateKey()
	resp, err := l.Register(protocol.RegisterRequest{Token: secret}, pub)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := l.Register(protocol.RegisterRequest{Token: secret}, pub); err != ErrEnrollment {
		t.Fatalf("a spent token must be refused, got %v", err)
	}
	return l, resp.Agent
}

func signedJob(t *testing.T) *identity.SignedJobspec {
	t.Helper()
	_, priv, _ := identity.GenerateKey()
	s, err := identity.SignJobspec(priv, []byte(`{"version":1}`), identity.SignOptions{})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func msg(t *testing.T, typ protocol.Type, agent string, seq uint64, body any) protocol.Envelope {
	t.Helper()
	env, err := protocol.Pack(typ, agent, seq, time.Now(), body)
	if err != nil {
		t.Fatal(err)
	}
	return env
}

func TestEnrollmentTokenExpires(t *testing.T) {
	c := &clock{time.Now()}
	l := New(NewMemory(), Config{})
	l.Now = c.now
	secret, _, _ := l.Enroll(EnrollRequest{Cluster: "hazel", Manager: "flux", TTL: time.Minute}, "k")
	c.t = c.t.Add(2 * time.Minute)
	pub, _, _ := identity.GenerateKey()
	if _, err := l.Register(protocol.RegisterRequest{Token: secret}, pub); err != ErrEnrollment {
		t.Fatalf("an expired token must be refused, got %v", err)
	}
	if _, _, err := l.Enroll(EnrollRequest{Cluster: "Bad Name!", Manager: "flux"}, "k"); err == nil {
		t.Error("a cluster name that is not a plain identifier must be refused")
	}
}

func TestDeliveryIsExactlyOnceAndResentUntilAcked(t *testing.T) {
	c := &clock{time.Now()}
	l, agent := enrolled(t, NewMemory(), c)
	if _, err := l.Offer("hazel", "w1", 1, nil); err == nil {
		t.Fatal("an unsigned job must never be offered to a site")
	}
	if _, err := l.Offer("hazel", "w1", 1, signedJob(t)); err != nil {
		t.Fatal(err)
	}
	// Offering the same attempt again (a retried dispatch) is not a second offer.
	if _, err := l.Offer("hazel", "w1", 1, signedJob(t)); err != nil {
		t.Fatal(err)
	}
	out, _ := l.Sync(agent, protocol.Batch{}, 0)
	if len(out.Messages) != 1 || out.Messages[0].Seq != 1 {
		t.Fatalf("want exactly one offer with seq 1, got %+v", out.Messages)
	}
	// Not acknowledged: it comes again.
	if out, _ = l.Sync(agent, protocol.Batch{}, 0); len(out.Messages) != 1 {
		t.Fatal("an unacknowledged offer must be resent")
	}
	// The agent accepts; its message is processed once however often it is resent.
	accept := msg(t, protocol.TypeAccept, agent, 1, protocol.Accept{Work: "w1", Attempt: 1, Native: "f1"})
	for i := 0; i < 3; i++ {
		out, err := l.Sync(agent, protocol.Batch{Ack: 1, Messages: []protocol.Envelope{accept}}, 0)
		if err != nil {
			t.Fatal(err)
		}
		if out.Ack != 1 || len(out.Messages) != 0 {
			t.Fatalf("round %d: want ack 1 and an empty outbox, got ack %d and %d messages", i, out.Ack, len(out.Messages))
		}
	}
	if w, _ := l.Status("w1", 1); w.State != queue.Pending || w.Native != "f1" {
		t.Fatalf("want pending as f1, got %s %q", w.State, w.Native)
	}
	// A report cannot move work backwards.
	done := msg(t, protocol.TypeUpdate, agent, 2, protocol.Update{Work: "w1", Attempt: 1, State: protocol.WorkCompleted})
	late := msg(t, protocol.TypeUpdate, agent, 3, protocol.Update{Work: "w1", Attempt: 1, State: protocol.WorkRunning})
	if _, err := l.Sync(agent, protocol.Batch{Ack: 1, Messages: []protocol.Envelope{done, late}}, 0); err != nil {
		t.Fatal(err)
	}
	if w, _ := l.Status("w1", 1); w.State != queue.Completed {
		t.Fatalf("finished work must stay finished, got %s", w.State)
	}
	// New messages continue the numbering after everything acknowledged.
	if _, err := l.Offer("hazel", "w2", 1, signedJob(t)); err != nil {
		t.Fatal(err)
	}
	if out, _ := l.Sync(agent, protocol.Batch{Ack: 1}, 0); len(out.Messages) != 1 || out.Messages[0].Seq != 2 {
		t.Fatalf("want the next offer as seq 2, got %+v", out.Messages)
	}
	// An agent cannot acknowledge what it was never sent.
	if _, err := l.Sync(agent, protocol.Batch{Ack: 999}, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := l.Offer("hazel", "w3", 1, signedJob(t)); err != nil {
		t.Fatal(err)
	}
	if out, _ := l.Sync(agent, protocol.Batch{Ack: 2}, 0); len(out.Messages) != 1 || out.Messages[0].Seq != 3 {
		t.Fatalf("an inflated ack must not skip sequence numbers, got %+v", out.Messages)
	}
}

func TestExpiredOfferAcceptedLateIsCancelled(t *testing.T) {
	c := &clock{time.Now()}
	l, agent := enrolled(t, NewMemory(), c)
	if _, err := l.Offer("hazel", "w1", 1, signedJob(t)); err != nil {
		t.Fatal(err)
	}
	c.t = c.t.Add(l.Config().OfferTTL + time.Second)
	if w, _ := l.Status("w1", 1); w.State != queue.Rejected {
		t.Fatalf("an unanswered offer must expire into a rejection, got %s", w.State)
	}
	// The site did start it, just too late for us to know in time.
	accept := msg(t, protocol.TypeAccept, agent, 1, protocol.Accept{Work: "w1", Attempt: 1, Native: "f9"})
	out, err := l.Sync(agent, protocol.Batch{Ack: 1, Messages: []protocol.Envelope{accept}}, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(out.Messages) != 1 || out.Messages[0].Type != protocol.TypeCancel {
		t.Fatalf("a late accept of a given-up attempt must be answered with a cancel, got %+v", out.Messages)
	}
	if w, _ := l.Status("w1", 1); w.State != queue.Rejected {
		t.Fatalf("the given-up attempt must stay given up, got %s", w.State)
	}
}

func TestLongPollDeliversAnOfferAtOnce(t *testing.T) {
	c := &clock{time.Now()}
	l, agent := enrolled(t, NewMemory(), c)
	// The agent has reported its resources; an agent that has not is answered
	// at once so that it can.
	g := []byte(`{"graph":{"nodes":[],"edges":[]}}`)
	sum := sha256.Sum256(g)
	hbeat := msg(t, protocol.TypeHeartbeat, agent, 0, protocol.Heartbeat{AsOf: c.t,
		Slice: protocol.Slice{Format: "jgf", Hash: hex.EncodeToString(sum[:]), Graph: g}})
	if out, err := l.Sync(agent, protocol.Batch{}, 5*time.Second); err != nil || out.SliceHash != "" {
		t.Fatalf("before a graph is held the poll must return at once with no hash: %v %q", err, out.SliceHash)
	}
	if out, err := l.Sync(agent, protocol.Batch{Messages: []protocol.Envelope{hbeat}}, 0); err != nil || out.SliceHash == "" {
		t.Fatalf("the heartbeat's graph should be taken: %v", err)
	}
	got := make(chan protocol.Batch, 1)
	go func() {
		out, _ := l.Sync(agent, protocol.Batch{}, 5*time.Second)
		got <- out
	}()
	time.Sleep(50 * time.Millisecond) // let the poll park
	start := time.Now()
	if _, err := l.Offer("hazel", "w1", 1, signedJob(t)); err != nil {
		t.Fatal(err)
	}
	select {
	case out := <-got:
		if len(out.Messages) != 1 {
			t.Fatalf("the parked poll should return the offer, got %d messages", len(out.Messages))
		}
		if d := time.Since(start); d > time.Second {
			t.Errorf("the offer should arrive at once, took %s", d)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("a parked poll was not woken by a new offer")
	}
}

func TestStateSurvivesARestart(t *testing.T) {
	ctx := context.Background()
	dsn := "file:" + filepath.Join(t.TempDir(), "q.sqlite3") + "?_txlock=immediate"
	db, err := queuepkg.NewSQLiteDB(dsn)
	if err != nil {
		t.Fatal(err)
	}
	store, err := NewSQLite(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	c := &clock{time.Now()}
	l, agent := enrolled(t, store, c)
	if _, err := l.Offer("hazel", "w1", 1, signedJob(t)); err != nil {
		t.Fatal(err)
	}
	db.Close()

	// A new process.
	db2, err := queuepkg.NewSQLiteDB(dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	store2, _ := NewSQLite(ctx, db2)
	l2 := New(store2, Config{HeartbeatInterval: 10 * time.Second})
	l2.Now = c.now
	restored := 0
	l2.Hooks.AddCluster = func(a Agent) error { restored++; return nil }
	if err := l2.Restore(); err != nil || restored != 1 {
		t.Fatalf("the agent's cluster must come back after a restart: %v restored=%d", err, restored)
	}
	if _, ok := l2.AgentKey(agent); !ok {
		t.Fatal("the agent's key must still be known after a restart")
	}
	out, err := l2.Sync(agent, protocol.Batch{}, 0)
	if err != nil || len(out.Messages) != 1 || out.Messages[0].Type != protocol.TypeOffer {
		t.Fatalf("an undelivered offer must survive a restart: %v %+v", err, out.Messages)
	}
	if ok, why := l2.Placeable("hazel"); ok {
		t.Fatal("after a restart nothing is placed until the agent reports its resources again")
	} else if why == "" {
		t.Error("want a reason")
	}
	if len(store2.AuditTail(10)) == 0 {
		t.Error("the audit trail must be durable")
	}
}

// An enrollment that leaves the scheduler to the agent takes the one the
// agent found, and spends nothing when the agent found none.
func TestRegisterWithTheSchedulerLeftToTheAgent(t *testing.T) {
	l := New(NewMemory(), Config{})
	secret, _, err := l.Enroll(EnrollRequest{Cluster: "site", Manager: protocol.ManagerAuto}, "owner")
	if err != nil {
		t.Fatal(err)
	}
	pub, _, _ := identity.GenerateKey()
	if _, err := l.Register(protocol.RegisterRequest{Token: secret, PublicKey: identity.EncodePublic(pub)}, pub); err == nil {
		t.Fatal("registered with no scheduler named by anyone")
	}
	reg, err := l.Register(protocol.RegisterRequest{Token: secret, PublicKey: identity.EncodePublic(pub), Manager: "slurm"}, pub)
	if err != nil || reg.Manager != "slurm" {
		t.Fatalf("the token should still work, and the site be slurm: %v %+v", err, reg)
	}
	// Where the owner named one, what the agent found does not count.
	secret, _, _ = l.Enroll(EnrollRequest{Cluster: "other", Manager: "flux"}, "owner")
	if reg, err = l.Register(protocol.RegisterRequest{Token: secret, PublicKey: identity.EncodePublic(pub), Manager: "slurm"}, pub); err != nil || reg.Manager != "flux" {
		t.Fatalf("%v %+v", err, reg)
	}
}
