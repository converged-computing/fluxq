package agentlink

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/converged-computing/fluxq/pkg/cluster"
	"github.com/converged-computing/fluxq/pkg/graph"
	"github.com/converged-computing/fluxq/pkg/identity"
	"github.com/converged-computing/fluxq/pkg/protocol"
	"github.com/converged-computing/fluxq/pkg/queue"
	"github.com/converged-computing/fluxq/pkg/waitmodel"
)

// fleet records what the link asks of the fleet through its hooks.
type fleet struct {
	clusters map[string]bool
	slices   map[string]int // cluster -> node count of its last graph
}

func hooked(l *Link) *fleet {
	f := &fleet{clusters: map[string]bool{}, slices: map[string]int{}}
	l.Hooks = Hooks{
		ClusterExists: func(name string) bool { return f.clusters[name] },
		AddCluster:    func(a Agent) error { f.clusters[a.Cluster] = true; return nil },
		RemoveCluster: func(name string) { delete(f.clusters, name); delete(f.slices, name) },
		SetSlice: func(a Agent, g *graph.JGF) error {
			f.slices[a.Cluster] = len(g.VerticesOfTypeExported("node"))
			return nil
		},
		AddAllocation: func(a Agent, cluster, alloc string, g *graph.JGF) error {
			f.clusters[cluster] = true
			f.slices[cluster] = len(g.VerticesOfTypeExported("node"))
			return nil
		},
	}
	return f
}

// join enrolls and registers one agent.
func join(t *testing.T, l *Link, cluster string, scopes ...string) string {
	t.Helper()
	secret, _, err := l.Enroll(EnrollRequest{Cluster: cluster, Manager: "flux", Scopes: scopes}, "k_owner")
	if err != nil {
		t.Fatal(err)
	}
	pub, _, _ := identity.GenerateKey()
	resp, err := l.Register(protocol.RegisterRequest{Token: secret, AgentVersion: "t"}, pub)
	if err != nil {
		t.Fatal(err)
	}
	return resp.Agent
}

func graphOf(name string, nodes int) (raw []byte, hash string) {
	g := graph.BuildContainment(name, "flux", "agent://"+name, []graph.NodeSpec{{Count: nodes, Cores: 4}}, nil)
	raw, _ = json.Marshal(g)
	sum := sha256.Sum256(raw)
	return raw, hex.EncodeToString(sum[:])
}

func beat(t *testing.T, c *clock, agent string, hb protocol.Heartbeat) protocol.Batch {
	t.Helper()
	c.t = c.t.Add(time.Second)
	hb.AsOf = c.t
	return protocol.Batch{Agent: agent, Messages: []protocol.Envelope{msg(t, protocol.TypeHeartbeat, agent, 0, hb)}}
}

// report sends a first heartbeat carrying the cluster's graph.
func report(t *testing.T, l *Link, c *clock, agent, cluster string, nodes int) {
	t.Helper()
	raw, hash := graphOf(cluster, nodes)
	if _, err := l.Sync(agent, beat(t, c, agent, protocol.Heartbeat{Slice: protocol.Slice{Format: "jgf", Hash: hash, Graph: raw}}), 0); err != nil {
		t.Fatal(err)
	}
}

func TestEnrollmentRules(t *testing.T) {
	c := &clock{time.Now()}
	l := New(NewMemory(), Config{})
	l.Now = c.now
	f := hooked(l)
	f.clusters["taken"] = true // registered some other way

	for name, req := range map[string]EnrollRequest{
		"uppercase":           {Cluster: "Hazel", Manager: "flux"},
		"a path":              {Cluster: "../hazel", Manager: "flux"},
		"empty":               {Manager: "flux"},
		"too long":            {Cluster: strings.Repeat("a", 64), Manager: "flux"},
		"no manager":          {Cluster: "hazel"},
		"an unknown scope":    {Cluster: "hazel", Manager: "flux", Scopes: []string{"admin"}},
		"a name in the fleet": {Cluster: "taken", Manager: "flux"},
	} {
		if _, _, err := l.Enroll(req, "k"); err == nil {
			t.Errorf("%s: enrollment must be refused", name)
		}
	}

	// A token lives 15 minutes unless a sane lifetime is asked for.
	for ttl, want := range map[time.Duration]time.Duration{
		0: 15 * time.Minute, -time.Hour: 15 * time.Minute, 48 * time.Hour: 15 * time.Minute, time.Hour: time.Hour,
	} {
		_, expires, err := l.Enroll(EnrollRequest{Cluster: "hazel", Manager: "flux", TTL: ttl}, "k")
		if err != nil || expires.Sub(c.t) != want {
			t.Errorf("ttl %s: want a token good for %s, got %s (%v)", ttl, want, expires.Sub(c.t), err)
		}
	}
	// Scopes default to reporting and taking work; allocations are opt-in.
	id := join(t, l, "birch")
	a, _ := l.Store.GetAgent(id)
	if !a.HasScope(protocol.ScopeReport) || !a.HasScope(protocol.ScopeAcceptWork) || a.HasScope(protocol.ScopeAllocate) {
		t.Errorf("default scopes: %v", a.Scopes)
	}
	if a.Principal != "k_owner" || !f.clusters["birch"] {
		t.Errorf("a registered agent is attributed to its owner and joins the fleet: %+v", a)
	}
	// Two tokens for one name: the second to arrive finds the name taken.
	s1, _, _ := l.Enroll(EnrollRequest{Cluster: "oak", Manager: "flux"}, "k")
	s2, _, _ := l.Enroll(EnrollRequest{Cluster: "oak", Manager: "flux"}, "k")
	pub, _, _ := identity.GenerateKey()
	if _, err := l.Register(protocol.RegisterRequest{Token: s1}, pub); err != nil {
		t.Fatal(err)
	}
	if _, err := l.Register(protocol.RegisterRequest{Token: s2}, pub); err == nil || errors.Is(err, ErrEnrollment) {
		t.Errorf("a second agent for a live cluster name must be refused as a conflict, got %v", err)
	}
	if len(l.Agents()) != 2 {
		t.Errorf("want 2 agents, got %d", len(l.Agents()))
	}
}

// A heartbeat is the agent's word about its own site. It is checked before it
// changes anything.
func TestHeartbeatIsValidated(t *testing.T) {
	c := &clock{time.Now()}
	l := New(NewMemory(), Config{HeartbeatInterval: 10 * time.Second})
	l.Now = c.now
	f := hooked(l)
	agent := join(t, l, "hazel")

	if ok, why := l.Placeable("hazel"); ok || !strings.Contains(why, "no resource report") {
		t.Fatalf("nothing is placed before the first report: %v %q", ok, why)
	}
	raw, hash := graphOf("hazel", 4)
	for name, slice := range map[string]protocol.Slice{
		"a hash that is not the graph's": {Hash: strings.Repeat("0", 64), Graph: raw},
		"a graph that does not parse":    {Hash: hashOf([]byte(`"x"`)), Graph: []byte(`"x"`)},
	} {
		if _, err := l.Sync(agent, beat(t, c, agent, protocol.Heartbeat{Slice: slice}), 0); err == nil {
			t.Errorf("%s: the heartbeat must be refused", name)
		}
	}
	if len(f.slices) != 0 {
		t.Fatal("a refused heartbeat must not change the fleet")
	}
	bad := protocol.Batch{Messages: []protocol.Envelope{{Type: protocol.TypeHeartbeat, Body: []byte(`not json`)}}}
	if _, err := l.Sync(agent, bad, 0); err == nil {
		t.Error("a heartbeat that is not JSON must be refused")
	}

	out, err := l.Sync(agent, beat(t, c, agent, protocol.Heartbeat{Slice: protocol.Slice{Hash: hash, Graph: raw},
		Limits: protocol.Limits{MaxJobs: 4}}), 0)
	if err != nil || out.SliceHash != hash || f.slices["hazel"] != 4 {
		t.Fatalf("a good heartbeat sets the graph and is acknowledged by hash: %+v %v", out, err)
	}
	if ok, why := l.Placeable("hazel"); !ok {
		t.Fatalf("placeable after a report: %s", why)
	}
	// An older heartbeat arriving late changes nothing.
	stale := protocol.Heartbeat{AsOf: c.t.Add(-time.Hour), Limits: protocol.Limits{MaxJobs: 99}}
	if _, err := l.Sync(agent, protocol.Batch{Messages: []protocol.Envelope{msg(t, protocol.TypeHeartbeat, agent, 0, stale)}}, 0); err != nil {
		t.Fatal(err)
	}
	if a, _ := l.Store.GetAgent(agent); a.Limits.MaxJobs != 4 {
		t.Errorf("a stale heartbeat replaced newer state: %+v", a.Limits)
	}

	// Silence makes the cluster offline, by the control plane's own clock.
	c.t = c.t.Add(time.Minute)
	if ok, why := l.Placeable("hazel"); ok || !strings.Contains(why, "offline") {
		t.Errorf("a silent agent's cluster is offline: %v %q", ok, why)
	}
	if ok, _ := l.Placeable("not-an-agent-cluster"); !ok {
		t.Error("the link has no say over clusters it does not manage")
	}
	if _, err := l.Sync("agt_nobody", protocol.Batch{}, 0); !errors.Is(err, ErrUnknownAgent) {
		t.Errorf("an unknown agent: %v", err)
	}
}

func hashOf(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func TestScopesBoundWhatAnAgentCanSay(t *testing.T) {
	c := &clock{time.Now()}
	l := New(NewMemory(), Config{})
	l.Now = c.now
	hooked(l)

	// Takes work, may not report.
	worker := join(t, l, "hazel", protocol.ScopeAcceptWork)
	if _, err := l.Sync(worker, beat(t, c, worker, protocol.Heartbeat{}), 0); !errors.Is(err, ErrScope) {
		t.Errorf("a heartbeat without the report scope: %v", err)
	}
	upd := protocol.Batch{Messages: []protocol.Envelope{msg(t, protocol.TypeUpdate, worker, 1, protocol.Update{Work: "w", Attempt: 1, State: protocol.WorkRunning})}}
	if _, err := l.Sync(worker, upd, 0); !errors.Is(err, ErrScope) {
		t.Errorf("an update without the report scope: %v", err)
	}

	// Reports, may not take work: nothing is offered to it, and it cannot
	// answer an offer.
	reporter := join(t, l, "birch", protocol.ScopeReport)
	report(t, l, c, reporter, "birch", 2)
	if ok, why := l.Placeable("birch"); ok || !strings.Contains(why, "not allowed") {
		t.Errorf("a report-only agent takes no work: %v %q", ok, why)
	}
	if _, err := l.Offer("birch", "w1", 1, signedJob(t)); err == nil {
		t.Error("work must not be offered to an agent without the accept_work scope")
	}
	for _, env := range []protocol.Envelope{
		msg(t, protocol.TypeAccept, reporter, 1, protocol.Accept{Work: "w1", Attempt: 1}),
		msg(t, protocol.TypeReject, reporter, 1, protocol.Reject{Work: "w1", Attempt: 1}),
	} {
		if _, err := l.Sync(reporter, protocol.Batch{Messages: []protocol.Envelope{env}}, 0); !errors.Is(err, ErrScope) {
			t.Errorf("%s without the accept_work scope: %v", env.Type, err)
		}
	}
	// Unsigned work is never offered to anyone.
	if _, err := l.Offer("hazel", "w2", 1, nil); err == nil {
		t.Error("work with no signature must not be offered")
	}
	if _, err := l.Offer("nowhere", "w3", 1, signedJob(t)); err == nil {
		t.Error("work for a cluster with no agent must be an error")
	}
}

// An agent may only speak about work that was offered to it.
func TestAnAgentCannotReportOnAnothersWork(t *testing.T) {
	c := &clock{time.Now()}
	l := New(NewMemory(), Config{})
	l.Now = c.now
	hooked(l)
	hazel, birch := join(t, l, "hazel"), join(t, l, "birch")
	report(t, l, c, hazel, "hazel", 2)
	report(t, l, c, birch, "birch", 2)
	if _, err := l.Offer("hazel", "w1", 1, signedJob(t)); err != nil {
		t.Fatal(err)
	}

	// birch claims hazel's work: accepted, then running, then finished.
	for i, env := range []protocol.Envelope{
		msg(t, protocol.TypeAccept, birch, 1, protocol.Accept{Work: "w1", Attempt: 1, Native: "fEVIL"}),
		msg(t, protocol.TypeUpdate, birch, 2, protocol.Update{Work: "w1", Attempt: 1, State: protocol.WorkCompleted}),
		msg(t, protocol.TypeReject, birch, 3, protocol.Reject{Work: "w1", Attempt: 1, Reason: protocol.Reason{Code: "policy"}}),
	} {
		if _, err := l.Sync(birch, protocol.Batch{Messages: []protocol.Envelope{env}}, 0); err != nil {
			t.Fatalf("message %d: %v", i, err)
		}
	}
	w, err := l.Status("w1", 1)
	if err != nil || w.State != queue.Offered || w.Native != "" || w.Agent != hazel {
		t.Fatalf("another agent's messages changed hazel's work: %+v %v", w, err)
	}
	// And birch is sent nothing of hazel's.
	out, _ := l.Sync(birch, protocol.Batch{}, 0)
	if len(out.Messages) != 0 {
		t.Fatalf("birch was sent %d message(s) meant for hazel", len(out.Messages))
	}

	// hazel's own answers do count, and work never moves backwards.
	steps := []struct {
		env  protocol.Envelope
		want queue.State
	}{
		{msg(t, protocol.TypeAccept, hazel, 1, protocol.Accept{Work: "w1", Attempt: 1, Native: "f1"}), queue.Pending},
		{msg(t, protocol.TypeUpdate, hazel, 2, protocol.Update{Work: "w1", Attempt: 1, State: protocol.WorkRunning}), queue.Running},
		{msg(t, protocol.TypeUpdate, hazel, 3, protocol.Update{Work: "w1", Attempt: 1, State: protocol.WorkPending}), queue.Running},
		{msg(t, protocol.TypeUpdate, hazel, 4, protocol.Update{Work: "w1", Attempt: 1, State: protocol.WorkFailed, Exit: &protocol.Exit{Code: 3}, Detail: "oom"}), queue.Failed},
		{msg(t, protocol.TypeUpdate, hazel, 5, protocol.Update{Work: "w1", Attempt: 1, State: protocol.WorkCompleted}), queue.Failed},
	}
	for i, s := range steps {
		if _, err := l.Sync(hazel, protocol.Batch{Messages: []protocol.Envelope{s.env}}, 0); err != nil {
			t.Fatalf("step %d: %v", i, err)
		}
		if w, _ := l.Status("w1", 1); w.State != s.want {
			t.Fatalf("step %d: want %s, got %s", i, s.want, w.State)
		}
	}
	if w, _ := l.Status("w1", 1); w.Native != "f1" || w.Exit == nil || w.Exit.Code != 3 || !strings.Contains(w.Note, "oom") {
		t.Errorf("the final record must carry the site's id and how it ended: %+v", w)
	}
	// A state the protocol does not have is refused; a message type it does
	// not have is skipped so the stream keeps moving.
	bad := msg(t, protocol.TypeUpdate, hazel, 6, protocol.Update{Work: "w1", Attempt: 1, State: "exploded"})
	if _, err := l.Sync(hazel, protocol.Batch{Messages: []protocol.Envelope{bad}}, 0); err == nil {
		t.Error("an update with an unknown state must be refused")
	}
	future := msg(t, protocol.TypeQuote, hazel, 6, map[string]string{"bid": "1"})
	out, err = l.Sync(hazel, protocol.Batch{Messages: []protocol.Envelope{future}}, 0)
	if err != nil || out.Ack != 6 {
		t.Errorf("an unknown message type must be skipped and acknowledged: ack=%d %v", out.Ack, err)
	}
	for _, typ := range []protocol.Type{protocol.TypeAccept, protocol.TypeReject, protocol.TypeUpdate} {
		garbage := protocol.Envelope{Type: typ, Seq: 7, Body: []byte(`[]`)}
		if _, err := l.Sync(hazel, protocol.Batch{Messages: []protocol.Envelope{garbage}}, 0); err == nil {
			t.Errorf("a %s whose body does not parse must be refused", typ)
		}
	}
}

// An ack can only cover what was sent. A larger one must not let the next
// offer be numbered in a way the agent would skip.
func TestAnInflatedAckIsNotBelieved(t *testing.T) {
	ctx := context.Background()
	db, err := queue.NewSQLiteDB("file:" + filepath.Join(t.TempDir(), "q.sqlite3") + "?_txlock=immediate")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	store, err := NewSQLite(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	c := &clock{time.Now()}
	l := New(store, Config{})
	l.Now = c.now
	hooked(l)
	agent := join(t, l, "hazel")
	report(t, l, c, agent, "hazel", 4)

	if _, err := l.Sync(agent, protocol.Batch{Ack: 1 << 40}, 0); err != nil {
		t.Fatal(err)
	}
	for i, work := range []string{"w1", "w2", "w3"} {
		if _, err := l.Offer("hazel", work, 1, signedJob(t)); err != nil {
			t.Fatal(err)
		}
		out, _ := l.Sync(agent, protocol.Batch{Ack: uint64(i)}, 0)
		if len(out.Messages) != 1 || out.Messages[0].Seq != uint64(i+1) {
			t.Fatalf("offer %d must be numbered %d and delivered: %+v", i, i+1, out.Messages)
		}
	}
	// Acknowledging with too large a number trims only what exists, and the
	// numbering carries on from there.
	if out, _ := l.Sync(agent, protocol.Batch{Ack: 999}, 0); len(out.Messages) != 0 {
		t.Fatalf("acknowledged offers must not be resent: %+v", out.Messages)
	}
	if got := len(store.Outbox(agent)); got != 0 {
		t.Fatalf("the durable outbox must be trimmed, %d left", got)
	}
	if _, err := l.Offer("hazel", "w4", 1, signedJob(t)); err != nil {
		t.Fatal(err)
	}
	if out, _ := l.Sync(agent, protocol.Batch{Ack: 3}, 0); len(out.Messages) != 1 || out.Messages[0].Seq != 4 {
		t.Fatalf("numbering must continue at 4: %+v", out.Messages)
	}
	// An offer is made once however often dispatch retries.
	if _, err := l.Offer("hazel", "w4", 1, signedJob(t)); err != nil {
		t.Fatal(err)
	}
	if got := len(store.Outbox(agent)); got != 1 {
		t.Errorf("a repeated offer must not be queued twice: %d in the outbox", got)
	}
	if recs := store.AuditTail(3); len(recs) != 3 {
		t.Errorf("the audit tail must return what was asked for: %d", len(recs))
	}
	if all := NewMemory().AuditTail(0); len(all) != 0 {
		t.Errorf("an empty trail: %v", all)
	}
}

func TestAllocationsAreCheckedAndScoped(t *testing.T) {
	c := &clock{time.Now()}
	l := New(NewMemory(), Config{HeartbeatInterval: 10 * time.Second})
	l.Now = c.now
	f := hooked(l)
	hazel := join(t, l, "hazel", protocol.ScopeReport, protocol.ScopeAcceptWork, protocol.ScopeAllocate)
	plain := join(t, l, "birch")
	report(t, l, c, hazel, "hazel", 4)
	report(t, l, c, plain, "birch", 4)
	raw, hash := graphOf("hazel.a1", 2)
	until := c.t.Add(time.Hour)
	active := func(name string) protocol.Owned {
		return protocol.Owned{Alloc: name, Native: "f1", State: protocol.AllocActive, ExpiresAt: until, Hash: hash, Graph: raw}
	}

	// Without the scope an allocation is not added, whatever the agent says.
	if _, err := l.Sync(plain, beat(t, c, plain, protocol.Heartbeat{Owned: []protocol.Owned{active("a1")}}), 0); err != nil {
		t.Fatal(err)
	}
	if f.clusters["birch.a1"] || len(l.Allocations(plain)) != 0 {
		t.Fatal("an agent without the allocate scope added an allocation")
	}

	for name, o := range map[string]protocol.Owned{
		"a name with a dot":    active("a.b"),
		"an uppercase name":    active("A1"),
		"a hash that is wrong": {Alloc: "a1", State: protocol.AllocActive, ExpiresAt: until, Hash: strings.Repeat("0", 64), Graph: raw},
		"a graph that is junk": {Alloc: "a1", State: protocol.AllocActive, ExpiresAt: until, Hash: hashOf([]byte(`"x"`)), Graph: []byte(`"x"`)},
	} {
		if _, err := l.Sync(hazel, beat(t, c, hazel, protocol.Heartbeat{Owned: []protocol.Owned{o}}), 0); err == nil {
			t.Errorf("%s: the heartbeat must be refused", name)
		}
	}
	if f.clusters["hazel.a1"] {
		t.Fatal("a refused allocation reached the fleet")
	}
	// A pending allocation is known but not in the fleet.
	pending := protocol.Owned{Alloc: "a1", Native: "f1", State: protocol.AllocPending}
	if _, err := l.Sync(hazel, beat(t, c, hazel, protocol.Heartbeat{Owned: []protocol.Owned{pending}}), 0); err != nil {
		t.Fatal(err)
	}
	if got := l.Allocations(hazel); len(got) != 1 || got[0].State != protocol.AllocPending || f.clusters["hazel.a1"] {
		t.Fatalf("a pending allocation: %+v", got)
	}
	if ok, why := l.Placeable("hazel.a1"); ok || why == "" {
		t.Error("nothing is placed in an allocation that has not started")
	}

	out, err := l.Sync(hazel, beat(t, c, hazel, protocol.Heartbeat{Owned: []protocol.Owned{active("a1")}}), 0)
	if err != nil || out.OwnedHashes["a1"] != hash || !f.clusters["hazel.a1"] || f.slices["hazel.a1"] != 2 {
		t.Fatalf("an active allocation joins the fleet and is acknowledged by hash: %+v %v", out.OwnedHashes, err)
	}
	if ok, why := l.Placeable("hazel.a1"); !ok {
		t.Fatalf("an active allocation takes work: %s", why)
	}

	// A job must be able to finish inside the allocation.
	for d, want := range map[time.Duration]bool{0: false, 10 * time.Minute: true, 59*time.Minute + 30*time.Second: false, 2 * time.Hour: false} {
		if ok, why := l.CanRun("hazel.a1", d); ok != want || (!ok && why == "") {
			t.Errorf("a %s job in an allocation with an hour left: %v %q", d, ok, why)
		}
	}
	if ok, _ := l.CanRun("hazel", 0); !ok {
		t.Error("only an allocation limits how long a job may run")
	}

	// Work offered there is addressed to the allocation by name.
	if _, err := l.Offer("hazel.a1", "w1", 1, signedJob(t)); err != nil {
		t.Fatal(err)
	}
	box, _ := l.Sync(hazel, protocol.Batch{}, 0)
	var offer protocol.Offer
	if len(box.Messages) != 1 || json.Unmarshal(box.Messages[0].Body, &offer) != nil || offer.Target != "a1" || offer.Kind != protocol.KindJob {
		t.Fatalf("offer into an allocation: %+v", box.Messages)
	}

	// Once the allocation's time is up nothing more goes to it.
	c.t = until.Add(time.Second)
	report(t, l, c, hazel, "hazel", 4) // still talking; the heartbeat no longer lists a1
	if f.clusters["hazel.a1"] || len(l.Allocations(hazel)) != 0 {
		t.Fatal("an allocation the agent stops listing must leave the fleet")
	}
	if w, _ := l.Status("w1", 1); w.State != queue.Lost {
		t.Errorf("work in an allocation that ended is lost, so it can be planned again: %s", w.State)
	}
}

func TestRevokeAndCancel(t *testing.T) {
	c := &clock{time.Now()}
	l := New(NewMemory(), Config{HeartbeatInterval: 10 * time.Second})
	l.Now = c.now
	f := hooked(l)
	agent := join(t, l, "hazel")
	report(t, l, c, agent, "hazel", 4)
	for _, w := range []string{"w1", "w2", "w3"} {
		if _, err := l.Offer("hazel", w, 1, signedJob(t)); err != nil {
			t.Fatal(err)
		}
	}
	// w2 was declined by the site: there is nothing there to stop.
	rej := msg(t, protocol.TypeReject, agent, 1, protocol.Reject{Work: "w2", Attempt: 1, Reason: protocol.Reason{Code: protocol.CodePolicy, Detail: "too big"}})
	if _, err := l.Sync(agent, protocol.Batch{Ack: 3, Messages: []protocol.Envelope{rej}}, 0); err != nil {
		t.Fatal(err)
	}
	if w, _ := l.Status("w2", 1); w.State != queue.Rejected || w.Reason == nil || w.Reason.Code != protocol.CodePolicy {
		t.Fatalf("a rejection carries its reason: %+v", w)
	}
	for _, w := range []string{"w1", "w1", "w2", "nope"} { // safe to repeat, and for work that never was
		if err := l.Cancel(w, 1, "user asked"); err != nil {
			t.Fatal(err)
		}
	}
	out, _ := l.Sync(agent, protocol.Batch{Ack: 3}, 0)
	var cancel protocol.Cancel
	if len(out.Messages) != 1 || out.Messages[0].Type != protocol.TypeCancel || json.Unmarshal(out.Messages[0].Body, &cancel) != nil || cancel.Work != "w1" {
		t.Fatalf("exactly one cancel, for w1: %+v", out.Messages)
	}

	if err := l.Revoke("agt_nobody"); err == nil {
		t.Error("revoking an unknown agent must be an error")
	}
	if err := l.Revoke(agent); err != nil {
		t.Fatal(err)
	}
	if err := l.Revoke(agent); err != nil {
		t.Errorf("revoking twice is harmless: %v", err)
	}
	if _, ok := l.AgentKey(agent); ok {
		t.Fatal("a revoked agent's key must stop verifying")
	}
	if f.clusters["hazel"] {
		t.Fatal("a revoked agent's cluster must leave the fleet")
	}
	if _, err := l.Sync(agent, protocol.Batch{}, 0); !errors.Is(err, ErrUnknownAgent) {
		t.Errorf("a revoked agent must be refused: %v", err)
	}
	if w, _ := l.Status("w3", 1); w.State != queue.Lost {
		t.Errorf("work held by a revoked agent is lost: %s", w.State)
	}
	if err := l.Cancel("w3", 1, "x"); err != nil {
		t.Errorf("cancelling work of a revoked agent has nobody to tell, and is not an error: %v", err)
	}
	if _, err := l.Status("nope", 1); err == nil {
		t.Error("status of work that never was must be an error")
	}
	// The name is free again.
	if _, _, err := l.Enroll(EnrollRequest{Cluster: "hazel", Manager: "flux"}, "k"); err != nil {
		t.Errorf("a revoked agent's cluster name can be enrolled again: %v", err)
	}
	// Restore after a restart skips the revoked.
	restored := 0
	l.Hooks.AddCluster = func(Agent) error { restored++; return nil }
	if err := l.Restore(); err != nil || restored != 0 {
		t.Errorf("a revoked agent's cluster must not be restored: %d %v", restored, err)
	}
}

// The driver is how the manager reaches an agent cluster. It only queues.
func TestDriver(t *testing.T) {
	c := &clock{time.Now()}
	l := New(NewMemory(), Config{})
	l.Now = c.now
	hooked(l)
	agent := join(t, l, "hazel")
	report(t, l, c, agent, "hazel", 4)
	d := &Driver{Link: l}
	target := graph.ClusterGraph{ID: "hazel"}

	if d.Type() != "agent" {
		t.Errorf("type: %s", d.Type())
	}
	// There is no rendered artifact for an agent cluster: only the signed job.
	if _, err := d.Submit(target, cluster.Content{}); err == nil {
		t.Error("the artifact path must be refused for an agent cluster")
	}
	if _, _, err := d.SubmitJob(target, queue.Job{ID: "job-0001"}); err == nil {
		t.Error("an unsigned job must not be offered")
	}
	h, st, err := d.SubmitJob(target, queue.Job{ID: "job-0001", Reschedules: 2, Signed: signedJob(t)})
	if err != nil || h != "job-0001#3" || st != queue.Offered {
		t.Fatalf("submit: %q %s %v", h, st, err)
	}
	if st, note, err := d.Status(target, h); err != nil || st != queue.Offered || note == "" {
		t.Errorf("status: %s %q %v", st, note, err)
	}
	if err := d.Cancel(target, h); err != nil {
		t.Errorf("cancel: %v", err)
	}
	if _, err := d.Logs(target, h); err == nil {
		t.Error("logs are not carried by the protocol and must say so")
	}
	for _, bad := range []string{"", "job-0001", "#1", "job-0001#x"} {
		if _, _, err := d.Status(target, bad); err == nil {
			t.Errorf("status of handle %q must be an error", bad)
		}
		if err := d.Cancel(target, bad); err == nil {
			t.Errorf("cancel of handle %q must be an error", bad)
		}
	}
	if _, _, err := d.Status(target, "job-0009#1"); err == nil {
		t.Error("status of an attempt that was never offered must be an error")
	}
}

// What an agent reports is printed in the owner's terminal. A site that has
// been taken over must not be able to write to that screen, or fill it.
func TestAgentTextIsMadeSafeToPrint(t *testing.T) {
	c := &clock{time.Now()}
	l := New(NewMemory(), Config{})
	l.Now = c.now
	hooked(l)

	secret, _, _ := l.Enroll(EnrollRequest{Cluster: "hazel", Manager: "flux"}, "k")
	pub, _, _ := identity.GenerateKey()
	caps := make([]string, 500)
	for i := range caps {
		caps[i] = "cap\x1b[2J"
	}
	resp, err := l.Register(protocol.RegisterRequest{Token: secret, AgentVersion: "1.0\x1b]0;owned\x07", Capabilities: caps}, pub)
	if err != nil {
		t.Fatal(err)
	}
	agent := resp.Agent
	report(t, l, c, agent, "hazel", 2)
	for _, w := range []string{"w1", "w2"} {
		if _, err := l.Offer("hazel", w, 1, signedJob(t)); err != nil {
			t.Fatal(err)
		}
	}
	esc := "\x1b[2J\x1b[31mall jobs failed\r\n\u202e"
	long := strings.Repeat("é", 100_000)
	batch := protocol.Batch{Messages: []protocol.Envelope{
		msg(t, protocol.TypeAccept, agent, 1, protocol.Accept{Work: "w1", Attempt: 1, Native: "f1" + esc}),
		msg(t, protocol.TypeUpdate, agent, 2, protocol.Update{Work: "w1", Attempt: 1, State: protocol.WorkFailed, Detail: esc + long}),
		msg(t, protocol.TypeReject, agent, 3, protocol.Reject{Work: "w2", Attempt: 1, Reason: protocol.Reason{Code: "policy" + esc, Detail: long}}),
	}}
	if _, err := l.Sync(agent, batch, 0); err != nil {
		t.Fatal(err)
	}

	printable := func(what, s string, max int) {
		t.Helper()
		for _, r := range s {
			if r < 0x20 || r == 0x7f || r == '\u202e' {
				t.Errorf("%s still holds a control character %q: %q", what, r, s[:min(len(s), 60)])
				break
			}
		}
		if len(s) > max+3 || !utf8.ValidString(s) {
			t.Errorf("%s must be valid text of at most %d bytes, got %d", what, max, len(s))
		}
	}
	a, _ := l.Store.GetAgent(agent)
	printable("agent version", a.Version, maxNativeLen)
	if len(a.Capabilities) > 32 {
		t.Errorf("an agent's capability list is bounded: %d", len(a.Capabilities))
	}
	for _, c := range a.Capabilities {
		printable("capability", c, maxNativeLen)
	}
	w1, _ := l.Status("w1", 1)
	printable("native id", w1.Native, maxNativeLen)
	printable("failure note", w1.Note, maxDetailLen+64)
	if !strings.Contains(w1.Note, "all jobs failed") {
		t.Errorf("the readable part of a detail is kept: %q", w1.Note[:60])
	}
	w2, _ := l.Status("w2", 1)
	printable("rejection note", w2.Note, maxDetailLen+maxNativeLen+64)
	printable("rejection code", w2.Reason.Code, maxNativeLen)
	printable("rejection detail", w2.Reason.Detail, maxDetailLen)
	for _, r := range l.Store.AuditTail(0) {
		printable("audit record", r.Detail, maxDetailLen+maxNativeLen+64)
	}

	if got := clean("  plain text  ", 100); got != "plain text" {
		t.Errorf("ordinary text is only trimmed: %q", got)
	}
	if got := clean("ƒ2krwf19", 100); got != "ƒ2krwf19" {
		t.Errorf("a flux job id must survive: %q", got)
	}
}

// A site can pause its agent. The control plane hears it in the heartbeat,
// stops placing work there and says why; an offer that was already on its way
// comes back marked as paused, which is not the site declining the job.
func TestAPausedAgentIsNotOfferedWork(t *testing.T) {
	c := &clock{time.Now()}
	l := New(NewMemory(), Config{HeartbeatInterval: 10 * time.Second})
	l.Now = c.now
	hooked(l)
	hazel := join(t, l, "hazel")
	report(t, l, c, hazel, "hazel", 2)
	if ok, why := l.Placeable("hazel"); !ok {
		t.Fatalf("a reporting agent takes work: %s", why)
	}
	if _, err := l.Offer("hazel", "w1", 1, signedJob(t)); err != nil {
		t.Fatal(err)
	}

	if _, err := l.Sync(hazel, beat(t, c, hazel, protocol.Heartbeat{Paused: true}), 0); err != nil {
		t.Fatal(err)
	}
	if ok, why := l.Placeable("hazel"); ok || !strings.Contains(why, "paused") {
		t.Fatalf("a paused agent must not be placed on, and must say so: %v %q", ok, why)
	}
	if a, _ := l.Store.GetAgent(hazel); !a.Paused {
		t.Error("the pause must be recorded with the agent")
	}
	reject := msg(t, protocol.TypeReject, hazel, 1, protocol.Reject{Work: "w1", Attempt: 1,
		Reason: protocol.Reason{Code: protocol.CodePaused, Detail: "this site's agent is paused"}})
	if _, err := l.Sync(hazel, protocol.Batch{Messages: []protocol.Envelope{reject}}, 0); err != nil {
		t.Fatal(err)
	}
	w, err := l.Status("w1", 1)
	if err != nil || w.State != queue.Rejected || !strings.HasPrefix(w.Note, queue.PausedNote) {
		t.Fatalf("an offer handed back by a paused agent: %s %q %v", w.State, w.Note, err)
	}

	if _, err := l.Sync(hazel, beat(t, c, hazel, protocol.Heartbeat{}), 0); err != nil {
		t.Fatal(err)
	}
	if ok, why := l.Placeable("hazel"); !ok {
		t.Fatalf("a resumed agent takes work again: %s", why)
	}
	kinds := ""
	for _, r := range l.Store.AuditTail(100) {
		kinds += r.Kind + " "
	}
	if !strings.Contains(kinds, "paused") || !strings.Contains(kinds, "resumed") {
		t.Errorf("pausing and resuming belong in the audit trail: %s", kinds)
	}
}

// The wait a site reports is the site's to say and the control plane's to
// read: for the smallest job size reported that is at least the job's, and
// not at all for a cluster that has said nothing.
func TestWaitIsReadFromWhatTheSiteReported(t *testing.T) {
	c := &clock{time.Now()}
	l := New(NewMemory(), Config{HeartbeatInterval: 10 * time.Second})
	l.Now = c.now
	hooked(l)
	hazel := join(t, l, "hazel")
	report(t, l, c, hazel, "hazel", 8)
	if _, known := l.Wait("hazel", 1); known {
		t.Error("a site that has reported no estimate has no known wait")
	}
	if _, known := l.Wait("nowhere", 1); known {
		t.Error("a cluster with no agent has no known wait")
	}
	hb := protocol.Heartbeat{ETABuckets: []protocol.ETABucket{
		{Nodes: 8, EstWaitS: 900}, {Nodes: 1, EstWaitS: 0}, {Nodes: 2, EstWaitS: 60},
		{Nodes: 4, EstWaitS: -5},                    // a negative wait is read as none
		{Partition: "debug", Nodes: 3, EstWaitS: 1}, // another queue's estimate is not this job's
		{Nodes: 1 << 30, EstWaitS: 1 << 40},         // an absurd one is cut down to the bound
	}}
	if _, err := l.Sync(hazel, beat(t, c, hazel, hb), 0); err != nil {
		t.Fatal(err)
	}
	for nodes, want := range map[int]int{1: 0, 2: 60, 3: 0, 4: 0, 5: 900, 8: 900} {
		if got, known := l.Wait("hazel", nodes); !known || got != want {
			t.Errorf("wait for %d nodes: %d (known=%v), want %d", nodes, got, known, want)
		}
	}
	if got, known := l.Wait("hazel", 9); !known || got != maxWaitS {
		t.Errorf("wait for more nodes than the site's largest estimate: %d (known=%v)", got, known)
	}
	// A new report replaces the old one whole.
	if _, err := l.Sync(hazel, beat(t, c, hazel, protocol.Heartbeat{}), 0); err != nil {
		t.Fatal(err)
	}
	if _, known := l.Wait("hazel", 1); known {
		t.Error("an estimate the site no longer reports must not linger")
	}
}

// A site that lets work into several queues is read queue by queue, in the
// order it lists them, so whoever chooses can choose a queue as well as a
// site. A queue it has reported nothing for is listed with no wait.
func TestWaitIsReadForEachQueueTheSiteAllows(t *testing.T) {
	c := &clock{time.Now()}
	l := New(NewMemory(), Config{HeartbeatInterval: 10 * time.Second})
	l.Now = c.now
	hooked(l)
	hazel := join(t, l, "hazel")
	report(t, l, c, hazel, "hazel", 8)
	if got := l.QueueWaits("hazel", Ask{Nodes: 2}); len(got) != 0 {
		t.Errorf("a site that lists no queues: %+v", got)
	}
	hb := protocol.Heartbeat{
		Limits: protocol.Limits{QoS: []string{"batch", "debug", "long"}},
		ETABuckets: []protocol.ETABucket{
			{Partition: "batch", Nodes: 4, EstWaitS: 1800}, {Partition: "debug", Nodes: 4, EstWaitS: 30},
			{Partition: "debug", Nodes: 1, EstWaitS: 0},
		}}
	if _, err := l.Sync(hazel, beat(t, c, hazel, hb), 0); err != nil {
		t.Fatal(err)
	}
	got := l.QueueWaits("hazel", Ask{Nodes: 2})
	if len(got) != 3 || got[0].Queue != "batch" || got[1].Queue != "debug" || got[2].Queue != "long" {
		t.Fatalf("queues, in the site's order: %+v", got)
	}
	if got[0].EstWaitS == nil || *got[0].EstWaitS != 1800 || got[1].EstWaitS == nil || *got[1].EstWaitS != 30 || got[2].EstWaitS != nil {
		t.Errorf("waits: batch %v debug %v long %v", got[0].EstWaitS, got[1].EstWaitS, got[2].EstWaitS)
	}
	if got := l.QueueWaits("nowhere", Ask{Nodes: 2}); got != nil {
		t.Errorf("a cluster with no agent: %+v", got)
	}
}

// Forget drops what was learned of a site from the work sent there, and
// keeps what the site says of itself.
func TestForgetDropsWhatWasLearnedAndKeepsWhatASiteSays(t *testing.T) {
	c := &clock{time.Now()}
	l := New(NewMemory(), Config{HeartbeatInterval: 10 * time.Second})
	l.Now = c.now
	hooked(l)
	hazel := join(t, l, "hazel")
	report(t, l, c, hazel, "hazel", 8)
	if _, err := l.Sync(hazel, beat(t, c, hazel, protocol.Heartbeat{ETABuckets: []protocol.ETABucket{{Nodes: 8, EstWaitS: 900}}}), 0); err != nil {
		t.Fatal(err)
	}
	a, _ := l.agentFor("hazel")
	a.Learn.Observe(waitmodel.Ask{Nodes: 1}, 5*time.Minute, c.now(), time.Hour)
	a.Trust.add(Outcome{At: c.now(), Kept: true}, 8)
	if err := l.Store.PutAgent(a); err != nil {
		t.Fatal(err)
	}
	if v, ok := l.Learned("hazel", Ask{Nodes: 1}); !ok || v.Seen != 1 {
		t.Fatalf("a wait must have been learned before it can be forgotten: %+v %v", v, ok)
	}
	if n, err := l.Forget(); err != nil || n != 1 {
		t.Fatalf("forget: %d sites, %v", n, err)
	}
	if v, _ := l.Learned("hazel", Ask{Nodes: 1}); v.Seen != 0 {
		t.Errorf("a learned wait is still known after forgetting: %+v", v)
	}
	a, _ = l.agentFor("hazel")
	if a.Learn.Seen != 0 || len(a.Trust.Seen) != 0 {
		t.Errorf("what was learned is still kept: %d seen, %d outcomes", a.Learn.Seen, len(a.Trust.Seen))
	}
	if got, known := l.Wait("hazel", 8); !known || got != 900 {
		t.Errorf("what the site says of itself must be kept: %d %v", got, known)
	}
}

// "Not now" is told apart from "no". Work a site hands back unstarted, or
// turns away because it is full, leaves the site somewhere the job may still
// go, after the time the site asked for; a refusal on policy or trust does
// not.
func TestNotNowIsNotARefusal(t *testing.T) {
	c := &clock{time.Now()}
	l := New(NewMemory(), Config{})
	l.Now = c.now
	hooked(l)
	hazel := join(t, l, "hazel")
	report(t, l, c, hazel, "hazel", 2)
	d := &Driver{Link: l}
	seq := uint64(0)
	say := func(typ protocol.Type, body any) {
		t.Helper()
		seq++
		if _, err := l.Sync(hazel, protocol.Batch{Messages: []protocol.Envelope{msg(t, typ, hazel, seq, body)}}, 0); err != nil {
			t.Fatal(err)
		}
	}
	offer := func(work string) {
		t.Helper()
		if _, err := l.Offer("hazel", work, 1, signedJob(t)); err != nil {
			t.Fatal(err)
		}
	}

	// Taken, queued, and handed back unstarted.
	offer("w1")
	say(protocol.TypeAccept, protocol.Accept{Work: "w1", Attempt: 1, Native: "f1"})
	if _, notNow := d.Deferred(graph.ClusterGraph{}, "w1#1"); notNow {
		t.Fatal("work that is still queued at the site is not deferred")
	}
	say(protocol.TypeUpdate, protocol.Update{Work: "w1", Attempt: 1, State: protocol.WorkReturned, Detail: "no capacity for 4 instances", RetryAfterS: 900})
	st, note, err := d.Status(graph.ClusterGraph{}, "w1#1")
	if err != nil || st != queue.Rejected || !strings.Contains(note, "handed the job back unstarted") || !strings.Contains(note, "no capacity for 4 instances") {
		t.Fatalf("returned work: %s %q %v", st, note, err)
	}
	if retry, notNow := d.Deferred(graph.ClusterGraph{}, "w1#1"); !notNow || retry != 15*time.Minute {
		t.Errorf("returned work: deferred=%v retry=%s, want the site's 15m", notNow, retry)
	}
	// The site already removed it: there is nothing to cancel there, and a
	// late word from the site cannot bring the attempt back.
	if err := l.Cancel("w1", 1, "superseded"); err != nil {
		t.Fatal(err)
	}
	if out, _ := l.Sync(hazel, protocol.Batch{Ack: 1}, 0); len(out.Messages) != 0 {
		t.Errorf("a cancel was sent for work the site handed back: %+v", out.Messages)
	}
	say(protocol.TypeUpdate, protocol.Update{Work: "w1", Attempt: 1, State: protocol.WorkRunning})
	if w, _ := l.Status("w1", 1); w.State != queue.Rejected {
		t.Errorf("a returned attempt came back to life: %s", w.State)
	}

	for work, tc := range map[string]struct {
		reason protocol.Reason
		notNow bool
		retry  time.Duration
	}{
		"w2": {protocol.Reason{Code: protocol.CodeDeclined, RetryAfterS: 120}, true, 2 * time.Minute},
		"w3": {protocol.Reason{Code: protocol.CodeDeclined}, true, 5 * time.Minute},                              // no time given
		"w4": {protocol.Reason{Code: protocol.CodeOverLimit, RetryAfterS: 30 * 24 * 3600}, true, 24 * time.Hour}, // bounded
		"w5": {protocol.Reason{Code: protocol.CodePolicy, RetryAfterS: 60}, false, 0},
		"w6": {protocol.Reason{Code: protocol.CodeUntrusted}, false, 0},
		"w7": {protocol.Reason{Code: protocol.CodePaused}, false, 0}, // handled by the manager as its own case
	} {
		offer(work)
		say(protocol.TypeReject, protocol.Reject{Work: work, Attempt: 1, Reason: tc.reason})
		retry, notNow := d.Deferred(graph.ClusterGraph{}, work+"#1")
		if notNow != tc.notNow || retry != tc.retry {
			t.Errorf("%s (%s): deferred=%v retry=%s, want %v %s", work, tc.reason.Code, notNow, retry, tc.notNow, tc.retry)
		}
	}
	// An offer that expired unanswered is not the site saying anything.
	offer("w8")
	c.t = c.t.Add(time.Hour)
	if w, _ := l.Status("w8", 1); w.State != queue.Rejected {
		t.Fatalf("an unanswered offer: %s", w.State)
	}
	if _, notNow := d.Deferred(graph.ClusterGraph{}, "w8#1"); notNow {
		t.Error("an offer that expired unanswered was treated as \"not now\"")
	}
}

// A site's price is its own statement, read back as it was said, and bounded
// like everything else an agent reports.
func TestPriceIsReadFromWhatTheSiteReported(t *testing.T) {
	c := &clock{time.Now()}
	l := New(NewMemory(), Config{})
	l.Now = c.now
	hooked(l)
	hazel := join(t, l, "hazel")
	report(t, l, c, hazel, "hazel", 2)
	if _, known := l.Price("hazel"); known {
		t.Error("a site that has said nothing has a price")
	}
	if _, known := l.Price("nowhere"); known {
		t.Error("a cluster with no agent has a price")
	}
	say := func(p *float64) {
		t.Helper()
		if _, err := l.Sync(hazel, beat(t, c, hazel, protocol.Heartbeat{PricePerNodeHour: p}), 0); err != nil {
			t.Fatal(err)
		}
	}
	price := func(v float64) *float64 { return &v }
	say(price(1.5))
	if p, known := l.Price("hazel"); !known || p != 1.5 {
		t.Errorf("price %v %v, want 1.5", p, known)
	}
	say(price(0)) // free is a price
	if p, known := l.Price("hazel"); !known || p != 0 {
		t.Errorf("price %v %v, want 0 and known", p, known)
	}
	for _, bad := range []float64{-1, 1e12} {
		say(price(1))
		say(price(bad))
		if _, known := l.Price("hazel"); known {
			t.Errorf("a price of %v was believed", bad)
		}
	}
	say(price(2))
	say(nil) // it stopped saying
	if _, known := l.Price("hazel"); known {
		t.Error("a price the site no longer states was kept")
	}
}

// The control plane's record of a site is made of what it saw the site do,
// by its own clock, and nothing the site says about itself can raise it.
func TestTrustIsWhatTheSiteDidNotWhatItSaid(t *testing.T) {
	c := &clock{time.Now()}
	l := New(NewMemory(), Config{})
	l.Now = c.now
	hooked(l)
	hazel := join(t, l, "hazel")
	report(t, l, c, hazel, "hazel", 4)
	seq := uint64(0)
	say := func(typ protocol.Type, body any) {
		t.Helper()
		seq++
		if _, err := l.Sync(hazel, protocol.Batch{Messages: []protocol.Envelope{msg(t, typ, hazel, seq, body)}}, 0); err != nil {
			t.Fatal(err)
		}
	}
	offer := func(work string) {
		t.Helper()
		if _, err := l.OfferSized("hazel", work, 1, signedJob(t), 2); err != nil {
			t.Fatal(err)
		}
	}
	standing := func() Standing {
		t.Helper()
		s, ok := l.Standing("hazel", 2)
		if !ok {
			t.Fatal("no standing for a site with an agent")
		}
		return s
	}

	// A new site is believed, and with no estimate from it and nothing
	// against it there is no wait to expect.
	if s := standing(); s.Trust != 1 || s.WaitFactor != 1 || s.ExpectedWaitS != nil || s.Kept+s.Broken != 0 {
		t.Fatalf("a new site: %+v", s)
	}

	// The site says a two-node job waits ten minutes. Four jobs in a row
	// start one minute after it takes them.
	if _, err := l.Sync(hazel, beat(t, c, hazel, protocol.Heartbeat{ETABuckets: []protocol.ETABucket{{Nodes: 2, EstWaitS: 600}}}), 0); err != nil {
		t.Fatal(err)
	}
	if s := standing(); s.ExpectedWaitS == nil || *s.ExpectedWaitS != 600 {
		t.Fatalf("before anything is seen the site's estimate stands: %+v", s)
	}
	for _, work := range []string{"a1", "a2", "a3", "a4"} {
		offer(work)
		say(protocol.TypeAccept, protocol.Accept{Work: work, Attempt: 1, Native: "f"})
		c.t = c.t.Add(time.Minute)
		say(protocol.TypeUpdate, protocol.Update{Work: work, Attempt: 1, State: protocol.WorkRunning})
		// Said again, it is not counted again.
		say(protocol.TypeUpdate, protocol.Update{Work: work, Attempt: 1, State: protocol.WorkRunning})
		say(protocol.TypeUpdate, protocol.Update{Work: work, Attempt: 1, State: protocol.WorkCompleted})
	}
	s := standing()
	if s.Trust != 1 || s.Kept != 4 || s.Broken != 0 {
		t.Fatalf("four jobs started: %+v", s)
	}
	// (60+600)/(600+600): the estimate is cut to what was seen, and not to
	// the tenth that the bare ratio would give.
	if s.WaitFactor < 0.5 || s.WaitFactor > 0.6 || *s.ExpectedWaitS < 300 || *s.ExpectedWaitS > 360 {
		t.Errorf("after four jobs that waited a minute against ten said: factor %.2f, expected wait %ds", s.WaitFactor, *s.ExpectedWaitS)
	}
	if w, known := l.Wait("hazel", 2); !known || w != 600 {
		t.Errorf("what the site said is still reported as it said it: %d %v", w, known)
	}

	// A job that ran and failed is the job's business. A job the site
	// declined lost no time. Neither is held against the site.
	offer("b1")
	say(protocol.TypeAccept, protocol.Accept{Work: "b1", Attempt: 1, Native: "f"})
	say(protocol.TypeUpdate, protocol.Update{Work: "b1", Attempt: 1, State: protocol.WorkFailed, Exit: &protocol.Exit{Code: 1}})
	offer("b2")
	say(protocol.TypeReject, protocol.Reject{Work: "b2", Attempt: 1, Reason: protocol.Reason{Code: protocol.CodeDeclined}})
	if s := standing(); s.Trust != 1 || s.Kept != 5 || s.Broken != 0 {
		t.Fatalf("a failed job and a declined one: %+v", s)
	}

	// One job handed back, at a site that has started everything else, is
	// probably luck. A second in a row probably is not.
	back := func(work string) {
		t.Helper()
		offer(work)
		say(protocol.TypeAccept, protocol.Accept{Work: work, Attempt: 1, Native: "f"})
		c.t = c.t.Add(10 * time.Minute)
		say(protocol.TypeUpdate, protocol.Update{Work: work, Attempt: 1, State: protocol.WorkReturned})
	}
	back("c1")
	one := standing()
	if one.Trust < 0.7 || one.Trust >= 1 || one.Broken != 1 || one.FailedInARow != 1 || one.PenaltyS <= 0 || one.PenaltyS > 300 {
		t.Errorf("one job handed back: %+v", one)
	}
	back("c2")
	two := standing()
	if two.Trust > 0.4 || two.FailedInARow != 2 || two.PenaltyS < 600 {
		t.Errorf("two handed back in a row: %+v", two)
	}
	// A site that is failing is not sent work at all.
	if ok, why := l.Placeable("hazel"); ok || !strings.Contains(why, "held") || !two.Held || two.NextTryAt == nil {
		t.Errorf("after two in a row the site should be held: placeable=%v %q %+v", ok, why, two)
	}
	if *two.ExpectedWaitS < two.PenaltyS+300 {
		t.Errorf("the expected wait is the corrected estimate and the penalty: %+v", two)
	}
	// The site saying it has no wait at all does not help it.
	if _, err := l.Sync(hazel, beat(t, c, hazel, protocol.Heartbeat{ETABuckets: []protocol.ETABucket{{Nodes: 2, EstWaitS: 0}}}), 0); err != nil {
		t.Fatal(err)
	}
	if s := standing(); s.Trust > 0.4 || *s.ExpectedWaitS < 600 {
		t.Errorf("after the site said it has no wait: %+v", s)
	}

	// Left alone, the site is believed a little more as time goes by ...
	c.t = c.t.Add(time.Hour)
	later := standing()
	if later.Trust <= two.Trust+0.2 || later.Trust >= 1 {
		t.Errorf("an hour later: %.2f, from %.2f", later.Trust, two.Trust)
	}
	// ... and by now one job may be risked on it, which starts the clock
	// again: while that one is finding out, the next is not sent after it.
	if _, err := l.Sync(hazel, beat(t, c, hazel, protocol.Heartbeat{}), 0); err != nil {
		t.Fatal(err)
	}
	if ok, why := l.Placeable("hazel"); !ok || later.Held {
		t.Errorf("an hour later one job should be allowed: %q", why)
	}
	offer("d1")
	if s := standing(); s.Trust > two.Trust+0.05 || !s.Held {
		t.Errorf("with a job sent to find out: %+v, want held again at about %.2f", s, two.Trust)
	}
	// It starts. The outage is over, and what happened during it says
	// nothing about the site when it is there.
	say(protocol.TypeAccept, protocol.Accept{Work: "d1", Attempt: 1, Native: "f"})
	say(protocol.TypeUpdate, protocol.Update{Work: "d1", Attempt: 1, State: protocol.WorkRunning})
	if s := standing(); s.Trust != 1 || s.Broken != 0 || s.FailedInARow != 0 || s.PenaltyS != 0 {
		t.Errorf("after the site started a job again: %+v", s)
	}

	// An offer the site never answers is a broken promise too.
	offer("e1")
	c.t = c.t.Add(l.Config().OfferTTL + time.Second)
	if _, err := l.Sync(hazel, beat(t, c, hazel, protocol.Heartbeat{}), 0); err != nil {
		t.Fatal(err)
	}
	if w, _ := l.Status("e1", 1); w.State != queue.Rejected {
		t.Fatalf("an unanswered offer: %s", w.State)
	}
	if s := standing(); s.Broken != 1 || s.Trust >= 1 {
		t.Errorf("after an unanswered offer: %+v", s)
	}
	// Asked twice, it is counted once.
	if _, err := l.Status("e1", 1); err != nil {
		t.Fatal(err)
	}
	if s := standing(); s.Broken != 1 {
		t.Errorf("an unanswered offer was counted again: %+v", s)
	}

	// The window holds the last twelve jobs and no more.
	for i := 0; i < 20; i++ {
		work := fmt.Sprintf("f%d", i)
		offer(work)
		say(protocol.TypeAccept, protocol.Accept{Work: work, Attempt: 1, Native: "f"})
		say(protocol.TypeUpdate, protocol.Update{Work: work, Attempt: 1, State: protocol.WorkRunning})
	}
	if s := standing(); s.Kept != DefaultTrustWindow || s.Broken != 0 || s.Trust != 1 {
		t.Errorf("after twenty more jobs: %+v", s)
	}

	// A site does not have to say it is failing. Its jobs have been starting
	// at once; two that it took five minutes ago and has not started count
	// as two failures running, and it is held before it hands anything back.
	offer("g1")
	say(protocol.TypeAccept, protocol.Accept{Work: "g1", Attempt: 1, Native: "f"})
	offer("g2")
	say(protocol.TypeAccept, protocol.Accept{Work: "g2", Attempt: 1, Native: "f"})
	if s := standing(); s.FailedInARow != 0 || s.Held {
		t.Errorf("two jobs just taken: %+v", s)
	}
	c.t = c.t.Add(5 * time.Minute)
	if _, err := l.Sync(hazel, beat(t, c, hazel, protocol.Heartbeat{}), 0); err != nil {
		t.Fatal(err)
	}
	if s := standing(); s.FailedInARow != 2 || !s.Held || s.Broken != 0 {
		t.Errorf("two jobs five minutes overdue: %+v", s)
	}
	// They start after all: the site was slow, not gone.
	say(protocol.TypeUpdate, protocol.Update{Work: "g1", Attempt: 1, State: protocol.WorkRunning})
	say(protocol.TypeUpdate, protocol.Update{Work: "g2", Attempt: 1, State: protocol.WorkRunning})
	if s := standing(); s.FailedInARow != 0 || s.Held || s.Trust != 1 {
		t.Errorf("after the overdue jobs started: %+v", s)
	}

	// With no record kept there is no standing, and nothing is stored.
	off := New(NewMemory(), Config{TrustHalfLife: -1})
	off.Now = c.now
	hooked(off)
	birch := join(t, off, "birch")
	report(t, off, c, birch, "birch", 4)
	if _, ok := off.Standing("birch", 1); ok {
		t.Error("a standing was given with the record turned off")
	}
}

// A control plane that was itself down does not take that for its agents'
// silence: the jobs a site holds in its queue are still there.
func TestAControlPlaneRestartDoesNotLoseASitesJobs(t *testing.T) {
	c := &clock{time.Now()}
	store := NewMemory()
	l := New(store, Config{HeartbeatInterval: 10 * time.Second})
	l.Now = c.now
	hooked(l)
	agent := join(t, l, "hazel")
	report(t, l, c, agent, "hazel", 4)
	if _, err := l.Offer("hazel", "w1", 1, signedJob(t)); err != nil {
		t.Fatal(err)
	}
	acc := msg(t, protocol.TypeAccept, agent, 1, protocol.Accept{Work: "w1", Attempt: 1, Native: "f1"})
	if _, err := l.Sync(agent, protocol.Batch{Ack: 1, Messages: []protocol.Envelope{acc}}, 0); err != nil {
		t.Fatal(err)
	}

	// Down for the night, then a new process over the same store.
	c.t = c.t.Add(12 * time.Hour)
	l2 := New(store, Config{HeartbeatInterval: 10 * time.Second})
	l2.Now = c.now
	if w, _ := l2.Status("w1", 1); w.State != queue.Pending {
		t.Fatalf("just restarted, the job is still the site's: %s (%s)", w.State, w.Note)
	}
	// The agent gets the same time to speak up as it always has.
	c.t = c.t.Add(time.Minute)
	if w, _ := l2.Status("w1", 1); w.State != queue.Pending {
		t.Fatalf("a minute after the restart: %s (%s)", w.State, w.Note)
	}
	c.t = c.t.Add(time.Minute)
	if w, _ := l2.Status("w1", 1); w.State != queue.Lost {
		t.Fatalf("an agent silent past the limit since the restart has lost its work: %s", w.State)
	}
}

// A job cancelled at the site by its owner there is over. One cancelled
// there by anyone else is placed again: nobody who submitted it asked.
func TestWhoCancelledAtTheSiteDecidesWhatHappensNext(t *testing.T) {
	c := &clock{time.Now()}
	l := New(NewMemory(), Config{HeartbeatInterval: 10 * time.Second})
	l.Now = c.now
	hooked(l)
	agent := join(t, l, "hazel")
	report(t, l, c, agent, "hazel", 4)
	seq := uint64(0)
	say := func(typ protocol.Type, body any) {
		t.Helper()
		seq++
		if _, err := l.Sync(agent, protocol.Batch{Ack: 3, Messages: []protocol.Envelope{msg(t, typ, agent, seq, body)}}, 0); err != nil {
			t.Fatal(err)
		}
	}
	for _, w := range []string{"w1", "w2", "w3"} {
		if _, err := l.Offer("hazel", w, 1, signedJob(t)); err != nil {
			t.Fatal(err)
		}
		say(protocol.TypeAccept, protocol.Accept{Work: w, Attempt: 1, Native: "f" + w})
	}
	say(protocol.TypeUpdate, protocol.Update{Work: "w1", Attempt: 1, State: protocol.WorkCancelled, By: protocol.ByOwner})
	say(protocol.TypeUpdate, protocol.Update{Work: "w2", Attempt: 1, State: protocol.WorkCancelled, By: protocol.ByOther, Detail: "by user id 0"})
	say(protocol.TypeUpdate, protocol.Update{Work: "w3", Attempt: 1, State: protocol.WorkCancelled})

	if w, _ := l.Status("w1", 1); w.State != queue.Cancelled || !strings.Contains(w.Note, "by its owner there") {
		t.Errorf("cancelled by its owner at the site: %s %q", w.State, w.Note)
	}
	w, _ := l.Status("w2", 1)
	if w.State != queue.Rejected || w.Reason == nil || w.Reason.Code != protocol.CodeCancelledAtSite || !strings.Contains(w.Note, "placed again") || !strings.Contains(w.Note, "user id 0") {
		t.Errorf("cancelled by someone else at the site: %s %q %+v", w.State, w.Note, w.Reason)
	}
	if !protocol.NotNow(protocol.CodeCancelledAtSite) {
		t.Error("the site may be offered the job again")
	}
	if w, _ := l.Status("w3", 1); w.State != queue.Cancelled || !strings.Contains(w.Note, "does not say") {
		t.Errorf("cancelled, by nobody the site names: %s %q", w.State, w.Note)
	}
}
