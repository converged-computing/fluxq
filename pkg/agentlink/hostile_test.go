package agentlink

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/converged-computing/fluxq/pkg/graph"
	"github.com/converged-computing/fluxq/pkg/identity"
	"github.com/converged-computing/fluxq/pkg/protocol"
)

// An allocation an agent reports takes a cluster name. No later agent may be
// given that name: the two would share one routing entry, and the agent that
// made up the allocation would be sent the other site's work.
func TestAnAllocationNameCannotBeTakenByAnotherAgent(t *testing.T) {
	c := &clock{time.Now()}
	l := New(NewMemory(), Config{HeartbeatInterval: 10 * time.Second})
	l.Now = c.now
	f := hooked(l)
	hazel := join(t, l, "hazel", protocol.ScopeReport, protocol.ScopeAcceptWork, protocol.ScopeAllocate)
	report(t, l, c, hazel, "hazel", 2)

	// The owner invites a site called hazel.a1; before it registers, hazel
	// reports an allocation that would have the same name.
	secret, _, err := l.Enroll(EnrollRequest{Cluster: "hazel.a1", Manager: "flux"}, "k_owner")
	if err != nil {
		t.Fatal(err)
	}
	pending := protocol.Owned{Alloc: "a1", Native: "f1", State: protocol.AllocPending}
	if _, err := l.Sync(hazel, beat(t, c, hazel, protocol.Heartbeat{Owned: []protocol.Owned{pending}}), 0); err != nil {
		t.Fatal(err)
	}
	pub, _, _ := identity.GenerateKey()
	if _, err := l.Register(protocol.RegisterRequest{Token: secret}, pub); err == nil || errors.Is(err, ErrEnrollment) {
		t.Fatalf("registering over a reported allocation must be refused with the reason, got %v", err)
	}
	if _, _, err := l.Enroll(EnrollRequest{Cluster: "hazel.a1", Manager: "flux"}, "k_owner"); err == nil {
		t.Error("inviting a site under a reported allocation's name must be refused")
	}
	if f.clusters["hazel.a1"] {
		t.Error("nothing joined the fleet as hazel.a1")
	}
	// The other way round: a registered site's name cannot be claimed as an
	// allocation, and its cluster is left alone when the claim is dropped.
	birch := join(t, l, "hazel.b2")
	report(t, l, c, birch, "hazel.b2", 3)
	raw, hash := graphOf("hazel.b2", 1)
	claim := protocol.Owned{Alloc: "b2", Native: "f2", State: protocol.AllocActive, ExpiresAt: c.t.Add(time.Hour), Hash: hash, Graph: raw}
	if _, err := l.Sync(hazel, beat(t, c, hazel, protocol.Heartbeat{Owned: []protocol.Owned{claim}}), 0); err != nil {
		t.Fatal(err)
	}
	if _, err := l.Sync(hazel, beat(t, c, hazel, protocol.Heartbeat{}), 0); err != nil {
		t.Fatal(err)
	}
	if !f.clusters["hazel.b2"] || f.slices["hazel.b2"] != 3 {
		t.Errorf("another agent's cluster was replaced or removed: %v %d", f.clusters["hazel.b2"], f.slices["hazel.b2"])
	}
	if a, target, _, ok := l.route("hazel.b2"); !ok || a.ID != birch || target != protocol.TargetShared {
		t.Errorf("work for hazel.b2 goes to %s (%q), want its own agent", a.ID, target)
	}
}

// What one agent can make the control plane hold per request is bounded.
func TestAnAgentCannotFloodTheControlPlane(t *testing.T) {
	c := &clock{time.Now()}
	l := New(NewMemory(), Config{HeartbeatInterval: 10 * time.Second})
	l.Now = c.now
	hooked(l)
	hazel := join(t, l, "hazel", protocol.ScopeReport, protocol.ScopeAcceptWork, protocol.ScopeAllocate)
	report(t, l, c, hazel, "hazel", 2)

	var many []protocol.Owned
	for i := 0; i <= maxAllocations; i++ {
		many = append(many, protocol.Owned{Alloc: fmt.Sprintf("a%d", i), State: protocol.AllocPending})
	}
	if _, err := l.Sync(hazel, beat(t, c, hazel, protocol.Heartbeat{Owned: many}), 0); err == nil {
		t.Error("more allocations than the limit must be refused")
	}
	if n := len(l.Allocations(hazel)); n != 0 {
		t.Errorf("%d allocations were kept from a refused heartbeat", n)
	}

	before := len(l.Store.AuditTail(1 << 20))
	var batch protocol.Batch
	for i := 0; i <= maxBatch; i++ {
		batch.Messages = append(batch.Messages, msg(t, protocol.Type("junk"), hazel, uint64(i+1), map[string]string{}))
	}
	if _, err := l.Sync(hazel, batch, 0); err == nil {
		t.Error("a batch over the limit must be refused")
	}
	if after := len(l.Store.AuditTail(1 << 20)); after != before {
		t.Errorf("a refused batch wrote %d audit records", after-before)
	}

	// Lists the agent reports about itself are cut, and their text cleaned.
	hb := protocol.Heartbeat{Limits: protocol.Limits{Accounts: []string{"ok", "\x1b[2Jgone"}}}
	for i := 0; i < 5000; i++ {
		hb.ETABuckets = append(hb.ETABuckets, protocol.ETABucket{Partition: "p\x1b[31m", Nodes: 1})
	}
	if _, err := l.Sync(hazel, beat(t, c, hazel, hb), 0); err != nil {
		t.Fatal(err)
	}
	a, _ := l.Store.GetAgent(hazel)
	if len(a.ETABuckets) > maxBuckets || strings.ContainsRune(a.ETABuckets[0].Partition, 0x1b) || strings.ContainsRune(a.Limits.Accounts[1], 0x1b) {
		t.Errorf("agent lists were stored as sent: %d buckets, %q, %q", len(a.ETABuckets), a.ETABuckets[0].Partition, a.Limits.Accounts[1])
	}
}

// Vertex names in a graph are shown to the owner (`fluxq cluster list`), so a
// graph carrying terminal escapes or oversized text is refused whole.
func TestAGraphThatIsNotSafeToShowIsRefused(t *testing.T) {
	c := &clock{time.Now()}
	l := New(NewMemory(), Config{HeartbeatInterval: 10 * time.Second})
	l.Now = c.now
	f := hooked(l)
	hazel := join(t, l, "hazel")
	spoil := map[string]func(g *graph.JGF){
		"an escape in a type":     func(g *graph.JGF) { g.Graph.Nodes[1].Metadata.Type = "node\x1b[2J" },
		"a direction override":    func(g *graph.JGF) { g.Graph.Nodes[1].Metadata.Name = "node\u202e0" },
		"a newline in a basename": func(g *graph.JGF) { g.Graph.Nodes[1].Metadata.Basename = "node\nFAKE LOG LINE" },
		"an oversized vertex id":  func(g *graph.JGF) { g.Graph.Nodes[1].ID = strings.Repeat("x", maxGraphText+1) },
		"an escape in a property": func(g *graph.JGF) { g.Graph.Nodes[0].Metadata.Properties = map[string]string{"k": "\x07"} },
		"an escape in a path": func(g *graph.JGF) {
			g.Graph.Nodes[0].Metadata.Paths = map[string]string{"containment": "/x\x1b]0;t\x07"}
		},
		"an escape in an edge name": func(g *graph.JGF) { g.Graph.Edges[0].Metadata.Name = "contains\x1b[0m" },
		"bytes that are not text":   func(g *graph.JGF) { g.Graph.Nodes[1].Metadata.Unit = "\xff\xfe" },
	}
	for name, change := range spoil {
		g := graph.BuildContainment("hazel", "flux", "agent://hazel", []graph.NodeSpec{{Count: 2, Cores: 4}}, nil)
		change(g)
		raw, _ := json.Marshal(g)
		sum := sha256.Sum256(raw)
		hb := protocol.Heartbeat{Slice: protocol.Slice{Format: "jgf", Hash: hex.EncodeToString(sum[:]), Graph: raw}}
		if _, err := l.Sync(hazel, beat(t, c, hazel, hb), 0); err == nil {
			t.Errorf("%s: the graph must be refused", name)
		}
	}
	if f.slices["hazel"] != 0 {
		t.Error("a refused graph reached the fleet")
	}
	report(t, l, c, hazel, "hazel", 2) // and an ordinary one is still taken
	if f.slices["hazel"] != 2 {
		t.Error("an ordinary graph was refused")
	}
}

// failing is a Store that can be told to fail writes of work.
type failing struct {
	Store
	failWork bool
}

func (f *failing) PutWork(w Work) error {
	if f.failWork {
		return errors.New("disk full")
	}
	return f.Store.PutWork(w)
}

// The agent's acknowledgement is recorded before the outbox is trimmed. If it
// were not, an error later in the same sync would leave the outbox empty and
// the ack forgotten, and the next message would reuse a number the agent has
// already seen: the agent would drop it as a repeat.
func TestSequenceNumbersAreNeverReusedAfterAFailedSync(t *testing.T) {
	c := &clock{time.Now()}
	store := &failing{Store: NewMemory()}
	l := New(store, Config{HeartbeatInterval: 10 * time.Second})
	l.Now = c.now
	hooked(l)
	hazel := join(t, l, "hazel")
	report(t, l, c, hazel, "hazel", 2)
	if _, err := l.Offer("hazel", "w1", 1, signedJob(t)); err != nil {
		t.Fatal(err)
	}
	out, err := l.Sync(hazel, protocol.Batch{}, 0)
	if err != nil || len(out.Messages) != 1 {
		t.Fatalf("the offer: %+v %v", out.Messages, err)
	}
	first := out.Messages[0].Seq

	// The agent acknowledges the offer and accepts it; storing the accept fails.
	store.failWork = true
	accept := msg(t, protocol.TypeAccept, hazel, 1, protocol.Accept{Work: "w1", Attempt: 1, Native: "f1"})
	if _, err := l.Sync(hazel, protocol.Batch{Ack: first, Messages: []protocol.Envelope{accept}}, 0); err == nil {
		t.Fatal("the sync should have failed with the store")
	}
	store.failWork = false
	if err := l.Cancel("w1", 1, "user asked"); err != nil {
		t.Fatal(err)
	}
	out, err = l.Sync(hazel, protocol.Batch{Ack: first}, 0)
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range out.Messages {
		if m.Seq <= first {
			t.Fatalf("message %s was given sequence %d, which the agent has already acknowledged (%d)", m.Type, m.Seq, first)
		}
	}
	if len(out.Messages) == 0 {
		t.Fatal("the cancel was not sent")
	}
}

// A made-up token leaves nothing behind: no audit record and no agent.
func TestABadTokenIsNotRemembered(t *testing.T) {
	c := &clock{time.Now()}
	l := New(NewMemory(), Config{})
	l.Now = c.now
	secret, _, err := l.Enroll(EnrollRequest{Cluster: "hazel", Manager: "flux", TTL: time.Minute}, "k_owner")
	if err != nil {
		t.Fatal(err)
	}
	before := len(l.Store.AuditTail(1 << 20))
	pub, _, _ := identity.GenerateKey()
	for i := 0; i < 50; i++ {
		guess := fmt.Sprintf("guess-%d", i)
		if l.TokenLive(guess) {
			t.Fatal("a guess is not a live token")
		}
		if _, err := l.Register(protocol.RegisterRequest{Token: guess}, pub); err != ErrEnrollment {
			t.Fatalf("a guess: %v", err)
		}
	}
	if after := len(l.Store.AuditTail(1 << 20)); after != before {
		t.Errorf("%d audit records written for bad tokens", after-before)
	}
	if l.TokenLive("") || !l.TokenLive(secret) {
		t.Error("TokenLive: the real token is live, the empty one is not")
	}
	c.t = c.t.Add(2 * time.Minute)
	if l.TokenLive(secret) {
		t.Error("an expired token is not live")
	}
}
