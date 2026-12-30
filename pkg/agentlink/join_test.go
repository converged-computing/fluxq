package agentlink

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/converged-computing/fluxq/pkg/identity"
	"github.com/converged-computing/fluxq/pkg/protocol"
)

func TestASiteAsksAndTheOwnerApproves(t *testing.T) {
	l := New(NewMemory(), Config{})
	now := time.Unix(1_800_000_000, 0)
	l.Now = func() time.Time { return now }
	pub, _, _ := identity.GenerateKey()
	ask := protocol.JoinRequest{Cluster: "site", Manager: "slurm", PublicKey: identity.EncodePublic(pub), Allocations: true}

	// Asking admits nobody, however often it is repeated.
	for i := 0; i < 3; i++ {
		if _, in, err := l.Ask(ask, pub); err != nil || in {
			t.Fatalf("asking: admitted=%v err=%v", in, err)
		}
	}
	if len(l.Agents()) != 0 {
		t.Fatal("an agent exists before the owner approved")
	}
	waiting := l.Joins()
	if len(waiting) != 1 || waiting[0].Key != identity.KeyID(pub) || waiting[0].Manager != "slurm" || !waiting[0].Allocations {
		t.Fatalf("what the owner is shown: %+v", waiting)
	}

	// A name somebody is waiting for is not given to the next to ask.
	other, _, _ := identity.GenerateKey()
	if _, _, err := l.Ask(protocol.JoinRequest{Cluster: "site", Manager: "flux"}, other); err == nil {
		t.Fatal("a second key was let wait for the same name")
	}
	// Nor is a site with no scheduler, or a bad name, kept at all.
	if _, _, err := l.Ask(protocol.JoinRequest{Cluster: "bare", Manager: ""}, other); err == nil {
		t.Error("a site with no scheduler was kept")
	}
	if _, _, err := l.Ask(protocol.JoinRequest{Cluster: "Bad Name", Manager: "flux"}, other); err == nil {
		t.Error("a bad cluster name was kept")
	}

	// Approval can be tied to the key, and admits exactly that agent.
	if _, err := l.Approve("site", identity.KeyID(other), "owner", "ed25519:owner"); err == nil {
		t.Fatal("approved under a key that is not the waiting agent's")
	}
	a, err := l.Approve("site", identity.KeyID(pub), "owner", "ed25519:owner")
	if err != nil {
		t.Fatal(err)
	}
	if a.Cluster != "site" || a.Manager != "slurm" || a.Principal != "owner" || a.PublicKey != identity.EncodePublic(pub) {
		t.Fatalf("the agent admitted: %+v", a)
	}
	allocate := false
	for _, s := range a.Scopes {
		allocate = allocate || s == protocol.ScopeAllocate
		if s == protocol.ScopeProvision {
			t.Error("asking never makes a provisioner")
		}
	}
	if !allocate {
		t.Errorf("it asked to add allocations and was approved: %v", a.Scopes)
	}
	if _, err := l.Approve("site", "", "owner", "ed25519:owner"); err == nil {
		t.Error("approved twice")
	}
	// The agent's next ask is answered with its identity, and again if the
	// answer was lost on the way.
	for i := 0; i < 2; i++ {
		resp, in, err := l.Ask(ask, pub)
		if err != nil || !in || resp.Agent != a.ID || resp.Cluster != "site" {
			t.Fatalf("after approval: %+v %v %v", resp, in, err)
		}
	}
	if len(l.Joins()) != 0 || len(l.Agents()) != 1 {
		t.Errorf("one agent and nothing waiting: %d agents, %d waiting", len(l.Agents()), len(l.Joins()))
	}
	// The name is taken now, for anyone else.
	if _, _, err := l.Ask(protocol.JoinRequest{Cluster: "site", Manager: "flux"}, other); err == nil {
		t.Error("a second agent could ask for a name that has one")
	}
}

func TestWaitingSitesAreBoundedAndForgotten(t *testing.T) {
	l := New(NewMemory(), Config{})
	now := time.Unix(1_800_000_000, 0)
	l.Now = func() time.Time { return now }
	for i := 0; i < maxJoins; i++ {
		pub, _, _ := identity.GenerateKey()
		if !l.JoinKnown(pub) {
			t.Fatalf("no room for request %d", i)
		}
		if _, _, err := l.Ask(protocol.JoinRequest{Cluster: fmt.Sprintf("s%d", i), Manager: "flux"}, pub); err != nil {
			t.Fatal(err)
		}
	}
	late, _, _ := identity.GenerateKey()
	if l.JoinKnown(late) {
		t.Error("a full waiting list has room for a stranger")
	}
	if _, _, err := l.Ask(protocol.JoinRequest{Cluster: "late", Manager: "flux"}, late); !errors.Is(err, ErrJoinsFull) {
		t.Errorf("one more than the limit: %v", err)
	}
	// A denied site frees its place and its name.
	if err := l.Deny("s0", "owner"); err != nil {
		t.Fatal(err)
	}
	if _, _, err := l.Ask(protocol.JoinRequest{Cluster: "s0", Manager: "flux"}, late); err != nil {
		t.Errorf("after a denial: %v", err)
	}
	// A site that stops asking is forgotten.
	now = now.Add(joinTTL + time.Minute)
	if n := len(l.Joins()); n != 0 {
		t.Errorf("%d requests kept past their time", n)
	}
	if err := l.Deny("s1", "owner"); err == nil {
		t.Error("denied a request that is gone")
	}
}

// The owner can approve ahead: the next agent to ask for the name is let in
// with nobody answering, once.
func TestAnExpectedSiteJoinsWithoutAnAnswer(t *testing.T) {
	l := New(NewMemory(), Config{})
	pub, _, _ := identity.GenerateKey()
	req := protocol.JoinRequest{Cluster: "site", Manager: "slurm", PublicKey: identity.EncodePublic(pub)}
	if _, admitted, err := l.Expect("site", "owner", "ed25519:owner"); err != nil || admitted {
		t.Fatalf("expect: admitted=%v err=%v", admitted, err)
	}
	if got := l.Expected(); len(got) != 1 || got[0] != "site" {
		t.Fatalf("expected = %v", got)
	}
	resp, admitted, err := l.Ask(req, pub)
	if err != nil || !admitted || resp.Cluster != "site" || resp.Principal != "ed25519:owner" {
		t.Fatalf("ask: %+v admitted=%v err=%v", resp, admitted, err)
	}
	if len(l.Expected()) != 0 {
		t.Fatal("the expectation was not used up")
	}
	// The same agent asking again gets the same answer; another does not get the name.
	if again, admitted, err := l.Ask(req, pub); err != nil || !admitted || again.Agent != resp.Agent {
		t.Fatalf("asking again: %+v admitted=%v err=%v", again, admitted, err)
	}
	other, _, _ := identity.GenerateKey()
	if _, admitted, err := l.Ask(protocol.JoinRequest{Cluster: "site", Manager: "slurm", PublicKey: identity.EncodePublic(other)}, other); err == nil || admitted {
		t.Fatal("a second agent got a name already taken")
	}
	// Expecting a name someone is waiting for admits them now.
	third, _, _ := identity.GenerateKey()
	if _, admitted, err := l.Ask(protocol.JoinRequest{Cluster: "two", Manager: "flux", PublicKey: identity.EncodePublic(third)}, third); err != nil || admitted {
		t.Fatalf("ask two: admitted=%v err=%v", admitted, err)
	}
	if a, admitted, err := l.Expect("two", "owner", "ed25519:owner"); err != nil || !admitted || a.Cluster != "two" {
		t.Fatalf("expect of a waiting site: %+v admitted=%v err=%v", a, admitted, err)
	}
}
