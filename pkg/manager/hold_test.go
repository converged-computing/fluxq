package manager_test

import (
	"context"
	"errors"
	"sort"
	"strings"
	"testing"

	"github.com/converged-computing/fluxq/pkg/hold"
	"github.com/converged-computing/fluxq/pkg/hold/holdv1"
	"github.com/converged-computing/fluxq/pkg/jobspec"
	"github.com/converged-computing/fluxq/pkg/queue"
)

// bidding is a two-node lammps job charged to account, bidding bid for the
// whole job (no run time given, so it is priced as one hour).
func bidding(name, account string, bid float64) jobspec.Jobspec {
	js := lammps(name, 2)
	if js.Attributes == nil {
		js.Attributes = &jobspec.Attributes{}
	}
	if js.Attributes.User == nil {
		js.Attributes.User = map[string]any{}
	}
	js.Attributes.User["hold"] = map[string]any{"limits": map[string]any{"price": bid}}
	js.Attributes.User["account"] = account
	return js
}

// Four nodes at 1 a node-hour and three two-node jobs: the two higher bids
// go and pay the losing bid, the third is held until there is room and then
// pays the posted price. Each is charged to its account.
func TestBidsDecideWhoGoesFirstAndWhatTheyPay(t *testing.T) {
	m, _ := newManager(t, loadFleet(t), nil)
	ledger := hold.NewAllowances(map[string]float64{"ann": 20, "bo": 20, "cy": 20})
	m.Hold, m.Ledger = hold.Bids{}, ledger
	m.Price = func(string) (float64, bool) { return 1, true }

	low, _ := m.Submit(bidding("low", "ann", 6))
	high, _ := m.Submit(bidding("high", "bo", 10))
	mid, _ := m.Submit(bidding("mid", "cy", 8))
	m.Step()

	for _, id := range []string{high, mid} {
		j, _ := m.Queue.Get(id)
		if j.State == queue.Submitted || j.Charge != 6 || len(j.ContestedWith) != 2 || !strings.Contains(j.Released, "outbid 1 job") {
			t.Fatalf("%s: state %s charge %v contested %v released %q note %q", j.Spec.Name(), j.State, j.Charge, j.ContestedWith, j.Released, j.Note)
		}
	}
	if j, _ := m.Queue.Get(low); j.State != queue.Submitted || !strings.Contains(j.Note, "outbid") {
		t.Fatalf("low: state %s note %q", j.State, j.Note)
	}
	if left, _ := ledger.Remaining("bo"); left != 14 {
		t.Fatalf("bo has %v left", left)
	}
	if left, _ := ledger.Remaining("ann"); left != 20 {
		t.Fatalf("ann was charged while held: %v left", left)
	}

	// Room comes free: the held job goes, with nobody to outbid.
	j := waitState(t, m, low, queue.Completed)
	if j.Charge != 2 || len(j.ContestedWith) != 0 {
		t.Fatalf("low: charge %v contested %v", j.Charge, j.ContestedWith)
	}
	if left, _ := ledger.Remaining("ann"); left != 18 {
		t.Fatalf("ann has %v left", left)
	}
}

// A job whose user cannot cover the price stays held, and so does everything
// when the hold gives no answer.
func TestHeldWithoutTheAllowanceOrAnAnswer(t *testing.T) {
	m, _ := newManager(t, loadFleet(t), nil)
	m.Hold, m.Ledger = hold.Bids{}, hold.NewAllowances(map[string]float64{"ann": 1})
	m.Price = func(string) (float64, bool) { return 1, true }
	id, _ := m.Submit(bidding("broke", "ann", 6))
	m.Step()
	if j, _ := m.Queue.Get(id); j.State != queue.Submitted || !strings.Contains(j.Note, "left") {
		t.Fatalf("state %s note %q", j.State, j.Note)
	}

	m.Hold = silent{}
	m.Step()
	if j, _ := m.Queue.Get(id); j.State != queue.Submitted || !strings.Contains(j.Note, "gave no decision") {
		t.Fatalf("state %s note %q", j.State, j.Note)
	}
}

type silent struct{}

func (silent) Name() string      { return "silent" }
func (silent) NeedsOffers() bool { return false }
func (silent) Decide(context.Context, *holdv1.DecideRequest) (*holdv1.DecideResponse, error) {
	return nil, errors.New("unreachable")
}

// largestFirst lets every held job go, the one that asks for most nodes
// first: a rule that is not one of the control plane's own.
type largestFirst struct{}

func (largestFirst) Name() string      { return "largest-first" }
func (largestFirst) NeedsOffers() bool { return false }
func (largestFirst) Decide(_ context.Context, req *holdv1.DecideRequest) (*holdv1.DecideResponse, error) {
	held := append([]*holdv1.Held(nil), req.GetHeld()...)
	sort.SliceStable(held, func(i, k int) bool { return held[i].GetNodes() > held[k].GetNodes() })
	resp := &holdv1.DecideResponse{}
	for _, h := range held {
		resp.Releases = append(resp.Releases, &holdv1.Release{Job: h.GetJob()})
	}
	return resp, nil
}

// The hold is changed while the control plane runs (SetHold, which
// `fluxq rule set --hold` calls): jobs waiting under one are decided by the
// next from the following pass, and what was in force is handed back.
func TestTheHoldIsChangedWhileItRuns(t *testing.T) {
	m, _ := newManager(t, loadFleet(t), nil) // one cluster of four nodes
	if was := m.SetHold(silent{}); was != nil {
		t.Fatalf("nothing was set before: %v", was)
	}
	small, _ := m.Submit(lammps("small", 2))
	big, _ := m.Submit(lammps("big", 4))
	m.Step()
	for _, id := range []string{small, big} {
		if j, _ := m.Queue.Get(id); j.State != queue.Submitted || !strings.Contains(j.Note, "gave no decision") {
			t.Fatalf("under a hold that does not answer nothing goes: %s %q", j.State, j.Note)
		}
	}
	if got := m.HoldName(); got != "silent" {
		t.Fatalf("the hold in force is named: %q", got)
	}

	// In the order they came, the two-node job would go first and the
	// four-node one would wait for it. Largest first, it is the other way.
	if was := m.SetHold(largestFirst{}); was == nil || was.Name() != "silent" {
		t.Fatalf("the hold that was in force is handed back: %v", was)
	}
	m.Step()
	if j, _ := m.Queue.Get(big); j.State == queue.Submitted || j.State == queue.Failed {
		t.Fatalf("the four-node job goes first under largest-first: %s %q", j.State, j.Note)
	}
	if j, _ := m.Queue.Get(small); j.State != queue.Submitted {
		t.Fatalf("and the two-node job waits for room: %s %q", j.State, j.Note)
	}
}
