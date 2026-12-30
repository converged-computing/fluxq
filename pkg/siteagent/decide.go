package siteagent

import (
	"fmt"
	"math"
	"sort"
	"time"

	"github.com/converged-computing/fluxq/pkg/protocol"
)

// The decisions a site agent makes, and the functions that make them.
//
// An agent has a small number of judgements that are the site's to make. Each
// is a function with typed facts in and a typed answer out, a default that is
// a fixed rule, and room for something that reasons or learns to stand in its
// place. Two are open so far:
//
//   - how long a new job would wait here (WaitEstimator), which the control
//     plane uses to choose between sites;
//   - whether to take an offer that the site's policy already allows
//     (Decider).
//
// The order is fixed, and it is what keeps this safe: POLICY COMES FIRST. An
// offer is checked against the signature and the limits in policy.json
// before any Decider sees it, so a job the site does not allow is refused at
// once, without anything having to think about it. A Decider is then asked
// about work that is already allowed, and all it can answer is "take it" or
// "not now". It can make the site do less. It has no way to make it do more:
// it never sees an unsigned job, cannot change a job, and does not submit.

// WaitObservation is one of the agent's own jobs, after the fact: what the
// simple first-come-first-served estimate said its wait would be when it was
// submitted, and what the wait turned out to be.
type WaitObservation struct {
	Nodes      int `json:"nodes"`
	PredictedS int `json:"predicted_s"`
	ActualS    int `json:"actual_s"`
}

// maxWaitObs bounds the observations an agent keeps.
const maxWaitObs = 256

// WaitEstimator says how many seconds a job submitted now would wait, for
// each of the given node counts (-1 where the site can never provide them).
// It is given the queue and what the agent has lately seen happen to its own
// jobs, and keeps nothing itself, so its answer can be reproduced from its
// inputs.
type WaitEstimator interface {
	Name() string
	Estimate(q QueueState, shapes []int, seen []WaitObservation) []int
}

// Scheduler is the default: the agent estimates nothing. It reports only
// what the site's own scheduler says: when a job like this would start,
// where the scheduler can be asked that without submitting one (StartAsker),
// and for each job that is waiting, the start time the scheduler has planned
// for it. Where the scheduler says nothing, nothing is reported.
type Scheduler struct{}

func (Scheduler) Name() string { return "scheduler" }
func (Scheduler) Estimate(_ QueueState, shapes []int, _ []WaitObservation) []int {
	out := make([]int, len(shapes))
	for i := range out {
		out[i] = -1
	}
	return out
}

// StartAsker is a Backend whose scheduler can be asked when a job would
// start if it were submitted now, without submitting it.
type StartAsker interface {
	WouldStart(nodes, limitS int, queue, bank string) (at time.Time, known bool, err error)
}

// FCFS is a model, not the scheduler's word, and is used only when asked
// for: the queue played forward in the scheduler's
// order, with backfill (EstimateWait). It ignores what was seen. (The name is
// from when it did not backfill; it is kept because options files use it.)
type FCFS struct{}

func (FCFS) Name() string { return "fcfs" }
func (FCFS) Estimate(q QueueState, shapes []int, _ []WaitObservation) []int {
	return EstimateWait(q, shapes)
}

// Windowed corrects the first-come-first-served estimate by how wrong it has
// been lately at this site.
//
// The simple estimate is pessimistic on purpose (jobs end before their time
// limit, and schedulers backfill), and by how much depends on the site and
// changes through the day. This keeps a sliding window of the agent's most
// recent jobs and learns two numbers from it, each a median so that one odd
// job does not move it:
//
//   - the ratio of actual to predicted wait, over jobs that were predicted to
//     wait, which scales a predicted wait;
//   - the actual wait of jobs that were predicted to start at once, which is
//     the site's floor (scheduling latency, prologs) and replaces a predicted
//     wait of nothing.
//
// It forgets as the window moves, so it follows the site. With too little
// seen it answers as FCFS does. It is a streaming estimate in the simplest
// form that could be useful; the interface is the point, and a better model
// is a different implementation of it.
type Windowed struct {
	Window  int // most recent observations used; default 64
	MinSeen int // fewer than this of a kind and that correction is not made; default 5
}

const (
	// waitNowS: a prediction under this is "starts at once".
	waitNowS = 60
	// The learned ratio is kept within these, so a strange window cannot
	// make a deep queue look empty or an hour look like a week.
	minWaitRatio, maxWaitRatio = 0.05, 3.0
)

func (Windowed) Name() string { return "windowed" }

func (w Windowed) Estimate(q QueueState, shapes []int, seen []WaitObservation) []int {
	base := EstimateWait(q, shapes)
	ratio, haveRatio, floor, haveFloor := w.learn(seen)
	for i, b := range base {
		switch {
		case b < 0:
		case b < waitNowS && haveFloor:
			base[i] = max(b, floor)
		case b >= waitNowS && haveRatio:
			base[i] = int(math.Min(math.Round(float64(b)*ratio), maxWaitS))
		}
	}
	return base
}

func (w Windowed) learn(seen []WaitObservation) (ratio float64, haveRatio bool, floor int, haveFloor bool) {
	window, minSeen := w.Window, w.MinSeen
	if window <= 0 {
		window = 64
	}
	if minSeen <= 0 {
		minSeen = 5
	}
	if len(seen) > window {
		seen = seen[len(seen)-window:]
	}
	var ratios, floors []float64
	for _, o := range seen {
		if o.PredictedS < 0 || o.ActualS < 0 {
			continue
		}
		if o.PredictedS >= waitNowS {
			ratios = append(ratios, float64(o.ActualS)/float64(o.PredictedS))
		} else {
			floors = append(floors, float64(o.ActualS))
		}
	}
	if len(ratios) >= minSeen {
		ratio, haveRatio = math.Min(math.Max(median(ratios), minWaitRatio), maxWaitRatio), true
	}
	if len(floors) >= minSeen {
		floor, haveFloor = int(math.Min(math.Round(median(floors)), maxWaitS)), true
	}
	return
}

func median(xs []float64) float64 {
	s := append([]float64(nil), xs...)
	sort.Float64s(s)
	if n := len(s); n%2 == 1 {
		return s[n/2]
	} else {
		return (s[n/2-1] + s[n/2]) / 2
	}
}

// WaitEstimatorFor is an estimator by name (`fluxq agent run --wait`).
func WaitEstimatorFor(name string) (WaitEstimator, error) {
	switch name {
	case "", "scheduler":
		return Scheduler{}, nil
	case "fcfs":
		return FCFS{}, nil
	case "windowed":
		return Windowed{}, nil
	}
	return nil, fmt.Errorf("unknown wait estimator %q (want scheduler, fcfs or windowed)", name)
}

// OfferFacts is what a Decider is told about an offer. Every offer it sees
// has already been verified as signed by a principal the site trusts, and
// found to be inside the site's policy.
type OfferFacts struct {
	Work         string
	Principal    string // who signed it
	Target       string // protocol.TargetShared, or the allocation it is for
	Nodes        int
	CoresPerNode int
	GPUsPerNode  int
	DurationS    int
	// Active is how many jobs this agent has open at the site now.
	Active int
	// EstWaitS is how long the agent last estimated a job of this size would
	// wait here; WaitKnown is false when it has no estimate.
	EstWaitS  int
	WaitKnown bool
}

// Decision is a Decider's whole vocabulary: take it, or not now.
type Decision struct {
	Accept bool
	// Detail says why not, for the person whose job it is.
	Detail string
	// RetryAfterS suggests when to offer again; 0 leaves it to the control plane.
	RetryAfterS int
}

// Decider is asked whether to take an offer the site's policy allows.
type Decider interface {
	Name() string
	Offer(f OfferFacts) Decision
}

// AcceptAll takes everything policy allows. It is what an agent does when it
// is given no Decider.
type AcceptAll struct{}

func (AcceptAll) Name() string              { return "accept-all" }
func (AcceptAll) Offer(OfferFacts) Decision { return Decision{Accept: true} }

// DeclineOverWait turns away work for the shared queue that the site expects
// to sit longer than MaxWaitS, so the control plane can place it somewhere it
// starts sooner rather than leave it queued here. Work for an allocation, and
// work when no estimate is known, is taken.
type DeclineOverWait struct{ MaxWaitS int }

func (DeclineOverWait) Name() string { return "decline-over-wait" }
func (d DeclineOverWait) Offer(f OfferFacts) Decision {
	if f.Target != protocol.TargetShared || !f.WaitKnown || f.EstWaitS <= d.MaxWaitS {
		return Decision{Accept: true}
	}
	return Decision{
		Detail:      fmt.Sprintf("this site expects the job to wait about %ds, and takes no work that would wait over %ds", f.EstWaitS, d.MaxWaitS),
		RetryAfterS: min(max(f.EstWaitS-d.MaxWaitS, 60), 3600),
	}
}
