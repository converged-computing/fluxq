// Package score ranks the feasible clusters a matcher returns for a job. It is
// pluggable, like policy: feasibility is the graph's job (matcher.Evaluate),
// GOODNESS is here. The manager scores every feasible candidate, breaks ties
// RANDOMLY (so the same cluster is not always returned), and commits to the
// best. A scorer also declares whether it needs the whole feasible set or can
// commit on the first feasible candidate (a match-first optimization that lets
// the manager skip scoring entirely).
package score

import (
	"errors"
	"fmt"
	"math"
	"math/rand"
	"sort"

	"github.com/converged-computing/fluxq/pkg/jobspec"
	"github.com/converged-computing/fluxq/pkg/matcher"
)

type Scorer interface {
	Name() string
	// NeedsFullSet=false lets the manager commit on the first feasible cluster
	// (no cross-cluster comparison), collapsing the two passes into one.
	NeedsFullSet() bool
	// Score a single feasible candidate; higher is better.
	Score(js jobspec.Jobspec, c matcher.Candidate) float64
}

// Default balances two things: prefer clusters that satisfy MORE of the job's
// requested subsystems, then best-fit on containment (least wasted capacity, so
// big jobs do not fragment small clusters). Slot-locality can be folded in as a
// further term later.
type Default struct{}

func (Default) Name() string       { return "default" }
func (Default) NeedsFullSet() bool { return true }

func (Default) Score(js jobspec.Jobspec, c matcher.Candidate) float64 {
	if !c.Feasible {
		return -1
	}
	matched := float64(len(c.Matched))
	// best-fit: fewer leftover free nodes beyond the ask scores higher.
	surplus := c.FreeNodes - js.Nodes()
	if surplus < 0 {
		surplus = 0
	}
	fit := 1.0 / float64(1+surplus)
	// free-now is a mild bonus so runnable-now beats feasible-but-full ties.
	free := 0.0
	if c.FreeNow {
		free = 0.5
	}
	return matched*10 + fit + free + ownedFree(c) + wait(c)
}

// wait takes points off a cluster for how long the job would sit in its queue
// before starting. That is the cluster's own estimate, or, where the control
// plane keeps a record of the cluster, its estimate corrected by that record
// (matcher.Candidate.WaitS). Two sites that are otherwise equal are then no
// longer a coin toss: the job goes where it starts sooner.
//
// The penalty grows with the wait and levels off: nothing for no wait, half
// of waitWeight at waitHalfS, never more than waitWeight. So a long queue
// outweighs a better fit and the free-now bonus together (1.5 at most), a
// short one does not, and no wait is ever worth giving up a matched
// subsystem (10). A cluster that gave no estimate is not penalised.
const (
	waitWeight = 3.0
	waitHalfS  = 600.0
)

func wait(c matcher.Candidate) float64 {
	s, known := c.WaitS()
	if !known || s <= 0 {
		return 0
	}
	w := float64(s)
	return -waitWeight * w / (w + waitHalfS)
}

// ownedFree puts resources we hold and can start on at once ahead of a queue
// somebody else runs: there the job waits behind work we cannot see, and here
// the allocation is already paid for. It outweighs fit and free-now together,
// and never a matched subsystem.
func ownedFree(c matcher.Candidate) float64 {
	if c.Owned && c.FreeNow {
		return 2
	}
	return 0
}

// Cost sends a job where it costs its owner least, counting the owner's time
// as money. For each site that could run the job it adds up two things:
//
//   - what the site charges: its price per node-hour, times the job's nodes,
//     times the hours the job asks for;
//   - what the waiting costs: the wait expected at the site, in hours, times
//     WaitValuePerHour. The wait is the site's own estimate, corrected by
//     the control plane's record of the site where it keeps one.
//
// and the site with the smallest sum wins. WaitValuePerHour is the one knob:
// what an hour of this work arriving sooner is worth, in the unit the sites
// price in. At 0 the cheapest site wins however long its queue; as it grows,
// paying to start sooner wins for more and more jobs; with no prices at all
// it is simply "start soonest".
//
// A site that states no price is taken to cost nothing, and one that gives no
// wait estimate to have no wait: an owner comparing a cluster they already
// have time on with a cloud they pay for needs only the cloud to say its
// price. A job with no duration is costed as one hour.
type Cost struct {
	WaitValuePerHour float64
}

func (Cost) Name() string       { return "cost" }
func (Cost) NeedsFullSet() bool { return true }

func (s Cost) terms(js jobspec.Jobspec, c matcher.Candidate) (price, waiting float64) {
	hours := js.Duration().Hours()
	if hours <= 0 {
		hours = 1
	}
	if c.PricePerNodeHour != nil {
		price = *c.PricePerNodeHour * float64(max(js.Nodes(), 1)) * hours
	}
	if w, known := c.WaitS(); known && w > 0 {
		waiting = float64(w) / 3600 * s.WaitValuePerHour
	}
	return price, waiting
}

func (s Cost) Score(js jobspec.Jobspec, c matcher.Candidate) float64 {
	if !c.Feasible {
		return -math.MaxFloat64
	}
	price, waiting := s.terms(js, c)
	return -(price + waiting)
}

// Explain gives the two sums the score is made of.
func (s Cost) Explain(js jobspec.Jobspec, c matcher.Candidate) map[string]float64 {
	if !c.Feasible {
		return map[string]float64{"infeasible": -1}
	}
	price, waiting := s.terms(js, c)
	return map[string]float64{"price": -price, "waiting": -waiting}
}

// Wait sends a job where it is expected to start soonest, and looks at
// nothing else: not fit, not price. The wait is the one the control plane
// arrived at for the site (matcher.Candidate.WaitS): what the site said,
// corrected, or the control plane's own estimate where the site said
// nothing. A site with no wait known at all counts as none.
type Wait struct{}

func (Wait) Name() string       { return "wait" }
func (Wait) NeedsFullSet() bool { return true }

func (Wait) Score(js jobspec.Jobspec, c matcher.Candidate) float64 {
	if !c.Feasible {
		return -math.MaxFloat64
	}
	w, _ := c.WaitS()
	return -float64(max(w, 0))
}

func (s Wait) Explain(js jobspec.Jobspec, c matcher.Candidate) map[string]float64 {
	return map[string]float64{"wait_s": s.Score(js, c)}
}

// Spread sends a job to the site with the fewest of our own jobs that have
// not started yet, so that many jobs submitted together are dealt out among
// the sites and no one of them is given the lot. Between sites with the same
// number, the shorter expected wait wins; the wait never outweighs one job.
type Spread struct{}

func (Spread) Name() string       { return "spread" }
func (Spread) NeedsFullSet() bool { return true }

func (Spread) terms(c matcher.Candidate) (out, waiting float64) {
	w, _ := c.WaitS()
	wait := float64(max(w, 0))
	return -float64(c.Out), -wait / (wait + waitHalfS)
}

func (s Spread) Score(js jobspec.Jobspec, c matcher.Candidate) float64 {
	if !c.Feasible {
		return -math.MaxFloat64
	}
	out, waiting := s.terms(c)
	return out + waiting
}

func (s Spread) Explain(js jobspec.Jobspec, c matcher.Candidate) map[string]float64 {
	out, waiting := s.terms(c)
	return map[string]float64{"not_started": out, "wait": waiting}
}

// Random scores every site the same, so the shuffle that breaks ties
// chooses: any site that could run the job, with equal chance. It is what
// the other policies are measured against.
type Random struct{}

func (Random) Name() string                                     { return "random" }
func (Random) NeedsFullSet() bool                               { return true }
func (Random) Score(jobspec.Jobspec, matcher.Candidate) float64 { return 0 }

// FirstFeasible commits to the first feasible cluster (queue/registration
// order), skipping cross-cluster comparison — the match-first policy.
type FirstFeasible struct{}

func (FirstFeasible) Name() string                                     { return "first-feasible" }
func (FirstFeasible) NeedsFullSet() bool                               { return false }
func (FirstFeasible) Score(jobspec.Jobspec, matcher.Candidate) float64 { return 0 }

// Seeds gives the seed for each ranking's tie-break shuffle. It is random by
// default. A simulation replaces it with a seeded source so that a whole run
// can be repeated exactly; nothing else should.
var Seeds = rand.Int63

// Rank scores and orders the feasible candidates, breaking ties randomly. It
// shuffles first, then stable-sorts by score descending, so equal scores come
// back in random order (no always-same-cluster bias).
func Rank(s Scorer, js jobspec.Jobspec, cands []matcher.Candidate) []matcher.Candidate {
	ranked, _ := RankWithTrace(s, js, cands)
	return ranked
}

// RankWithTrace ranks the feasible candidates and returns a record of how.
//
// Rank alone answers "where did it go" and discards everything that would answer
// "why". The clusters that were rejected, and which subsystem each was missing,
// are the interesting half: a placement that differs between two runs is only
// evidence if you can say what distinguished the alternatives. The tie-break is
// a shuffle, so its seed is recorded too, or an arbitrary choice between equal
// scores is indistinguishable from a decision.
func RankWithTrace(s Scorer, js jobspec.Jobspec, cands []matcher.Candidate) (
	[]matcher.Candidate, Trace) {

	tr := Trace{
		Considered: len(cands),
		Scorer:     fmt.Sprintf("%T", s),
		Rejected:   []Rejection{},
	}

	feasible := make([]matcher.Candidate, 0, len(cands))
	for _, c := range cands {
		if c.Feasible {
			feasible = append(feasible, c)
			continue
		}
		tr.Rejected = append(tr.Rejected, Rejection{
			Cluster:   c.Cluster,
			Missing:   c.Missing,
			Matched:   c.Matched,
			FreeNodes: c.FreeNodes,
		})
	}
	tr.Feasible = len(feasible)

	// The seed is recorded so a tie-break can be replayed. Without it, two runs
	// that scored identically and landed differently look like a decision.
	// The candidates are put in a fixed order first: a seed replays a shuffle
	// only from the same starting order, and an engine may answer in any.
	sort.SliceStable(feasible, func(i, j int) bool { return feasible[i].Cluster < feasible[j].Cluster })
	tr.ShuffleSeed = Seeds()
	shuffler := rand.New(rand.NewSource(tr.ShuffleSeed))
	shuffler.Shuffle(len(feasible), func(i, j int) {
		feasible[i], feasible[j] = feasible[j], feasible[i]
	})

	for i := range feasible {
		feasible[i].Score = s.Score(js, feasible[i])
	}
	// A cluster we cannot reach right now goes after every one we can,
	// whatever it scored: its numbers are from before it went quiet.
	sort.SliceStable(feasible, func(i, j int) bool {
		if on, off := feasible[i].Offline == "", feasible[j].Offline == ""; on != off {
			return on
		}
		return feasible[i].Score > feasible[j].Score
	})

	for _, c := range feasible {
		e := Ranking{Cluster: c.Cluster, Score: c.Score, Matched: c.Matched,
			FreeNow: c.FreeNow, FreeNodes: c.FreeNodes, Offline: c.Offline, EstWaitS: c.EstWaitS,
			PricePerNodeHour: c.PricePerNodeHour, Trust: c.Trust, ExpectedWaitS: c.ExpectedWaitS,
			WaitFrom: c.WaitFrom, LearnedWaitS: c.LearnedWaitS, Out: c.Out}
		if d, ok := s.(Explainer); ok {
			e.Terms = d.Explain(js, c)
		}
		tr.Ranked = append(tr.Ranked, e)
	}
	if len(feasible) > 0 {
		tr.Selected = feasible[0].Cluster
		// A tie at the top means the shuffle chose, not the score.
		for _, c := range feasible[1:] {
			if c.Score == feasible[0].Score {
				tr.TiedAtTop = append(tr.TiedAtTop, c.Cluster)
			}
		}
		if len(tr.TiedAtTop) > 0 {
			tr.TiedAtTop = append([]string{tr.Selected}, tr.TiedAtTop...)
		}
	}
	return feasible, tr
}

// Trace records how a placement decision was reached, so it can be read back and
// argued with rather than taken on trust.
type Trace struct {
	Considered  int         `json:"considered"`
	Feasible    int         `json:"feasible"`
	Scorer      string      `json:"scorer"`
	Selected    string      `json:"selected,omitempty"`
	Ranked      []Ranking   `json:"ranked"`
	Rejected    []Rejection `json:"rejected"`
	ShuffleSeed int64       `json:"shuffle_seed"`
	// Clusters that scored the same as the winner. The order between them came
	// from the shuffle, so the choice is arbitrary and should be reported that way.
	TiedAtTop []string `json:"tied_at_top,omitempty"`

	// NotAsked are the clusters left out before the search, and why: the job
	// was not signed for it, it turned the job down, or nothing can be sent
	// to it now (it is quiet, full, its policy does not take the job, it said
	// "not now"). Considered counts the clusters that were asked. Set by the
	// scheduling pass; a /satisfy question asks every cluster.
	NotAsked []NotAsked `json:"not_asked,omitempty"`

	// The scorer declined to rank (NeedsFullSet false), so the order is whatever
	// the matcher produced and Ranked is empty. Said explicitly, because an empty
	// ranking otherwise looks like a bug.
	Unranked bool `json:"unranked,omitempty"`
}

// NotAsked is one cluster the search left out, and why.
type NotAsked struct {
	Cluster string `json:"cluster"`
	Why     string `json:"why"`
}

// Ranking is one feasible cluster and what it scored.
type Ranking struct {
	Cluster   string             `json:"cluster"`
	Score     float64            `json:"score"`
	Terms     map[string]float64 `json:"terms,omitempty"` // the score, broken down
	Matched   []string           `json:"matched,omitempty"`
	FreeNow   bool               `json:"free_now"`
	FreeNodes int                `json:"free_nodes"`
	Offline   string             `json:"offline,omitempty"` // why nothing can be sent there now
	// EstWaitS is the cluster's own estimate of the job's wait in its
	// queue, in seconds; nil when it gave none.
	EstWaitS *int `json:"est_wait_s,omitempty"`
	// PricePerNodeHour is what the cluster says a node costs for an hour;
	// nil when it gave none.
	PricePerNodeHour *float64 `json:"price_per_node_hour,omitempty"`
	// Trust and ExpectedWaitS are the control plane's own (see
	// matcher.Candidate); ExpectedWaitS is what the wait was scored on.
	Trust         *float64 `json:"trust,omitempty"`
	ExpectedWaitS *int     `json:"expected_wait_s,omitempty"`
	// WaitFrom is where ExpectedWaitS came from, LearnedWaitS the control
	// plane's own estimate whether or not it was used, and Out how many of
	// our jobs were at the site and not started (matcher.Candidate).
	WaitFrom     string `json:"wait_from,omitempty"`
	LearnedWaitS *int   `json:"learned_wait_s,omitempty"`
	Out          int    `json:"out,omitempty"`
}

// Rejection is one cluster that could not run the job, and what it lacked.
type Rejection struct {
	Cluster   string   `json:"cluster"`
	Missing   []string `json:"missing"` // subsystems that did not satisfy, or "containment"
	Matched   []string `json:"matched,omitempty"`
	FreeNodes int      `json:"free_nodes"`
}

// Explainer is a Scorer that can break its score into named terms. Optional: a
// scorer without it still ranks, the trace simply carries the total alone.
type Explainer interface {
	Explain(js jobspec.Jobspec, c matcher.Candidate) map[string]float64
}

// Explain breaks the default score into the terms that produced it, so a reader
// can see whether a cluster won on subsystem matches, on fit, or on being free.
func (d Default) Explain(js jobspec.Jobspec, c matcher.Candidate) map[string]float64 {
	if !c.Feasible {
		return map[string]float64{"infeasible": -1}
	}
	surplus := c.FreeNodes - js.Nodes()
	if surplus < 0 {
		surplus = 0
	}
	free := 0.0
	if c.FreeNow {
		free = 0.5
	}
	return map[string]float64{
		"matched":  float64(len(c.Matched)) * 10,
		"fit":      1.0 / float64(1+surplus),
		"free_now": free,
		"owned":    ownedFree(c),
		"wait":     wait(c),
		"surplus":  float64(surplus),
	}
}

// Names are the rules a control plane can be told to choose by.
const Names = "default, wait, cost, spread, random or first"

// Named is the rule of that name. waitValue is for cost alone: what an
// hour of a job starting sooner is worth, in the unit sites price in.
func Named(name string, waitValue float64) (Scorer, error) {
	if name != "cost" && waitValue != 0 {
		return nil, errors.New("a wait value is for the cost rule")
	}
	switch name {
	case "", "default":
		return Default{}, nil
	case "cost":
		if waitValue < 0 {
			return nil, errors.New("the wait value cannot be negative")
		}
		return Cost{WaitValuePerHour: waitValue}, nil
	case "wait":
		return Wait{}, nil
	case "spread":
		return Spread{}, nil
	case "random":
		return Random{}, nil
	case "first":
		return FirstFeasible{}, nil
	}
	return nil, fmt.Errorf("rule %q (want %s)", name, Names)
}
