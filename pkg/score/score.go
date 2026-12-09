// Package score ranks the feasible clusters a matcher returns for a job. It is
// pluggable, like policy: feasibility is the graph's job (matcher.Evaluate),
// GOODNESS is here. The manager scores every feasible candidate, breaks ties
// RANDOMLY (so the same cluster is not always returned), and commits to the
// best. A scorer also declares whether it needs the whole feasible set or can
// commit on the first feasible candidate (a match-first optimization that lets
// the manager skip scoring entirely).
package score

import (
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
			PricePerNodeHour: c.PricePerNodeHour, Trust: c.Trust, ExpectedWaitS: c.ExpectedWaitS}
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

	// The scorer declined to rank (NeedsFullSet false), so the order is whatever
	// the matcher produced and Ranked is empty. Said explicitly, because an empty
	// ranking otherwise looks like a bug.
	Unranked bool `json:"unranked,omitempty"`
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
