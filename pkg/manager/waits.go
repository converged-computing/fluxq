package manager

import (
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/converged-computing/fluxq/pkg/estimate"
	"github.com/converged-computing/fluxq/pkg/matcher"
	"github.com/converged-computing/fluxq/pkg/queue"
)

// Seen is what the control plane has itself seen of a cluster, for one job:
// nothing in it is the cluster's word.
type Seen struct {
	// LearnedS is the wait it expects from how long jobs sent there took
	// to start, in seconds, and Known whether there is anything behind it.
	// Spread is how uncertain it is: the wait is within a factor of
	// e^Spread about two times in three. SeenJobs is how many jobs it has
	// seen start there; at zero the estimate is from the other clusters.
	LearnedS int
	Known    bool
	Spread   float64
	SeenJobs int
	// Out is how many jobs it has sent there that have not started,
	// OutNodes the nodes they ask for, and OpenS how long the longest of
	// them has been there, in seconds.
	Out, OutNodes, OpenS int
	// PenaltyS is the time a job should expect to lose there to work the
	// cluster took and did not start (its record).
	PenaltyS int
}

// WaitPolicy is how the wait a job is ranked on at a cluster is arrived at.
// The zero value is the default: what the cluster says, corrected by its
// record; where it says nothing, the control plane's own estimate.
type WaitPolicy struct {
	// Source is whose word comes first. "" or "site": the cluster's own
	// estimate, corrected by how its estimates have turned out. "learned":
	// the control plane's estimate wherever it has one, whatever the
	// cluster says. Both are the earlier way, kept to be compared with.
	//
	// "mixed" is the control plane's Estimator (package estimate): what
	// the site says, how long jobs that started took, and how long jobs
	// have waited there started or not, each counted by how right it has
	// been at that site. "stated", "starts" and "waiting" are one of those
	// alone.
	Source string
	// Unknown is what is done for a cluster that states no wait:
	//
	//   "" or "learn": the control plane's own estimate, from the jobs it
	//       has seen start there, or at the other clusters if none has;
	//   "none": it is ranked as having no wait (what was done before);
	//   "last": it is ranked as having the longest wait there is;
	//   "assume": it is taken to have the wait Assume.
	Unknown string
	Assume  time.Duration
	// Explore is how far a learned estimate is leant towards the hopeful
	// side, in deviations of its own uncertainty. At 0 a cluster is ranked
	// on the wait it most likely has. Above 0 a cluster little is known of
	// is ranked on a wait it may well beat, so that it is tried and found
	// out; one that is well known is hardly moved.
	Explore float64
}

// ParseWaits reads a wait policy as it is written on a command line:
// source is site or learned; unknown is learn, none, last, or a duration
// such as 10m; explore is between 0 and 5.
func ParseWaits(source, unknown string, explore float64) (WaitPolicy, error) {
	if source == "" {
		source = WaitFromSite
	}
	if unknown == "" {
		unknown = UnknownLearn
	}
	w := WaitPolicy{Source: source, Unknown: unknown, Explore: explore}
	if w.Source != WaitFromSite && w.Source != WaitFromLearned && !w.estimated() {
		return w, fmt.Errorf("wait from %q (want mixed, stated, starts or waiting; or site or learned, the earlier way)", source)
	}
	switch w.Unknown {
	case UnknownLearn, UnknownNone, UnknownLast:
	default:
		d, err := time.ParseDuration(w.Unknown)
		if err != nil || d < 0 {
			return w, fmt.Errorf("unknown wait %q (want learn, none, last, or a duration such as 10m)", unknown)
		}
		w.Unknown, w.Assume = UnknownAssume, d
	}
	if w.Explore < 0 || w.Explore > 5 {
		return w, errors.New("explore is between 0 and 5")
	}
	return w, nil
}

// The sources and unknowns a WaitPolicy takes.
const (
	WaitFromSite    = "site"
	WaitFromLearned = "learned"
	UnknownLearn    = "learn"
	UnknownNone     = "none"
	UnknownLast     = "last"
	UnknownAssume   = "assume"
	longestWaitS    = 30 * 24 * 3600
)

// estimated says whether the wait is the Estimator's.
func (p WaitPolicy) estimated() bool {
	switch p.Source {
	case estimate.NameMixed, estimate.NameStated, estimate.NameStarts, estimate.NameWaiting:
		return true
	}
	return false
}

func (p WaitPolicy) String() string {
	source := "what each site says, corrected by its record"
	switch p.Source {
	case WaitFromLearned:
		source = "the control plane's own estimate wherever it has one"
	case estimate.NameMixed:
		source = "the control plane's estimate: what the site says, the starts it has seen and the waiting it has seen, each counted by its record at the site"
	case estimate.NameStated:
		source = "what each site says, alone"
	case estimate.NameStarts:
		source = "how long the jobs seen to start took, alone"
	case estimate.NameWaiting:
		source = "starts for the time jobs have waited, alone"
	}
	unknown := "the control plane's own estimate"
	switch p.Unknown {
	case UnknownNone:
		unknown = "ranked as no wait"
	case UnknownLast:
		unknown = "ranked last"
	case UnknownAssume:
		unknown = "taken to be " + p.Assume.String()
	}
	explore := ""
	if p.Explore > 0 {
		explore = fmt.Sprintf("; estimates leant %.2g deviations towards the hopeful side", p.Explore)
	}
	return fmt.Sprintf("%s; a site that states none: %s%s", source, unknown, explore)
}

// apply works out the wait a job is ranked on at one cluster and writes it,
// with where it came from, into the candidate. The candidate comes with
// what the cluster said (EstWaitS) and that corrected by its record
// (ExpectedWaitS) already in it.
//
// est is the Estimator's word for the job at the cluster, nil when it has
// none or the policy is not to ask it.
func (p WaitPolicy) apply(c *matcher.Candidate, v Seen, nodes int, est *estimate.Estimate) {
	c.Out = v.Out
	// What has been sent and not started will take nodes the cluster still
	// counts as free. Without this, every job of a burst sees the same free
	// nodes and goes to the same place.
	if v.OutNodes > 0 {
		c.FreeNodes = max(c.FreeNodes-v.OutNodes, 0)
		if c.FreeNodes < nodes {
			c.FreeNow = false
		}
	}
	if p.estimated() {
		p.estimate(c, est)
		return
	}
	learned := 0
	if v.Known {
		middle := v.LearnedS
		c.LearnedWaitS = &middle
		// Leant towards the hopeful side by its own uncertainty.
		learned = int(math.Min(math.Max(math.Round((float64(v.LearnedS)+1)*math.Exp(-p.Explore*v.Spread)-1), 0), longestWaitS)) + v.PenaltyS
	}
	learnedFrom := fmt.Sprintf("learned (%d jobs seen to start there)", v.SeenJobs)
	if v.SeenJobs == 0 {
		learnedFrom = "learned from the other sites (no job has been seen to start there)"
	}

	said := c.EstWaitS != nil
	w, from, known := 0, "", false
	switch {
	case said && c.ExpectedWaitS != nil:
		w, from, known = *c.ExpectedWaitS, "the site, corrected by its record", true
	case said:
		w, from, known = *c.EstWaitS, "the site", true
	}
	switch {
	case p.Source == WaitFromLearned && v.Known:
		w, from, known = learned, learnedFrom, true
	case said:
		// A site's estimate is from before the jobs we have since sent it.
		// Where our own experience of the site says a job behind those
		// waits longer, that is believed.
		if v.Out > 0 && v.Known && v.SeenJobs > 0 && learned > w {
			w, from = learned, learnedFrom+", more than the site says, with "+fmt.Sprint(v.Out)+" of our jobs there not started"
		}
	default:
		switch p.Unknown {
		case UnknownNone:
			if v.PenaltyS > 0 {
				w, from, known = v.PenaltyS, "its record of work it took and did not start", true
			}
		case UnknownLast:
			w, from, known = longestWaitS, "it states no wait, and is ranked last", true
		case UnknownAssume:
			w, from, known = int(p.Assume/time.Second)+v.PenaltyS, "assumed: it states no wait", true
		default:
			if v.Known {
				w, from, known = learned, learnedFrom, true
			} else if v.PenaltyS > 0 {
				w, from, known = v.PenaltyS, "its record of work it took and did not start", true
			}
		}
	}
	// Whatever anyone expects, a job sent there has already waited this
	// long without starting, and the next one will not do better.
	// (Not for a site ranked as having no wait because it states none:
	// that choice is kept as it was, to be compared with.)
	if v.OpenS > w && (known || p.Unknown != UnknownNone) {
		w, from, known = v.OpenS, "a job sent there has waited this long and not started", true
	}
	if known {
		c.ExpectedWaitS, c.WaitFrom = &w, from
	}
}

// estimate ranks a cluster on the Estimator's wait: all of it, or one of
// its experts alone. Where the Estimator has nothing, what is done for a
// cluster that states no wait is done.
func (p WaitPolicy) estimate(c *matcher.Candidate, est *estimate.Estimate) {
	c.ExpectedWaitS, c.WaitFrom, c.LearnedWaitS = nil, "", nil
	if est != nil && p.Source != estimate.NameMixed {
		var alone *estimate.Estimate
		for _, part := range est.Parts {
			if part.Name == p.Source {
				alone = &estimate.Estimate{WaitS: part.WaitS, Spread: est.Spread, Parts: []estimate.Part{{Name: part.Name, WaitS: part.WaitS, Weight: 1}}}
			}
		}
		est = alone
	}
	if est != nil {
		middle := est.WaitS
		c.LearnedWaitS = &middle
		// Leant towards the hopeful side by its own uncertainty.
		w := est.At(-p.Explore)
		c.ExpectedWaitS, c.WaitFrom = &w, est.From()
		return
	}
	switch p.Unknown {
	case UnknownLast:
		w := longestWaitS
		c.ExpectedWaitS, c.WaitFrom = &w, "nothing is known of its wait, and it is ranked last"
	case UnknownAssume:
		w := int(p.Assume / time.Second)
		c.ExpectedWaitS, c.WaitFrom = &w, "assumed: nothing is known of its wait"
	}
}

// onSite is what the control plane has placed on one cluster and is still
// there: jobs in all, those of them that have not started, and the nodes
// those ask for.
type onSite struct{ jobs, unstarted, nodes int }

// placed counts, by cluster, the jobs placed and not over. It is counted
// from the control plane's own queue, where a job is on a cluster from the
// moment it is matched: the site hears of it a moment later, and a burst of
// jobs placed in one pass must each see the ones before it.
func (m *Manager) placed() map[string]onSite {
	out := map[string]onSite{}
	for _, j := range m.Queue.Active() {
		if j.ClusterID == "" {
			continue
		}
		on := out[j.ClusterID]
		on.jobs++
		if j.State != queue.Running {
			on.unstarted++
			on.nodes += max(j.Spec.Nodes(), 1)
		}
		out[j.ClusterID] = on
	}
	return out
}

// full says whether a cluster already has as many of our jobs as it takes
// at once. Offering it another would only be turned away, and a job turned
// away is not offered there again for minutes; a job that is not offered
// goes there as soon as one ends.
func (m *Manager) full(cluster string) (bool, string) {
	if m.Cap == nil {
		return false, ""
	}
	limit, known := m.Cap(cluster)
	if !known || limit <= 0 {
		return false, ""
	}
	if on := m.placed()[cluster]; on.jobs >= limit {
		return true, fmt.Sprintf("full: it has %d of our jobs, and takes %d at once (max_active_jobs in its site policy)", on.jobs, limit)
	}
	return false, ""
}
