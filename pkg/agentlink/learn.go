package agentlink

import (
	"math"
	"time"

	"github.com/converged-computing/fluxq/pkg/waitmodel"
)

// The control plane's own view of how long a job would wait at a site. It
// is made of three things it can see without being told:
//
//   - how long the jobs it sent there took to start (waitmodel, one model a
//     site, updated as each job starts);
//   - the jobs it has sent there that have not started: how many, how many
//     nodes they ask for, and how long the longest has waited so far. A site
//     that has started nothing has taught the model nothing, and this is
//     what is known of it meanwhile;
//   - for a site none of its jobs has started at, the sites where some have.
//
// None of it needs the site to say anything, which is the point: it is what
// placement goes on where a site states no wait, and what a site's stated
// wait can be set against where it does.

// Learned is that view of one site, for one job.
type Learned struct {
	// WaitS is the wait expected, in seconds, and Known whether there is
	// anything behind it. Spread is how uncertain it is (waitmodel.Estimate).
	WaitS  int     `json:"wait_s"`
	Known  bool    `json:"known"`
	Spread float64 `json:"spread,omitempty"`
	// Seen is how many of our jobs have been seen to start at the site. At
	// zero with Known, the estimate is from the other sites.
	Seen int `json:"seen"`
	// Out is how many jobs we have sent there that have not started,
	// OutNodes the nodes they ask for, and OpenS how long the longest of
	// them has been there.
	Out      int `json:"out"`
	OutNodes int `json:"out_nodes,omitempty"`
	OpenS    int `json:"open_s,omitempty"`
}

// Estimate is the learned wait as a waitmodel.Estimate, for a bound on it.
func (v Learned) Estimate() waitmodel.Estimate {
	return waitmodel.Estimate{WaitS: v.WaitS, Spread: v.Spread, Seen: v.Seen}
}

// learned is the model's estimate for a job at an agent's site, from the
// site itself if a job has started there, otherwise from the sites where
// one has. l.mu is held.
func (l *Link) learned(a Agent, ask Ask, ahead int) (waitmodel.Estimate, bool) {
	now, q := l.now(), waitmodel.Ask{Nodes: ask.Nodes, Ahead: ahead}
	if e, ok := a.Learn.Predict(q, now, l.cfg.LearnHalfLife); ok {
		return e, true
	}
	var others []waitmodel.Estimate
	for _, o := range l.Store.Agents() {
		if o.ID == a.ID || o.Revoked {
			continue
		}
		// Asked as it would be there with nothing of ours ahead: how full
		// we have made another site says nothing of this one.
		if e, ok := o.Learn.Predict(waitmodel.Ask{Nodes: ask.Nodes}, now, l.cfg.LearnHalfLife); ok {
			others = append(others, e)
		}
	}
	return waitmodel.Pool(others)
}

// Learned is the control plane's own view of the site behind a cluster for
// a job. It is not given (false) for a cluster with no agent, or for an
// allocation or a cluster enrolled as owned, which are ours and accounted
// for exactly: nothing there waits behind anyone else's work.
func (l *Link) Learned(cluster string, ask Ask) (Learned, bool) {
	return l.LearnedAhead(cluster, ask, 0)
}

// LearnedAhead is Learned for a caller that knows of at least this many
// jobs on their way to the site: more, perhaps, than the site has yet been
// told of.
func (l *Link) LearnedAhead(cluster string, ask Ask, ahead int) (Learned, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	a, _, al, ok := l.route(cluster)
	if !ok || al != nil || a.Owned {
		return Learned{}, false
	}
	now := l.now()
	v := Learned{Seen: a.Learn.Seen}
	for _, o := range l.open[a.ID] {
		v.Out++
		v.OutNodes += max(o.nodes, 1)
		if s := int(now.Sub(o.since) / time.Second); s > v.OpenS {
			v.OpenS = s
		}
	}
	if e, ok := l.learned(a, ask, max(v.Out, ahead)); ok {
		v.WaitS, v.Spread, v.Known = e.WaitS, e.Spread, true
	}
	return v, true
}

// Cap is the most jobs the site behind a cluster last said it takes from us
// at once (max_active_jobs in its policy). It is not known for a cluster
// with no agent or a site that has not said. Nor is it given for what is
// ours (an allocation, a cluster enrolled as owned): how much of that is in
// use the control plane counts node by node already.
func (l *Link) Cap(cluster string) (jobs int, known bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	a, _, al, ok := l.route(cluster)
	if !ok || al != nil || a.Owned || a.Limits.MaxJobs <= 0 {
		return 0, false
	}
	return a.Limits.MaxJobs, true
}

// learn teaches the site's model one job that has just started: how long it
// waited, for what it asked and what was ahead of it. Once a job. l.mu is
// held, and the caller stores the agent.
func (l *Link) learn(a *Agent, w *Work, waited time.Duration) {
	if w.Learned || w.Cluster != a.Cluster {
		return // an allocation's start says nothing of the shared queue
	}
	w.Learned = true
	// Said once, here, for whoever learns a site's wait from the record of
	// what happened (package estimate does, from the event log).
	secs := math.Max(waited.Seconds(), 0)
	l.audit(Record{Kind: "started", Agent: a.ID, Work: w.Work, Attempt: w.Attempt, WaitedS: &secs})
	miss := a.Learn.Observe(waitmodel.Ask{Nodes: w.Nodes, Ahead: w.Ahead}, waited, l.now(), l.cfg.LearnHalfLife)
	if l.Logger != nil {
		expected := "nothing was expected (the first job seen to start there)"
		if w.LearnedS != nil {
			expected = "expected " + (time.Duration(*w.LearnedS) * time.Second).String()
		}
		l.Logger.Printf("agent-link learn cluster=%s work=%s#%d waited=%s %s; %d seen, error in the logarithm %.2f",
			a.Cluster, w.Work, w.Attempt, waited.Round(time.Second), expected, a.Learn.Seen, miss)
	}
}

// Forget drops what the control plane has learned about every site from the
// work it sent there: its own estimate of the wait, and its record of what
// the site did with what it took. What each site says of itself is kept,
// and so is work that is under way. It is for an experiment that sets one
// rule against another, each from the same start. Returns how many sites.
func (l *Link) Forget() (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	n := 0
	for _, a := range l.Store.Agents() {
		if a.Revoked {
			continue
		}
		a.Learn, a.Trust = waitmodel.Model{}, Trust{}
		if err := l.Store.PutAgent(a); err != nil {
			return n, err
		}
		n++
	}
	if l.Logger != nil {
		l.Logger.Printf("agent-link forgot what was learned of %d sites", n)
	}
	return n, nil
}

// LearnedAll is every site's model as it stands, by cluster: for looking at.
func (l *Link) LearnedAll() map[string]waitmodel.Model {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := map[string]waitmodel.Model{}
	for _, a := range l.Store.Agents() {
		if !a.Revoked {
			out[a.Cluster] = a.Learn
		}
	}
	return out
}
