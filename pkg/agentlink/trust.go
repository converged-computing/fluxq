package agentlink

import (
	"math"
	"sort"

	"github.com/converged-computing/fluxq/pkg/queue"
	"time"
)

// Trust is how far a site's word has held up: what the control plane itself
// saw happen to the work it sent there, set against what the site had said.
//
// A site says two things that placement relies on. By taking a job it says
// the job will start; and with every heartbeat it says how long a job would
// wait. Neither can be checked in advance, and both can be wrong without
// anyone lying: a cloud has no capacity today, a scheduler's estimate is built
// on time limits nobody reaches. So each is checked afterwards, by our clock,
// and the record is a moving window: the last few jobs the site took
// (Config.TrustWindow of them), each with
//
//   - whether the site started it (kept) or did not (broken: handed back,
//     never answered, or lost with the agent), and for a broken one how long
//     the job spent there for nothing;
//   - for one that started, the wait the site had estimated and the wait it
//     turned out to have.
//
// The window is short on purpose. A site that has started a thousand jobs
// and now starts none must not be carried by the thousand.
//
// A site that declines a job has broken nothing: it said no before the job
// lost any time. Nor is a job that ran and failed counted against the site;
// that is the job's business.
//
// # How the record is read
//
// The question placement asks is: if this job is sent there now, what is the
// chance p that it starts? The answer comes from a small model of a site. A
// site is either delivering or it is not (a cloud region out of capacity, a
// queue that is closed). While it delivers it starts a share q of what it
// takes; while it does not, nothing starts.
//
//   - q is read from the window, leaving out the failures it ends with:
//     kept over kept-plus-broken, each outcome counting for half as much
//     once Config.TrustHalfLife has gone by, starting from one kept promise
//     so that a new site is believed. Failures that turned out to be an
//     outage are not in it: when a site starts a job again, the run of
//     failures before it, if it was more likely an outage than luck, is
//     dropped from the window. They said that the site was away, not what
//     it is like when it is there.
//   - The failures the window ends with, k in a row, are either bad luck
//     while delivering, which has chance (1-q)^k, or an outage. Weighed
//     against a prior chance outagePrior of an outage, that gives d, the
//     chance the site was not delivering when it last failed. Two failures
//     running at a site that otherwise delivers are taken for an outage;
//     six running at a site that fails half the time are still mostly luck.
//   - An outage that has lasted a time T is expected to last about as long
//     again: the chance it is over a time D after it was last seen is
//     D / (T + D + half-life). So a site with one failure is half believed
//     again after one half-life, and a site that has delivered nothing for a
//     day is not expected back in the next ten minutes.
//
// Then p = q * (1 - d * (1 - chance the outage is over)).
//
// A site that is failing is not sent work (reading.Held): if the chance a job
// sent there starts is below Config.TrustFloor, nothing goes there, however
// long the queue anywhere else. One job at a time is risked on it to find
// out whether that is still so (ProbeAt is when the last one went), at gaps
// that grow with how long the site has been failing, and what that job finds
// either ends the run of failures or lengthens it.
//
// And a site does not have to admit to failing to be seen to. A job that has
// been at a site far longer than any job it lately started took counts as a
// failure for as long as it stays unstarted (Link.late).
type Trust struct {
	// Seen is the window, oldest first.
	Seen []Outcome `json:",omitempty"`
	// ProbeAt is when a job was last sent to the site while the window
	// ended in failures.
	ProbeAt time.Time `json:",omitempty"`
}

// Outcome is one job a site took, as it turned out.
type Outcome struct {
	At   time.Time
	Kept bool `json:",omitempty"`
	// LostS is how long a job that was not started spent at the site.
	LostS float64 `json:",omitempty"`
	// Timed marks a started job whose wait was seen, and WasS is that wait.
	// Said marks one the site had given an estimate for, and SaidS is it.
	Timed bool    `json:",omitempty"`
	WasS  float64 `json:",omitempty"`
	Said  bool    `json:",omitempty"`
	SaidS float64 `json:",omitempty"`
}

// Defaults for the record. Twelve jobs are enough to tell a site that fails
// one time in two from one that fails one time in ten, and few enough that
// old behaviour does not outvote new. Half an hour forgets a lone failure
// within a working day. A floor of one in four holds a site after two
// failures running if it otherwise delivers, and leaves alone a site that
// fails one time in four as a matter of course.
const (
	DefaultTrustFloor    = 0.25
	DefaultTrustWindow   = 12
	DefaultTrustHalfLife = 30 * time.Minute
	maxTrustWindow       = 256
)

// outagePrior is the chance, before looking at how often a site fails anyway,
// that a run of failures is an outage. It is small: a site that fails one
// time in two will fail six times running every few hours, and that is not
// to be taken for an outage. luckFloor is the least any site is taken to
// fail when it is delivering, one job in twenty. Without it a site that has
// not failed lately would have its first failure read as an outage for
// certain; with it the first is probably luck, the second in a row probably
// is not, and the third is an outage.
//
// calibrationWeightS is added to both the wait a job had and the wait the
// site estimated before their ratio is taken, so that seconds of difference
// on a wait of nothing do not read as a site being wrong ten times over.
// factorQuantile is the share of jobs the correction is meant to cover;
// minFactor and maxFactor bound it.
const (
	outagePrior        = 0.01
	luckFloor          = 0.05
	calibrationWeightS = 600.0
	factorQuantile     = 0.75
	minFactor          = 0.1
	maxFactor          = 10.0
)

// reading is the record as it counts at one moment.
type reading struct {
	Streak int     // failures the record ends with, overdue jobs included
	Down   float64 // the chance those are an outage, not luck
	P      float64 // the chance a job sent now starts
	LostS  float64 // mean time a job that was not started spent there
	Factor float64 // what the site's wait estimates are multiplied by
	// Held: the site is not to be sent work for now, and NextTry is when
	// one job may next be risked on it.
	Held    bool
	NextTry time.Time
}

// openJob is a job a site has and has not started: since when, and the wait
// the site had estimated for it.
type openJob struct {
	since time.Time
	saidS float64
	nodes int
}

// lateJob is a job a site has and has not started, for longer than anything
// it has lately started took (see Link.late).
type lateJob struct {
	since time.Time // when the site took it
	at    time.Time // when it became overdue
}

// at reads the record. late is the site's overdue jobs: each counts as a
// failure at the end of the record for as long as it stays unstarted, so
// that a site which has stopped delivering is seen to have stopped before it
// gets round to saying so.
func (t Trust) at(now time.Time, cfg Config, late []lateJob) reading {
	half := cfg.TrustHalfLife
	var r reading
	real := 0
	for i := len(t.Seen) - 1; i >= 0 && !t.Seen[i].Kept; i-- {
		real++
	}
	r.Streak = real + len(late)
	// first and last: when the run of failures at the end began, and when
	// the site was last seen failing. recent: its latest failure of any
	// kind, run or not.
	var first, last, recent time.Time
	if real > 0 {
		first, last = t.Seen[len(t.Seen)-real].At, t.Seen[len(t.Seen)-1].At
	}
	for _, j := range late {
		if first.IsZero() || j.at.Before(first) {
			first = j.at
		}
		if j.at.After(last) {
			last = j.at
		}
	}
	recent = last
	// What the site was like is judged as of when the run of failures
	// began, if there is one: while it lasts, the successes before it grow
	// old, and if they were allowed to fade the site would come to look
	// like one that had never failed, and any run like an outage.
	asOf := now
	if r.Streak > 0 {
		asOf = first
	}
	kept, broken, lost, n := 0.0, 0.0, 0.0, 0
	var ratios []weighted
	for i, o := range t.Seen {
		if !o.Kept {
			lost, n = lost+o.LostS, n+1
			if o.At.After(recent) {
				recent = o.At
			}
		}
		if i >= len(t.Seen)-real {
			continue // the run of failures at the end is read on its own
		}
		w := fade(asOf.Sub(o.At), half)
		if !o.Kept {
			broken += w
			continue
		}
		kept += w
		if o.Timed && o.Said {
			ratios = append(ratios, weighted{(o.WasS + calibrationWeightS) / (o.SaidS + calibrationWeightS), fade(now.Sub(o.At), half)})
		}
	}
	for _, j := range late {
		lost, n = lost+now.Sub(j.since).Seconds(), n+1
	}
	if n > 0 {
		r.LostS = lost / float64(n)
	}
	r.Factor = factor(ratios)
	q := (kept + 1) / (kept + broken + 1)
	r.P = q
	if t.ProbeAt.After(last) {
		last = t.ProbeAt
	}
	if r.Streak > 0 {
		luck := (1 - outagePrior) * math.Pow(math.Max(1-q, luckFloor), float64(r.Streak))
		r.Down = outagePrior / (outagePrior + luck)
		over := 0.0
		if since := now.Sub(last); since > 0 {
			over = float64(since) / float64(now.Sub(first)+half)
		}
		r.P = q * (1 - r.Down*(1-math.Min(over, 1)))
	}
	// Held. If, taking the run of failures at face value, the chance that a
	// job sent there starts is below cfg.TrustFloor, the site is sent
	// nothing, whatever there is to gain: a failing site is
	// not where work goes. One job is risked on it now and then to find out
	// whether that is still so. The gap to the next try is half of how long
	// the site has been failing, never less than half a half-life nor more
	// than two, and it is counted from the last failure or the last try.
	if cfg.TrustFloor > 0 && q*(1-r.Down) < cfg.TrustFloor && !recent.IsZero() {
		if t.ProbeAt.After(recent) {
			recent = t.ProbeAt
		}
		gap := half / 2
		if r.Streak > 0 {
			gap = min(max((recent.Sub(first)+half)/2, half/2), 2*half)
		}
		r.NextTry = recent.Add(gap)
		r.Held = now.Before(r.NextTry)
	}
	return r
}

// fade is how much something this old counts.
func fade(age, half time.Duration) float64 {
	if age <= 0 || half <= 0 {
		return 1
	}
	return math.Exp2(-float64(age) / float64(half))
}

type weighted struct{ x, w float64 }

// factor is what a site's wait estimates are multiplied by to agree with what
// was seen: above 1 for a site whose jobs wait longer than it says, below 1
// for one that over-states. Each job that started gives a ratio of the wait
// it had to the wait the site estimated, and the factor is the ratio that
// three jobs in four (by weight) did not exceed, not their average. One
// number has to serve jobs of every size, and a scheduler's estimate is not
// wrong by the same amount for all of them: small jobs slip into gaps and
// wait far less than said, large ones do not. An average would promise the
// large job the small job's luck.
//
// Before anything is seen the factor is 1, and the site's unseen agreement
// (one job's worth) is weighed in with what is seen.
func factor(ratios []weighted) float64 {
	ratios = append(ratios, weighted{1, 1})
	sort.Slice(ratios, func(i, j int) bool { return ratios[i].x < ratios[j].x })
	total := 0.0
	for _, r := range ratios {
		total += r.w
	}
	f, sum := ratios[len(ratios)-1].x, 0.0
	for _, r := range ratios {
		if sum += r.w; sum >= factorQuantile*total {
			f = r.x
			break
		}
	}
	return math.Min(math.Max(f, minFactor), maxFactor)
}

// add puts one more outcome in the window and drops the oldest past its size.
func (t *Trust) add(o Outcome, window int) {
	t.Seen = append(t.Seen, o)
	if over := len(t.Seen) - window; over > 0 {
		t.Seen = append([]Outcome(nil), t.Seen[over:]...)
	}
}

// PenaltyS is the time a job should expect to lose to this site's broken
// promises, in seconds.
//
// If a job sent here starts with chance p, and otherwise comes back after L
// seconds to be placed again, then sending it here first is worth it only
// when the site's wait plus L(1-p)/p is less than the wait anywhere else:
// the job pays L once for every failure before the success.
func (r reading) PenaltyS() float64 {
	if r.LostS <= 0 || r.P >= 1 {
		return 0
	}
	if r.P <= 0 {
		return maxWaitS
	}
	return math.Min(r.LostS*(1-r.P)/r.P, maxWaitS)
}

// Standing is a site's record as placement uses it.
type Standing struct {
	// Trust is the chance a job sent there now starts there (see Trust).
	Trust float64 `json:"trust"`
	// Kept and Broken count the jobs in the window that the site started
	// and did not start. FailedInARow is how many the window ends with that
	// it did not.
	Kept         int `json:"kept"`
	Broken       int `json:"broken"`
	FailedInARow int `json:"failed_in_a_row"`
	// WaitFactor is what its wait estimates are multiplied by.
	WaitFactor float64 `json:"wait_factor"`
	// PenaltyS is the time a job should expect to lose to broken promises.
	PenaltyS int `json:"penalty_s"`
	// Held: the site is failing and is not being sent work; NextTryAt is
	// when one job will next be risked on it.
	Held      bool       `json:"held,omitempty"`
	NextTryAt *time.Time `json:"next_try_at,omitempty"`
	// ExpectedWaitS is the control plane's own expectation for a job of the
	// size asked about: the site's estimate, corrected, plus the penalty. It
	// is nil when the site gave no estimate and there is nothing against it.
	ExpectedWaitS *int `json:"expected_wait_s,omitempty"`
}

func (l *Link) trustOn() bool { return l.cfg.TrustHalfLife > 0 }

// Standing is the record of the site behind a cluster, and what a job of
// this many nodes should expect to wait there given that record. It is
// unknown for a cluster with no agent, for an allocation (which is ours, and
// accounted for exactly), and when the record is not kept (a negative
// Config.TrustHalfLife).
func (l *Link) Standing(cluster string, nodes int) (Standing, bool) {
	return l.StandingAsk(cluster, Ask{Nodes: nodes})
}

// StandingAsk is Standing for a job whose queue and time limit are known.
func (l *Link) StandingAsk(cluster string, ask Ask) (Standing, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	a, _, al, ok := l.route(cluster)
	if !ok || al != nil || !l.trustOn() {
		return Standing{}, false
	}
	t := l.read(a)
	s := Standing{Trust: t.P, FailedInARow: t.Streak, WaitFactor: t.Factor, PenaltyS: int(math.Round(t.PenaltyS())), Held: t.Held}
	if t.Held {
		next := t.NextTry.UTC()
		s.NextTryAt = &next
	}
	for _, o := range a.Trust.Seen {
		if o.Kept {
			s.Kept++
		} else {
			s.Broken++
		}
	}
	est, said := waitOf(a, ask)
	if said || s.PenaltyS > 0 {
		w := int(math.Min(math.Round(float64(est)*s.WaitFactor)+float64(s.PenaltyS), maxWaitS))
		s.ExpectedWaitS = &w
	}
	return s, true
}

// read is the site's record as it counts now, with the jobs it is late in
// starting. l.mu is held.
func (l *Link) read(a Agent) reading {
	now := l.now()
	return a.Trust.at(now, l.cfg, l.late(a, now))
}

// overdueTimes is how many times longer than the slowest start in its record
// a site may take over a job before the job counts as overdue, and
// overdueSeen how many timed starts the record must hold before anything is
// called overdue at all.
const (
	overdueTimes = 2
	overdueSeen  = 3
)

// late lists the jobs a site has taken and not started for longer than
// overdueTimes the longest it took to start any job in its record, or the
// wait it estimated for this one if that was longer, plus two heartbeats for
// the news to arrive. A site with a queue that said the job would wait an
// hour is not late at ten minutes; a cloud whose instances come up in two
// is. (A site cannot buy patience by estimating long waits without also
// being ranked on them.) l.mu is held.
//
// The list of what is out at each site is kept in memory only. After a
// restart it is empty, and a site is judged on outcomes alone until work is
// sent again.
func (l *Link) late(a Agent, now time.Time) []lateJob {
	open := l.open[a.ID]
	if len(open) == 0 {
		return nil
	}
	seen, longest := 0, 0.0
	for _, o := range a.Trust.Seen {
		if o.Kept && o.Timed {
			seen, longest = seen+1, math.Max(longest, o.WasS)
		}
	}
	if seen < overdueSeen {
		return nil
	}
	var out []lateJob
	for _, o := range open {
		limit := time.Duration(overdueTimes*math.Max(longest, o.saidS)*float64(time.Second)) + 2*l.cfg.HeartbeatInterval
		if now.Sub(o.since) > limit {
			out = append(out, lateJob{since: o.since, at: o.since.Add(limit)})
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].since.Before(out[j].since) })
	return out
}

// track keeps the list of jobs each site has and has not started. Every
// change to a work record passes through here. l.mu is held.
func (l *Link) track(w Work, site string) {
	key := workKey{w.Work, w.Attempt}
	if w.Judged || w.Cluster != site || (w.State != queue.Offered && w.State != queue.Pending) {
		delete(l.open[w.Agent], key)
		return
	}
	if l.open[w.Agent] == nil {
		l.open[w.Agent] = map[workKey]openJob{}
	}
	o := openJob{since: w.AcceptedAt, nodes: w.Nodes}
	if o.since.IsZero() {
		o.since = w.OfferedAt
	}
	if w.EstWaitS != nil {
		o.saidS = float64(*w.EstWaitS)
	}
	l.open[w.Agent][key] = o
}

// kept records that the site started a job it took. waited is how long the
// job was there before it started, when that was seen (it is not when the
// first thing heard of the job was that it had ended). l.mu is held.
func (l *Link) kept(a *Agent, w *Work, waited time.Duration, seen bool) {
	if w.Judged || !l.trustOn() {
		return
	}
	w.Judged = true
	// The run of failures this ends, read without the jobs that are merely
	// late (this one may have been among them).
	if r := a.Trust.at(l.now(), l.cfg, nil); r.Streak > 0 && r.Down >= 0.5 {
		a.Trust.Seen = a.Trust.Seen[:len(a.Trust.Seen)-r.Streak] // that was an outage, and it is over
	}
	o := Outcome{At: l.now().UTC(), Kept: true}
	if seen {
		o.Timed, o.WasS = true, math.Max(waited.Seconds(), 0)
		if w.EstWaitS != nil {
			o.Said, o.SaidS = true, float64(*w.EstWaitS)
		}
	}
	a.Trust.add(o, l.cfg.TrustWindow)
}

// broken records that the site took a job and did not start it, and how long
// the job was there. l.mu is held.
func (l *Link) broken(a *Agent, w *Work, lost time.Duration) {
	if w.Judged || !l.trustOn() {
		return
	}
	w.Judged = true
	a.Trust.add(Outcome{At: l.now().UTC(), LostS: math.Max(lost.Seconds(), 0)}, l.cfg.TrustWindow)
}
