// Package estimate is how long the control plane expects a job to wait at a
// site before it starts, and it is learned from the control plane's own jobs.
//
// # Why
//
// A site may say how long a job would wait (a scheduler's planned start).
// Measured across four HPC sites and two clouds, that word was wrong by
// factors of tens in both directions: a queue that advertised days started
// jobs in seconds, and one that advertised less started none. A rule that
// ranks sites on the stated wait pays for both mistakes, and a rule that
// ignores waits is caught the first time a queue stops moving. So the wait a
// job is ranked on is an estimate of the control plane's own, and what the
// site says is one voice in it.
//
// # The design
//
// An Estimator is told what happened to each job sent to a site (Observe)
// and asked what the next one should expect (Predict). It keeps no records
// of jobs that are over: a few numbers a site.
//
// Its state is a function of the observations it has been given, in order,
// and of nothing else. So it needs no file of its own. Started with nothing
// it knows nothing; given the control plane's event log from the beginning
// it is where it was before a restart; given one stretch of the log before
// each arm of an experiment, every arm starts from the same history.
// Replaying a recorded log through it offline is the same code as running
// it live.
//
// Behind the default Estimator are three experts, each a different way of
// knowing a wait:
//
//   - stated: what the site says (it has nothing to say of a site that
//     states no wait);
//   - starts: how long the jobs that started took to start, by size and by
//     how many of ours were ahead (package waitmodel);
//   - waiting: how many jobs start for each second our jobs spend waiting
//     at the site. Every second counts whether or not its job ever starts,
//     so a queue that starts nothing is learned from too, and so is the
//     first job sent to a site, minutes before it starts.
//
// The estimate is the experts' estimates weighted, site by site, by how
// right each has been there (exponential weights, as in prediction with
// expert advice: over time it does little worse at a site than the best of
// its experts there, without being told which that is). A site whose
// scheduler forecasts well keeps its say; one whose forecast is wrong loses
// it to what was seen, and gets it back if it comes right again.
package estimate

import (
	"fmt"
	"math"
	"sort"
	"strings"
	"sync"
	"time"
)

// Kind is what happened to a job at a site.
type Kind int

const (
	// Sent: the job was sent to the site.
	Sent Kind = iota
	// Started: it began to run there.
	Started
	// Gone: it left the site without having started (cancelled, handed
	// back, taken back, turned away after being taken).
	Gone
	// Closed: it is over and whether or when it started was not seen.
	// Nothing is learned from it but that it is no longer waiting.
	Closed
)

// Obs is one thing that happened to one job at one site.
type Obs struct {
	At      time.Time
	Kind    Kind
	Site    string
	Job     string
	Attempt int
	// Nodes is the job's size, and SaidS what the site said it would wait,
	// in seconds (nil when it said nothing). Both are of a Sent.
	Nodes int
	SaidS *int
	// WaitedS, of a Started, is how long the job waited, where that is
	// known better than by when the start was heard of (nil: from Sent to
	// At).
	WaitedS *float64
}

// Ask is the job a wait is wanted for.
type Ask struct {
	Nodes int
	// Ahead is how many of our own jobs are at the site and not started,
	// when the caller knows of more than the estimator has yet been told.
	Ahead int
	// SaidS is what the site says this job would wait; nil for nothing.
	SaidS *int
}

// Part is one expert's share in an estimate.
type Part struct {
	Name   string  `json:"name"`
	WaitS  int     `json:"wait_s"`
	Weight float64 `json:"weight"`
}

// Estimate is what a job should expect.
type Estimate struct {
	// WaitS is the wait expected, in seconds: as likely longer as shorter.
	WaitS int `json:"wait_s"`
	// Spread is how uncertain it is, as a standard deviation of the
	// logarithm: within a factor of e^Spread about two times in three.
	Spread float64 `json:"spread"`
	// Parts is what each expert said and how much it counted.
	Parts []Part `json:"parts,omitempty"`
}

// At is the estimate shifted by z standard deviations: negative for a wait
// the job may well beat, positive for one it will probably not exceed.
func (e Estimate) At(z float64) int {
	return clampS((float64(e.WaitS)+1)*math.Exp(z*e.Spread) - 1)
}

// From says in words where the estimate came from.
func (e Estimate) From() string {
	var parts []string
	for _, p := range e.Parts {
		if p.Weight >= 0.005 {
			parts = append(parts, fmt.Sprintf("%s %s (%.0f%%)", p.Name, (time.Duration(p.WaitS)*time.Second).String(), 100*p.Weight))
		}
	}
	if len(parts) == 0 {
		return "the control plane's estimate"
	}
	return "the control plane's estimate: " + strings.Join(parts, ", ")
}

// Estimator is the control plane's estimate of waits.
type Estimator interface {
	Name() string
	// Observe is told one thing that happened. Observations are given in
	// the order they happened.
	Observe(o Obs)
	// Predict is what a job sent to the site now should expect. It is not
	// known (false) while nothing bears on the site at all.
	Predict(site string, a Ask, now time.Time) (Estimate, bool)
	// Reset forgets everything.
	Reset()
}

// Job is a job of ours at a site that has not started, as the experts see it.
type Job struct {
	Site  string
	Nodes int
	// Ahead is how many of ours were there and not started when it was sent.
	Ahead int
	SaidS *int
	Sent  time.Time
}

// Expert is one way of knowing a wait. The Mix calls it under its own lock.
type Expert interface {
	Name() string
	Sent(j Job)
	Started(j Job, at time.Time)
	Gone(j Job, at time.Time)
	// Closed: the job is over and when it started was not seen.
	Closed(j Job)
	// Wait is the wait it expects, in seconds; false when it has nothing
	// to go on for the site.
	Wait(site string, a Ask, now time.Time) (float64, bool)
	Reset()
}

const (
	maxWaitS = 30 * 24 * 3600
	// rate is how fast an expert's weight follows its errors: an expert a
	// factor of e further off than another, once, counts for e^-rate of it.
	rate = 0.5
	// lossCap bounds one job's say: an error of a factor of e^5 or more
	// counts as that.
	lossCap = 25.0
	// share is the part of the weights spread back evenly after every
	// outcome, so that an expert that has been wrong for a long time is
	// heard again within a few jobs of coming right (fixed share).
	share = 0.02
	// errWindow is how many outcomes the measure of the mix's own error
	// looks back over, and startSpread what is assumed before there are two.
	errWindow   = 20
	startSpread = 1.0
)

func clampS(s float64) int { return int(math.Min(math.Max(math.Round(s), 0), maxWaitS)) }

func ln(s float64) float64 { return math.Log1p(math.Max(s, 0)) }

// loss is an expert's error on one job, squared, in the logarithm. For a job
// that has not started (yet, or ever) only an estimate shorter than it has
// waited is an error: nobody knows how much longer it would have been.
func loss(said, waited float64, started bool) float64 {
	d := ln(waited) - ln(said)
	if !started && d < 0 {
		return 0
	}
	return math.Min(d*d, lossCap)
}

type key struct {
	job     string
	attempt int
}

// open is a job that has not started, with what each expert said of it when
// it was sent (NaN for an expert that said nothing).
type open struct {
	Job
	said []float64
}

type siteState struct {
	weight []float64
	err2   float64
	errN   int
}

// Mix is the default Estimator: experts weighted by their record at each
// site. With one expert it is that expert alone. It is safe for concurrent use.
type Mix struct {
	mu      sync.Mutex
	name    string
	experts []Expert
	open    map[key]*open
	sites   map[string]*siteState
}

// New is a Mix of the experts given.
func New(name string, experts ...Expert) *Mix {
	m := &Mix{name: name, experts: experts}
	m.Reset()
	return m
}

// Names of the estimators Named makes.
const (
	NameMixed   = "mixed"
	NameStated  = "stated"
	NameStarts  = "starts"
	NameWaiting = "waiting"
)

// Named is the estimator of a name: mixed (the three experts, weighted),
// or one of stated, starts and waiting alone.
func Named(name string) (*Mix, error) {
	switch name {
	case NameMixed:
		return New(name, Stated{}, NewStarts(0), NewWaiting(0)), nil
	case NameStated:
		return New(name, Stated{}), nil
	case NameStarts:
		return New(name, NewStarts(0)), nil
	case NameWaiting:
		return New(name, NewWaiting(0)), nil
	}
	return nil, fmt.Errorf("estimator %q (want mixed, stated, starts or waiting)", name)
}

func (m *Mix) Name() string { return m.name }

func (m *Mix) Reset() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.open, m.sites = map[key]*open{}, map[string]*siteState{}
	for _, e := range m.experts {
		e.Reset()
	}
}

func (m *Mix) site(name string) *siteState {
	s := m.sites[name]
	if s == nil {
		s = &siteState{weight: make([]float64, len(m.experts))}
		for i := range s.weight {
			s.weight[i] = 1 / float64(len(m.experts))
		}
		m.sites[name] = s
	}
	return s
}

// ahead is how many of ours are at the site and not started.
func (m *Mix) ahead(site string) int {
	n := 0
	for _, o := range m.open {
		if o.Site == site {
			n++
		}
	}
	return n
}

func (m *Mix) Observe(o Obs) {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := key{o.Job, o.Attempt}
	if o.Kind == Sent {
		if _, again := m.open[k]; again || o.Site == "" {
			return
		}
		j := Job{Site: o.Site, Nodes: max(o.Nodes, 1), Ahead: m.ahead(o.Site), SaidS: o.SaidS, Sent: o.At}
		// What each expert says of it now is kept, to be set against what
		// happens: an estimate is judged on a job before it learns from it.
		a := Ask{Nodes: j.Nodes, Ahead: j.Ahead, SaidS: j.SaidS}
		said := make([]float64, len(m.experts))
		for i, e := range m.experts {
			said[i] = math.NaN()
			if w, ok := e.Wait(o.Site, a, o.At); ok {
				said[i] = w
			}
		}
		m.open[k] = &open{Job: j, said: said}
		for _, e := range m.experts {
			e.Sent(j)
		}
		// An expert with nothing to say until now may have something once
		// it knows a job has been sent (the first job anywhere: what is
		// assumed of a site before anything is seen). That is still said
		// before anything is known of how this job fares, and it is held
		// to it: otherwise the one expert that spoke of the first job
		// could not lose to those that had not yet.
		for i, e := range m.experts {
			if math.IsNaN(said[i]) {
				if w, ok := e.Wait(o.Site, a, o.At); ok {
					said[i] = w
				}
			}
		}
		return
	}
	j, ok := m.open[k]
	if !ok {
		return // not one we were told was sent, or already over
	}
	delete(m.open, k)
	waited := math.Max(o.At.Sub(j.Sent).Seconds(), 0)
	switch o.Kind {
	case Started:
		at := o.At
		if o.WaitedS != nil {
			// Never more than our own clock allows.
			waited = math.Min(math.Max(*o.WaitedS, 0), waited)
			at = j.Sent.Add(time.Duration(waited * float64(time.Second)))
		}
		m.judge(j, waited, true)
		for _, e := range m.experts {
			e.Started(j.Job, at)
		}
	case Gone:
		m.judge(j, waited, false)
		for _, e := range m.experts {
			e.Gone(j.Job, o.At)
		}
	case Closed:
		// Over, and how long it waited was not seen: what it waited is not
		// counted for or against anyone.
		for _, e := range m.experts {
			e.Closed(j.Job)
		}
	}
}

// judge moves a site's weights by how each expert did on one job, and keeps
// the mix's own error on jobs that started.
func (m *Mix) judge(j *open, waited float64, started bool) {
	s := m.site(j.Site)
	if started {
		if mid, ok := combine(s.weight, j.said); ok {
			d := ln(waited) - mid
			n := float64(min(s.errN, errWindow-1))
			s.err2 = (s.err2*n + d*d) / (n + 1)
			s.errN = min(s.errN+1, errWindow)
		}
	}
	// An expert that said nothing of this job is neither right nor wrong
	// about it: the weights of those that spoke are moved among themselves
	// and still add up to what they did, so that keeping quiet earns
	// nothing (the rule for experts that sometimes abstain).
	before, after := 0.0, 0.0
	for i, said := range j.said {
		if math.IsNaN(said) {
			continue
		}
		before += s.weight[i]
		s.weight[i] *= math.Exp(-rate * loss(said, waited, started))
		after += s.weight[i]
	}
	if after > 0 {
		for i, said := range j.said {
			if !math.IsNaN(said) {
				s.weight[i] *= before / after
			}
		}
	}
	sum := 0.0
	for _, w := range s.weight {
		sum += w
	}
	if sum <= 0 {
		sum = 1
	}
	n := float64(len(s.weight))
	for i := range s.weight {
		s.weight[i] = (1-share)*s.weight[i]/sum + share/n
	}
}

// combine is the weighted middle, in the logarithm, of the estimates that
// were given. It is not known when none was.
func combine(weight, said []float64) (float64, bool) {
	mid, sum := 0.0, 0.0
	for i, w := range said {
		if !math.IsNaN(w) {
			mid += weight[i] * ln(w)
			sum += weight[i]
		}
	}
	if sum <= 0 {
		return 0, false
	}
	return mid / sum, true
}

func (m *Mix) Predict(site string, a Ask, now time.Time) (Estimate, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	a.Nodes, a.Ahead = max(a.Nodes, 1), max(a.Ahead, m.ahead(site))
	said := make([]float64, len(m.experts))
	any := false
	for i, e := range m.experts {
		said[i] = math.NaN()
		if w, ok := e.Wait(site, a, now); ok {
			said[i], any = math.Min(math.Max(w, 0), maxWaitS), true
		}
	}
	if !any {
		return Estimate{}, false
	}
	// The weights as they stand, and then set against the jobs that are
	// waiting there now: an expert that says thirty seconds of a site
	// where a job of ours has waited twenty minutes is wrong already, and
	// is not believed while it says so. It is what the expert says now
	// that is set against them, not what it said when they were sent: one
	// that has learned from their waiting is not held to what it thought
	// before.
	weight := append([]float64(nil), m.site(site).weight...)
	for _, o := range m.open {
		if o.Site != site {
			continue
		}
		waited := math.Max(now.Sub(o.Sent).Seconds(), 0)
		for i, s := range said {
			if !math.IsNaN(s) {
				weight[i] *= math.Exp(-rate * loss(s, waited, false))
			}
		}
	}
	mid, _ := combine(weight, said)
	sum := 0.0
	for i := range said {
		if !math.IsNaN(said[i]) {
			sum += weight[i]
		}
	}
	est := Estimate{WaitS: clampS(math.Expm1(mid))}
	apart := 0.0
	for i, e := range m.experts {
		if math.IsNaN(said[i]) {
			continue
		}
		w := weight[i] / sum
		d := ln(said[i]) - mid
		apart += w * d * d
		est.Parts = append(est.Parts, Part{Name: e.Name(), WaitS: clampS(said[i]), Weight: w})
	}
	// As uncertain as its own record says, and never less than its experts
	// disagree.
	own := startSpread * startSpread
	if s := m.sites[site]; s != nil && s.errN >= 2 {
		own = s.err2
	}
	est.Spread = math.Sqrt(math.Max(own, apart))
	return est, true
}

// Weights is each site's weights as they stand, by expert name: for looking at.
func (m *Mix) Weights() map[string]map[string]float64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := map[string]map[string]float64{}
	for name, s := range m.sites {
		out[name] = map[string]float64{}
		for i, e := range m.experts {
			out[name][e.Name()] = s.weight[i]
		}
	}
	return out
}

// Replay resets the estimator and gives it the observations in order. With
// asOf not zero they are moved in time, all by the same amount, so that the
// last of them is at asOf: a history collected earlier is then as fresh, to
// every arm of an experiment that starts from it, as it was when it ended.
func Replay(e Estimator, obs []Obs, asOf time.Time) {
	e.Reset()
	sort.SliceStable(obs, func(i, j int) bool { return obs[i].At.Before(obs[j].At) })
	var shift time.Duration
	if !asOf.IsZero() && len(obs) > 0 {
		shift = asOf.Sub(obs[len(obs)-1].At)
	}
	for _, o := range obs {
		o.At = o.At.Add(shift)
		e.Observe(o)
	}
}
