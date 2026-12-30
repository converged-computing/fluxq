package estimate

import (
	"math"
	"time"

	"github.com/converged-computing/fluxq/pkg/waitmodel"
)

// Stated is what the site says. It learns nothing: how far its word is
// believed is for the weights.
type Stated struct{}

func (Stated) Name() string           { return NameStated }
func (Stated) Sent(Job)               {}
func (Stated) Started(Job, time.Time) {}
func (Stated) Gone(Job, time.Time)    {}
func (Stated) Closed(Job)             {}
func (Stated) Reset()                 {}
func (Stated) Wait(_ string, a Ask, _ time.Time) (float64, bool) {
	if a.SaidS == nil {
		return 0, false
	}
	return float64(*a.SaidS), true
}

// Starts is how long the jobs that started took to start: one waitmodel a
// site. It has nothing to say of a site where none has started.
type Starts struct {
	half  time.Duration
	sites map[string]*waitmodel.Model
}

// NewStarts is a Starts whose knowledge counts for half after half (0 is
// waitmodel's default).
func NewStarts(half time.Duration) *Starts {
	s := &Starts{half: half}
	s.Reset()
	return s
}

func (s *Starts) Name() string        { return NameStarts }
func (s *Starts) Reset()              { s.sites = map[string]*waitmodel.Model{} }
func (s *Starts) Sent(Job)            {}
func (s *Starts) Gone(Job, time.Time) {}
func (s *Starts) Closed(Job)          {}

func (s *Starts) Started(j Job, at time.Time) {
	m := s.sites[j.Site]
	if m == nil {
		m = &waitmodel.Model{}
		s.sites[j.Site] = m
	}
	m.Observe(waitmodel.Ask{Nodes: j.Nodes, Ahead: j.Ahead}, at.Sub(j.Sent), at, s.half)
}

func (s *Starts) Wait(site string, a Ask, now time.Time) (float64, bool) {
	if m := s.sites[site]; m != nil {
		if e, ok := m.Predict(waitmodel.Ask{Nodes: a.Nodes, Ahead: a.Ahead}, now, s.half); ok {
			return float64(e.WaitS), true
		}
	}
	// Of a site where none of ours has started it says nothing: what the
	// other sites are like is not knowledge of this one, and is counted
	// once, as a start's worth, by the Waiting expert.
	return 0, false
}

// DefaultWaitingHalfLife is how long it takes what the Waiting expert has
// seen to count for half. Shorter than the Starts expert's: it is the one
// that is meant to notice a queue stopping.
const DefaultWaitingHalfLife = time.Hour

// priorWaitS is the wait taken for a site, as one start's worth, where no
// job has been seen to start anywhere: a minute.
const priorWaitS = 60.0

// Waiting is how many jobs start for each second our jobs spend waiting at
// a site. A job that has waited an hour and not started is an hour of
// waiting with no start in it, counted as it passes and kept (fading) after
// the job is cancelled or moved, where a model of starts alone would have
// learned nothing. The wait expected is the waiting seen divided by the
// starts seen, with one start's worth of what the other sites are like
// counted in, so that a site with little to its name is taken to be like
// the rest until it shows otherwise.
type Waiting struct {
	half  time.Duration
	sites map[string]*waitingSite
}

type waitingSite struct {
	// starts and waited are what is over: jobs that started, and seconds
	// of waiting by jobs that have started or gone, each faded since at.
	starts, waited float64
	at             time.Time
	// open and sent are the jobs still waiting: how many, and the sum of
	// when they were sent (seconds since the epoch), which is all that is
	// needed to say how long they have waited in all at any moment.
	open int
	sent float64
}

// NewWaiting is a Waiting with a half-life (0 is DefaultWaitingHalfLife).
func NewWaiting(half time.Duration) *Waiting {
	if half <= 0 {
		half = DefaultWaitingHalfLife
	}
	w := &Waiting{half: half}
	w.Reset()
	return w
}

func (w *Waiting) Name() string { return NameWaiting }
func (w *Waiting) Reset()       { w.sites = map[string]*waitingSite{} }

func epoch(t time.Time) float64 { return float64(t.UnixNano()) / 1e9 }

func (w *Waiting) site(name string) *waitingSite {
	s := w.sites[name]
	if s == nil {
		s = &waitingSite{}
		w.sites[name] = s
	}
	return s
}

// fade ages what is over to now.
func (w *Waiting) fade(s *waitingSite, now time.Time) {
	if !s.at.IsZero() && now.After(s.at) {
		f := math.Exp2(-float64(now.Sub(s.at)) / float64(w.half))
		s.starts, s.waited = s.starts*f, s.waited*f
	}
	if s.at.IsZero() || now.After(s.at) {
		s.at = now
	}
}

func (w *Waiting) Sent(j Job) {
	s := w.site(j.Site)
	s.open++
	s.sent += epoch(j.Sent)
}

func (w *Waiting) over(j Job, at time.Time, started, counted bool) {
	s := w.site(j.Site)
	if s.open > 0 {
		s.open--
		s.sent -= epoch(j.Sent)
	}
	if s.open == 0 {
		s.sent = 0 // no rounding is carried from one busy spell to the next
	}
	if !counted {
		return
	}
	w.fade(s, at)
	s.waited += math.Max(at.Sub(j.Sent).Seconds(), 0)
	if started {
		s.starts++
	}
}

func (w *Waiting) Started(j Job, at time.Time) { w.over(j, at, true, true) }
func (w *Waiting) Gone(j Job, at time.Time)    { w.over(j, at, false, true) }
func (w *Waiting) Closed(j Job)                { w.over(j, time.Time{}, false, false) }

// seen is a site's starts and seconds waited as they stand at now, with
// the jobs still waiting counted up to now. It changes nothing.
func (w *Waiting) seen(s *waitingSite, now time.Time) (starts, waited float64) {
	starts, waited = s.starts, s.waited
	if !s.at.IsZero() && now.After(s.at) {
		f := math.Exp2(-float64(now.Sub(s.at)) / float64(w.half))
		starts, waited = starts*f, waited*f
	}
	if s.open > 0 {
		waited += math.Max(float64(s.open)*epoch(now)-s.sent, 0)
	}
	return starts, waited
}

func (w *Waiting) Wait(site string, _ Ask, now time.Time) (float64, bool) {
	var starts, waited, otherStarts, otherWaited float64
	sent := false
	for name, s := range w.sites {
		sent = sent || s.open > 0 || !s.at.IsZero()
		a, b := w.seen(s, now)
		if name == site {
			starts, waited = a, b
		} else {
			otherStarts, otherWaited = otherStarts+a, otherWaited+b
		}
	}
	if !sent {
		return 0, false // nothing has been sent anywhere
	}
	prior := priorWaitS
	if otherStarts > 0 {
		prior = otherWaited / otherStarts
	}
	// The middle of a wait whose rate is starts over waiting: as likely
	// longer as shorter, which is what the other experts give too.
	return math.Ln2 * (waited + prior) / (starts + 1), true
}
