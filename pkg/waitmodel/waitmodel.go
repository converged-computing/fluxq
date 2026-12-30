// Package waitmodel is the control plane's own estimate of how long a job
// would wait at a site, learned as it goes from the one thing it can see for
// itself: how long the jobs it sent there took to start.
//
// A site may say how long a job would wait (a scheduler's planned start), or
// say nothing: a provisioner does not know when a cloud will deliver, and
// many schedulers plan no start for a job that is not near the head of the
// queue. Ranking such a site as if it had no wait sends everything to the
// site that says least. This is what is used instead.
//
// # The model
//
// One per site, and online: it is updated by each job as the job starts and
// keeps no history. It is a linear model of the logarithm of the wait,
//
//	ln(1 + wait in seconds) = w0 + w1 ln(nodes) + w2 ln(1 + ahead)
//
// where nodes is the job's size and ahead is how many of our own jobs were at
// the site and not yet started when this one was sent. The logarithm is
// because waits range from seconds to days and err by factors, not by
// amounts. ahead is in it because it is what the control plane itself
// controls: forty jobs sent to one site at once do not each wait what one
// would.
//
// The weights are fitted by recursive least squares, which is ordinary
// regression done one observation at a time. What it knows grows old: the
// uncertainty of the weights doubles every HalfLife without an observation,
// so that last night's queue does not speak for this afternoon's, and a new
// observation then counts for more.
//
// With the estimate comes how far it has been off: the spread of its own
// errors, each measured on a job before the job was learned from, so it is a
// measure of prediction and not of fit. A site with few jobs seen, or seen
// long ago, is an uncertain one.
//
// # What it is not
//
// It sees only jobs that started. A site that starts nothing teaches it
// nothing, which is why whoever uses it also looks at how long jobs sent
// there have been waiting so far (agentlink does). And it knows nothing of
// other users' jobs at the site, except through how long ours waited.
package waitmodel

import (
	"math"
	"time"
)

const (
	nFeatures = 3
	// The intercept starts unknown (a variance of 100 in a logarithm is no
	// knowledge at all), so the first job seen sets it. The two slopes start
	// at none, loosely held: a site is not assumed to make larger jobs or
	// later ones wait longer until it is seen to.
	interceptVar = 100.0
	slopeVar     = 1.0
	// startSpread is the spread of error assumed before two errors have
	// been seen: a factor of e either way.
	startSpread = 1.0
	// unknownSpread is how much sites are taken to differ from one another
	// while only one is known: a factor of e squared (about seven) either
	// way. With two or more known, how much they do differ is used.
	unknownSpread = 2.0
	// maxWaitS bounds a prediction at thirty days.
	maxWaitS = 30 * 24 * 3600
)

// DefaultHalfLife is how long it takes what the model knows to count for
// half. Queues change over hours, not minutes.
const DefaultHalfLife = 2 * time.Hour

// Model is one site's. The zero value is a site nothing is known of.
type Model struct {
	W [nFeatures]float64            `json:"w"`
	P [nFeatures][nFeatures]float64 `json:"p"`
	// Seen is how many jobs it has learned from, and At when the last was.
	Seen int       `json:"seen"`
	At   time.Time `json:"at"`
	// Err2 is the mean squared error of its predictions, in the logarithm,
	// each made before the job it was for was learned from; ErrN is how
	// many are in it (it stops counting at errWindow, after which old
	// errors fade).
	Err2 float64 `json:"err2"`
	ErrN int     `json:"err_n"`
}

const errWindow = 20

// Ask is the job a wait is wanted for.
type Ask struct {
	Nodes int
	// Ahead is how many of our own jobs are at the site and not started.
	Ahead int
}

func features(a Ask) [nFeatures]float64 {
	return [nFeatures]float64{1, math.Log(float64(max(a.Nodes, 1))), math.Log1p(float64(max(a.Ahead, 0)))}
}

func prior() (p [nFeatures][nFeatures]float64) {
	p[0][0] = interceptVar
	for i := 1; i < nFeatures; i++ {
		p[i][i] = slopeVar
	}
	return p
}

// aged is the model with what it knows grown older by the time since its
// last observation.
func (m Model) aged(now time.Time, half time.Duration) Model {
	if m.Seen == 0 {
		m.P = prior()
		return m
	}
	if half <= 0 {
		half = DefaultHalfLife
	}
	if age := now.Sub(m.At); age > 0 {
		grow := math.Exp2(float64(age) / float64(half))
		for i := range m.P {
			for j := range m.P[i] {
				m.P[i][j] *= grow
			}
		}
		// Never less sure than knowing nothing. The weights are kept:
		// they are still the best guess, held as loosely as at the start.
		if m.P[0][0] > interceptVar {
			m.P = prior()
		}
	}
	return m
}

// Estimate is what the model expects for a job.
type Estimate struct {
	// WaitS is the wait it expects, in seconds: the middle of what it
	// thinks likely, so the wait is as likely to be longer as shorter.
	WaitS int
	// Spread is how uncertain that is, as a standard deviation of the
	// logarithm: the wait is within a factor of e^Spread about two times
	// in three.
	Spread float64
	// Seen is how many jobs it rests on.
	Seen int
}

// At is the estimate shifted by z standard deviations: negative for a wait
// the job may well beat, positive for one it will probably not exceed.
func (e Estimate) At(z float64) int {
	return int(math.Min(math.Max(math.Round((float64(e.WaitS)+1)*math.Exp(z*e.Spread)-1), 0), maxWaitS))
}

// Predict is what the model expects for a job sent now. It is not known
// (false) for a site no job has been seen to start at.
func (m Model) Predict(a Ask, now time.Time, half time.Duration) (Estimate, bool) {
	if m.Seen == 0 {
		return Estimate{}, false
	}
	m = m.aged(now, half)
	x := features(a)
	y, v := 0.0, 0.0
	for i := range x {
		y += m.W[i] * x[i]
		for j := range x {
			v += x[i] * m.P[i][j] * x[j]
		}
	}
	s2 := m.spread2()
	return Estimate{
		WaitS:  int(math.Min(math.Max(math.Round(math.Expm1(y)), 0), maxWaitS)),
		Spread: math.Sqrt(s2 * (1 + math.Max(v, 0))),
		Seen:   m.Seen,
	}, true
}

func (m Model) spread2() float64 {
	if m.ErrN < 2 {
		return startSpread * startSpread
	}
	return m.Err2
}

// Observe teaches the model one job: what was asked, and how long it waited
// before it started. It returns the error of what the model would have said
// for the job beforehand, in the logarithm (0 for the first job, which it
// could say nothing about).
func (m *Model) Observe(a Ask, waited time.Duration, now time.Time, half time.Duration) float64 {
	*m = m.aged(now, half)
	x := features(a)
	y := math.Log1p(math.Max(waited.Seconds(), 0))
	pred := 0.0
	for i := range x {
		pred += m.W[i] * x[i]
	}
	miss := y - pred
	if m.Seen > 0 {
		// Counted before it is learned from.
		n := float64(min(m.ErrN, errWindow-1))
		m.Err2 = (m.Err2*n + miss*miss) / (n + 1)
		m.ErrN = min(m.ErrN+1, errWindow)
	}
	// Recursive least squares: k = P x / (1 + x' P x); w += k (y - w' x);
	// P -= k x' P.
	var px [nFeatures]float64
	denom := 1.0
	for i := range x {
		for j := range x {
			px[i] += m.P[i][j] * x[j]
		}
	}
	for i := range x {
		denom += x[i] * px[i]
	}
	for i := range x {
		m.W[i] += px[i] / denom * miss
	}
	for i := range x {
		for j := range x {
			m.P[i][j] -= px[i] * px[j] / denom
		}
	}
	first := m.Seen == 0
	m.Seen, m.At = m.Seen+1, now.UTC()
	if first {
		return 0
	}
	return miss
}

// Pool is what to expect of a site nothing is known of, from the sites that
// are known: the middle (in the logarithm) of what each of them would make
// this job wait, and as uncertain as they differ from one another, never
// less than any one of them is of itself. It is not known when no site is.
func Pool(ests []Estimate) (Estimate, bool) {
	if len(ests) == 0 {
		return Estimate{}, false
	}
	mean, spread := 0.0, 0.0
	for _, e := range ests {
		mean += math.Log1p(float64(e.WaitS))
		spread = math.Max(spread, e.Spread)
	}
	mean /= float64(len(ests))
	between := 0.0
	for _, e := range ests {
		d := math.Log1p(float64(e.WaitS)) - mean
		between += d * d
	}
	if len(ests) > 1 {
		between /= float64(len(ests) - 1)
	} else {
		// One site says nothing of how much sites differ.
		between = unknownSpread * unknownSpread
	}
	return Estimate{
		WaitS:  int(math.Round(math.Expm1(mean))),
		Spread: math.Sqrt(spread*spread + between),
	}, true
}
