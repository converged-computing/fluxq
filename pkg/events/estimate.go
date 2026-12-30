package events

import (
	"time"

	"github.com/converged-computing/fluxq/pkg/estimate"
)

// Observation is what an event says of a job's wait at a site, for an
// estimate of waits (package estimate); false for an event that says
// nothing of one. A job sent to a site's shared queue is one that waits
// there ("site.offer" with its size). It stops waiting when it starts
// ("site.started", which says how long it waited), when it leaves without
// having started, or when it is over and nobody saw when it started.
func Observation(e Event) (estimate.Obs, bool) {
	o := estimate.Obs{At: e.At, Site: e.Cluster, Job: e.Job, Attempt: e.Attempt}
	if e.Job == "" || e.Cluster == "" || e.Attempt == 0 {
		return o, false
	}
	switch e.Kind {
	case "site.offer":
		if e.Nodes <= 0 {
			return o, false // not the shared queue: an allocation of ours has no queue to learn
		}
		o.Kind, o.Nodes, o.SaidS = estimate.Sent, e.Nodes, e.SaidWaitS
	case "site.started":
		// The link says once, of each job that started in a shared queue,
		// how long it had waited: by our clock, or the site's scheduler's
		// where the job started and ended between two reports.
		o.Kind, o.WaitedS = estimate.Started, e.WaitedS
	case "job.running":
		// The same start as the queue saw it. Whichever comes second is
		// not heard: the job is no longer waiting.
		o.Kind = estimate.Started
	case "job.requeued", "job.cancelled":
		// Given for a job that had started too: the estimate has already
		// been told it started, and takes no notice.
		o.Kind = estimate.Gone
	case "job.completed", "job.failed":
		// Over without having been seen to run: it ran between two
		// reports, and how long it waited was not seen.
		o.Kind = estimate.Closed
	default:
		return o, false
	}
	return o, true
}

// Feed gives an estimator every event from now on as it is appended, in
// order, and first what the log already holds: after a restart the
// estimator is where it was. Call it before the log is written to.
func (l *Log) Feed(e estimate.Estimator) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.tap = func(ev Event) {
		if o, ok := Observation(ev); ok {
			e.Observe(o)
		}
	}
	return l.relearn(e, 0, 0, time.Time{})
}

// Relearn has an estimator forget everything and learn again from the
// events numbered from..to (to 0 is the newest; from above to is none of
// them). With asOf not zero the events are moved in time so that the last
// of them is at asOf (estimate.Replay): each arm of an experiment can then
// start from the one history, as fresh as it was when it was collected.
// Nothing is appended while it is done. Returns how many events bore on it.
func (l *Log) Relearn(e estimate.Estimator, from, to uint64, asOf time.Time) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.relearn(e, from, to, asOf)
}

func (l *Log) relearn(e estimate.Estimator, from, to uint64, asOf time.Time) (int, error) {
	var obs []estimate.Obs
	after := uint64(0)
	if from > 0 {
		after = from - 1
	}
	for {
		batch, err := l.store.After(after, scanBatch)
		if err != nil {
			return 0, err
		}
		if len(batch) == 0 {
			break
		}
		for _, ev := range batch {
			after = ev.Seq
			if to != 0 && ev.Seq > to {
				break
			}
			if o, ok := Observation(ev); ok {
				obs = append(obs, o)
			}
		}
		if to != 0 && after >= to {
			break
		}
	}
	estimate.Replay(e, obs, asOf)
	return len(obs), nil
}
