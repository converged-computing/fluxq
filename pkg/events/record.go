package events

import (
	"strings"
	"sync"

	"github.com/converged-computing/fluxq/pkg/agentlink"
	"github.com/converged-computing/fluxq/pkg/queue"
)

// Recording wraps a queue so that every change to a job is an event. The
// queue is the one place every path writes a job through (scheduling,
// dispatch, the monitor, cancel, hand-back), so nothing that changes a job
// has to remember to say so.
func Recording(q queue.Queue, log *Log) queue.Queue {
	return &recorder{Queue: q, log: log}
}

type recorder struct {
	queue.Queue
	log *Log
	mu  sync.Mutex // one job's read, write and event are not interleaved with another's
}

func (r *recorder) Enqueue(j queue.Job) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := r.Queue.Enqueue(j); err != nil {
		return err
	}
	_, _ = r.log.Append(ofJob(j, kindOf(j.State)))
	return nil
}

func (r *recorder) Update(j queue.Job) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	old, had := r.Queue.Get(j.ID)
	if err := r.Queue.Update(j); err != nil {
		return err
	}
	if had && old.State == j.State && old.ClusterID == j.ClusterID {
		return nil // a note or a handle changed: not something that happened to the job
	}
	e := ofJob(j, kindOf(j.State))
	if had {
		e.From = strings.ToLower(string(old.State))
		if j.State == queue.Submitted && old.State != queue.Submitted {
			// An attempt ended and the job is to be placed again. The
			// attempt counters have already moved on to the next one; the
			// event is about the one that ended, and where.
			e.Kind = "job.requeued"
			e.Cluster = old.ClusterID
			e.Attempt = attemptOf(j) - 1
		}
	}
	_, _ = r.log.Append(e)
	return nil
}

func kindOf(s queue.State) string { return "job." + strings.ToLower(string(s)) }

func attemptOf(j queue.Job) int { return j.Reschedules + j.Deferrals + 1 }

func ofJob(j queue.Job, kind string) Event {
	e := Event{Kind: kind, Job: j.ID, Workflow: j.Spec.Workflow(), State: strings.ToLower(string(j.State)),
		Cluster: j.ClusterID, Detail: j.Note}
	if j.ClusterID != "" {
		e.Attempt = attemptOf(j)
	}
	if j.State.Terminal() {
		e.Cause, e.Exit = j.Cause, j.Exit
	}
	return e
}

// FromLink returns what a Link calls with each line of its audit trail, so
// that what sites were sent and what they said is in the same log, in order
// with what it did to the jobs. jobs gives a line its job's workflow label.
func FromLink(log *Log, jobs queue.Queue) func(agentlink.Record) {
	return func(r agentlink.Record) {
		e := Event{Kind: "site." + r.Kind, Job: r.Work, Agent: r.Agent, Cluster: r.Cluster, Attempt: r.Attempt,
			Cause: r.Cause, Detail: r.Detail, Nodes: r.Nodes, SaidWaitS: r.SaidWaitS, WaitedS: r.WaitedS}
		if r.Exit != nil {
			code := r.Exit.Code
			e.Exit = &code
		}
		if r.Work != "" && jobs != nil {
			if j, ok := jobs.Get(r.Work); ok {
				e.Workflow = j.Spec.Workflow()
			}
		}
		_, _ = log.Append(e)
	}
}
