package manager

import (
	"strings"
	"testing"

	"github.com/converged-computing/fluxq/pkg/graph"
	"github.com/converged-computing/fluxq/pkg/jobspec"
	"github.com/converged-computing/fluxq/pkg/matcher"
	"github.com/converged-computing/fluxq/pkg/queue"
)

// everywhere is a matcher for which every cluster named could run every job.
type everywhere struct {
	*fakeMatcher
	clusters []string
}

func (e everywhere) Evaluate(jobspec.Jobspec) []matcher.Candidate {
	var out []matcher.Candidate
	for _, c := range e.clusters {
		out = append(out, matcher.Candidate{Cluster: c, Feasible: true, FreeNow: true, FreeNodes: 8})
	}
	return out
}

// A site that has as many of our jobs as it takes was never asked, so it has
// not turned a job down. A job declined by the one site with room waits for
// the full one (2026-12-24: two jobs of a burst failed as "declined by every
// cluster" while four sites were only full), and goes there when a job ends.
// It is refused everywhere only when the full site has declined it too.
func TestAJobDeclinedWhereThereIsRoomWaitsForASiteThatIsFull(t *testing.T) {
	m, fm := newTestManager()
	m.Fleet = graph.NewFleet(graph.ClusterGraph{ID: "hpc", Manager: graph.K8sJob}, graph.ClusterGraph{ID: "cloud", Manager: graph.K8sJob})
	m.Matcher = everywhere{fm, []string{"hpc", "cloud"}}
	m.Cap = func(c string) (int, bool) { return map[string]int{"hpc": 1, "cloud": 4}[c], true }
	m.Dispatcher = noDispatch{}
	_ = m.Queue.Enqueue(queue.Job{ID: "running", State: queue.Running, ClusterID: "hpc", AllocID: "a0"})
	_ = m.Queue.Enqueue(queue.Job{ID: "j1", State: queue.Submitted, Declined: []string{"cloud"},
		Note: reschedulingNote + "cloud declined (internal): no instance type"})

	m.scheduleOnce()
	j := stateOf(m, "j1")
	if j.State != queue.Submitted {
		t.Fatalf("declined by cloud, hpc only full: want it waiting, got %s (%s)", j.State, j.Note)
	}
	if !strings.HasPrefix(j.Note, notNowNote) || !strings.Contains(j.Note, "hpc (full") {
		t.Errorf("the note should say it waits for hpc, which is full: %q", j.Note)
	}
	if got := lastWhy(j.Note); got != "cloud declined (internal): no instance type" {
		t.Errorf("the last refusal is kept in the note: %q", got)
	}
	m.scheduleOnce() // and it goes on waiting, pass after pass
	if j := stateOf(m, "j1"); j.State != queue.Submitted {
		t.Fatalf("second pass: %s (%s)", j.State, j.Note)
	}

	// The job at hpc ends: there is room, and the job goes there.
	done := stateOf(m, "running")
	done.State = queue.Completed
	_ = m.Queue.Update(done)
	m.scheduleOnce()
	if j := stateOf(m, "j1"); j.State != queue.Matched || j.ClusterID != "hpc" {
		t.Fatalf("with room at hpc: want matched to hpc, got %s at %q (%s)", j.State, j.ClusterID, j.Note)
	}
}

func TestAJobDeclinedByEverySiteStillFailsWhenOneIsFull(t *testing.T) {
	m, fm := newTestManager()
	m.Fleet = graph.NewFleet(graph.ClusterGraph{ID: "hpc", Manager: graph.K8sJob}, graph.ClusterGraph{ID: "cloud", Manager: graph.K8sJob})
	m.Matcher = everywhere{fm, []string{"hpc", "cloud"}}
	m.Cap = func(c string) (int, bool) { return map[string]int{"hpc": 1, "cloud": 4}[c], true }
	m.Dispatcher = noDispatch{}
	_ = m.Queue.Enqueue(queue.Job{ID: "running", State: queue.Running, ClusterID: "hpc", AllocID: "a0"})
	_ = m.Queue.Enqueue(queue.Job{ID: "j1", State: queue.Submitted, Declined: []string{"cloud", "hpc"},
		Note: reschedulingNote + "hpc declined (policy): too many nodes"})

	m.scheduleOnce()
	if j := stateOf(m, "j1"); j.State != queue.Failed || !strings.Contains(j.Note, "declined by every cluster") {
		t.Fatalf("both declined it: want failed, got %s (%s)", j.State, j.Note)
	}
}

// noDispatch leaves a matched job as it is, for a test of where jobs go.
type noDispatch struct{}

func (noDispatch) Dispatch(queue.Job) error { return nil }
