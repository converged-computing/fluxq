// Package queue holds submitted work and its lifecycle. The interface is
// deliberately shaped like fluxnetes' river-backed design: a provisional set
// (Submitted, awaiting a match) that the policy reads from, and state
// transitions as jobs move to matched/dispatched/running/terminal. The
// in-memory implementation here runs anywhere; a river/Postgres implementation
// (see river_adapter.go, //go:build river) is a drop-in for durability,
// retries, and crash recovery.
package queue

import (
	"sort"
	"sync"
	"time"

	"github.com/converged-computing/fluxq/pkg/identity"
	"github.com/converged-computing/fluxq/pkg/jobspec"
)

type State string

const (
	Submitted   State = "SUBMITTED"   // in the provisional queue, not yet matched
	Matched     State = "MATCHED"     // Fluxion allocated a cluster
	Dispatching State = "DISPATCHING" // transform + submit in flight
	Running     State = "RUNNING"     // remote manager reports running
	Completed   State = "COMPLETED"
	Failed      State = "FAILED"

	// Pull-model states. A cluster behind a site agent is never told to run
	// something; it is OFFERED the work and answers.
	Offered   State = "OFFERED"   // offer queued for the site agent, not yet answered
	Pending   State = "PENDING"   // accepted, waiting in the site's own queue
	Cancelled State = "CANCELLED" // stopped on request

	// Rejected and Lost describe one ATTEMPT, not the job: a driver reports
	// them from Status and the manager answers by replanning (a new attempt
	// elsewhere) or, at the attempt limit, failing the job. A job is never
	// stored in either state.
	Rejected State = "REJECTED" // the site declined, or the offer expired unanswered
	Lost     State = "LOST"     // the site agent stopped reporting on work it held
)

// PausedNote starts the note of a Rejected attempt that was turned away only
// because the site is paused. The site did not decline the job, so it is not
// counted among the clusters that have: the job waits for the site instead.
const PausedNote = "paused: "

func (s State) Terminal() bool { return s == Completed || s == Failed || s == Cancelled }

// InFlight reports a matched job that has not finished: what the monitor loop
// has to keep watching.
func (s State) InFlight() bool {
	switch s {
	case Matched, Dispatching, Offered, Pending, Running:
		return true
	}
	return false
}

// InFlightStates lists the states InFlight accepts, for SQL backends.
func InFlightStates() []string {
	return []string{string(Matched), string(Dispatching), string(Offered), string(Pending), string(Running)}
}

// Job is the tracked unit. It threads together the agnostic intent, the match
// result, and the native remote handle so one record answers "where is it and
// how do I ask about it" — this is the receipt spine the monitor reconciles.
type Job struct {
	ID          string
	Spec        jobspec.Jobspec
	State       State
	SubmittedAt time.Time

	// Signed is the user's signature over the jobspec, when the job was
	// submitted signed. Spec is parsed from it for scheduling; a site agent is
	// sent Signed itself and trusts nothing else.
	Signed *identity.SignedJobspec `json:",omitempty"`

	// filled after a match
	AllocID   string
	ClusterID string

	// filled after dispatch
	RemoteHandle string // native id at the target (k8s object, flux jobid, ...)
	Note         string // last human-readable status/error
	Artifact     string `json:",omitempty"` // last generated native artifact (for repair + audit)

	// How this job's cluster was chosen: every cluster considered, what each
	// rejected one was missing, the score in terms, and whether the winner was a
	// tie the shuffle broke. Recorded at dispatch rather than at /satisfy, because
	// satisfy is a dry run that ranks again and can reach a different answer — a
	// receipt describing a placement that did not happen is worse than none.
	Decision any `json:",omitempty"`

	// How the job left the hold (pkg/hold) the last time it was placed: what
	// its user was charged, why it was let go, and the jobs it competed with
	// for the same room. A job handed back by its site is charged again when
	// it is next placed, and what it was charged before is given back.
	Charge        float64  `json:",omitempty"`
	Released      string   `json:",omitempty"`
	ContestedWith []string `json:",omitempty"`

	// set when an infeasible job was given a reconciliation suggestion
	Suggestion    string           `json:",omitempty"` // rationale for a proposed reconfiguration
	SuggestedSpec *jobspec.Jobspec `json:",omitempty"` // a jobspec that WOULD fit

	// Reschedules counts wrong-target hand-backs to scheduling (cancel+free+
	// re-select). Bounded so a job can't bounce between clusters forever.
	Reschedules int `json:",omitempty"`
	// Declined lists clusters this job has already been handed back from
	// (rejected, lost, or wrong target). They are not tried again.
	Declined []string `json:",omitempty"`
	// NotBefore holds clusters that handed the job back for the time being
	// (full, queue too deep, no capacity), each with the time it may be
	// offered the job again. Unlike Declined it wears off.
	NotBefore map[string]time.Time `json:",omitempty"`
	// Deferrals counts those hand-backs. They are not the job's fault and do
	// not count toward the Reschedules limit, but they are attempts: the next
	// attempt number is Reschedules + Deferrals + 1.
	Deferrals int `json:",omitempty"`
	// TakenFrom lists clusters the control plane took this job back from
	// because it had not started there. The job is not sent to one of them
	// again while a cluster that has not had it could take it, and it is not
	// taken back from where it is to go to one of them: a job goes round the
	// fleet once, never back and forth. Unlike NotBefore it does not wear
	// off, and unlike Declined the cluster did nothing wrong and is still
	// somewhere the job can go when nothing else is.
	TakenFrom []string `json:",omitempty"`
	// StatementID is the id inside Signed, kept beside it so a repeated
	// submission of the same signature can be recognized.
	StatementID string `json:",omitempty"`
	// Sites, when set, are the only clusters this job may be placed on. It
	// comes from the signed statement, where the user bound the job to them.
	Sites []string `json:"sites,omitempty"`

	// Cause and Exit are why the job ended, as its site told it: "exit" is
	// the program's own doing, "timeout" its time limit, "node" and "alloc"
	// the site's. Empty when no site said (the job never reached one, or the
	// site's scheduler gives no cause).
	Cause string `json:",omitempty"`
	Exit  *int   `json:",omitempty"`

	UpdatedAt time.Time
}

// Queue is the storage seam.
type Queue interface {
	Enqueue(j Job) error
	Get(id string) (Job, bool)
	// Provisional returns Submitted jobs oldest-first (FCFS base order).
	Provisional() []Job
	// Active returns non-terminal, already-matched jobs (for the monitor loop).
	Active() []Job
	// All is the "flux jobs" view.
	All() []Job
	Update(j Job) error
}

// Memory is the zero-dependency implementation.
type Memory struct {
	mu   sync.Mutex
	jobs map[string]Job
}

func NewMemory() *Memory { return &Memory{jobs: map[string]Job{}} }

func (m *Memory) Enqueue(j Job) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	j.UpdatedAt = time.Now()
	m.jobs[j.ID] = j
	return nil
}

func (m *Memory) Get(id string) (Job, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	j, ok := m.jobs[id]
	return j, ok
}

func (m *Memory) Update(j Job) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	j.UpdatedAt = time.Now()
	m.jobs[j.ID] = j
	return nil
}

func (m *Memory) filter(pred func(Job) bool) []Job {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []Job
	for _, j := range m.jobs {
		if pred(j) {
			out = append(out, j)
		}
	}
	// Oldest first; two submitted at the same instant in the order of their
	// ids, so the order never comes from the map.
	sort.Slice(out, func(i, k int) bool {
		if !out[i].SubmittedAt.Equal(out[k].SubmittedAt) {
			return out[i].SubmittedAt.Before(out[k].SubmittedAt)
		}
		return out[i].ID < out[k].ID
	})
	return out
}

func (m *Memory) Provisional() []Job {
	return m.filter(func(j Job) bool { return j.State == Submitted })
}
func (m *Memory) Active() []Job {
	return m.filter(func(j Job) bool { return j.State.InFlight() })
}
func (m *Memory) All() []Job { return m.filter(func(Job) bool { return true }) }
