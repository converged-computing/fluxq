package manager

// The staged pipeline. Scheduling (whole-queue view, in scheduleOnce) ends at
// Allocate and hands the job to the dispatch stage. From there each stage is an
// independent consumer with its own concurrency and retry (river queues in
// river.go); these handlers are the transport-agnostic core they call, so the
// logic is testable under -race with no database.
//
// The discipline that keeps it correct: SLOW work (transform, submit, agent,
// status, cancel) runs with NO lock held; only queue/matcher state mutation
// takes m.mu. Never hold m.mu across a driver or agent call.
//
// Free happens exactly once per job via freeLocked (it clears AllocID). The
// allocation is owned by whatever stage holds the job; every terminal exit and
// the one wrong-target hand-back frees it. Repair keeps the allocation (same
// cluster); only wrong-target cancels + frees + returns the job to scheduling,
// bounded by Job.Reschedules.

import (
	"fmt"
	"strings"
	"time"

	"github.com/converged-computing/fluxq/pkg/cluster"
	"github.com/converged-computing/fluxq/pkg/graph"
	"github.com/converged-computing/fluxq/pkg/jobspec"
	"github.com/converged-computing/fluxq/pkg/queue"
)

type dispatchOutcome int

const (
	outcomeSuccess     dispatchOutcome = iota // running -> monitor
	outcomeRepairable                         // fixable artifact -> repair (keep allocation)
	outcomeWrongTarget                        // cluster can't host this -> cancel+free+reschedule
	outcomeTransient                          // blip (token, 5xx) -> retry same stage (river backoff)
	outcomeHardFail                           // terminal -> free + Failed (user resubmits)
)

type attemptResult struct {
	outcome  dispatchOutcome
	handle   string
	note     string
	artifact string // the native artifact that was generated/attempted (carried for repair + audit)
	// state is what a successful submit leaves the job in. Empty means
	// Running; a driver that only OFFERS the work says so here.
	state queue.State
}

func (r attemptResult) stateOr(def queue.State) queue.State {
	if r.state != "" {
		return r.state
	}
	return def
}

// reschedulingNote prefixes the note of a job handed back to scheduling.
const reschedulingNote = "rescheduling: "

// notNowNote starts the note of a job that is waiting for a cluster that
// handed it back for the time being.
const notNowNote = "waiting: "

// lastWhy is the reason inside a job's note for its last hand-back, whether
// the note is still the hand-back itself or the waiting note written over it.
func lastWhy(note string) string {
	if i := strings.LastIndex(note, "; last: "); i >= 0 && strings.HasPrefix(note, notNowNote) {
		return note[i+len("; last: "):]
	}
	return strings.TrimPrefix(note, reschedulingNote)
}

const (
	// maxDeferrals bounds how many times a job can be handed back with "not
	// now". It is far above what a working fleet does to one job, and stops
	// a pair of sites passing one between them for ever.
	maxDeferrals    = 64
	maxReschedules  = 3
	monitorInterval = 2 * time.Second
)

// repairer is the optional capability a Transformer can implement to fix an
// artifact a validator rejected (AgentTransformer does). Structural, so the
// transform package need not import this one.
type repairer interface {
	Repair(js jobspec.Jobspec, target graph.ClusterGraph, failed, validationErr string) (cluster.Content, error)
}

// --- seams (real implementations; overridable in tests) ---

func (m *Manager) runAttempt(j queue.Job) attemptResult {
	if m.attempt != nil {
		return m.attempt(j)
	}
	c, ok := m.Fleet.Get(j.ClusterID)
	if !ok {
		return attemptResult{outcome: outcomeHardFail, note: "assigned cluster not found"}
	}
	// A driver that takes the job itself has no artifact to transform or
	// validate here: the site renders its own from what the user signed.
	if drv, err := m.driverFor(c); err == nil {
		if js, ok := drv.(cluster.JobSubmitter); ok {
			handle, st, err := js.SubmitJob(c, j)
			if err != nil {
				return attemptResult{outcome: outcomeHardFail, note: "offer: " + err.Error()}
			}
			return attemptResult{outcome: outcomeSuccess, handle: handle, state: st, note: "offered to " + c.ID}
		}
	}
	content, err := m.Trans.Transform(j.Spec.WithJobID(j.ID), c)
	if err != nil {
		return attemptResult{outcome: outcomeHardFail, note: "transform: " + err.Error()}
	}
	return m.validateThenSubmit(c, content)
}

func (m *Manager) runRepair(j queue.Job, lastErr string) attemptResult {
	if m.repairFn != nil {
		return m.repairFn(j, lastErr)
	}
	r, ok := m.Trans.(repairer)
	if !ok {
		return attemptResult{outcome: outcomeHardFail, note: "no repair agent configured"}
	}
	c, ok := m.Fleet.Get(j.ClusterID)
	if !ok {
		return attemptResult{outcome: outcomeHardFail, note: "assigned cluster not found"}
	}
	content, err := r.Repair(j.Spec, c, j.Artifact, lastErr)
	if err != nil {
		return attemptResult{outcome: outcomeHardFail, note: "repair: " + err.Error()}
	}
	return m.validateThenSubmit(c, content)
}

// validateThenSubmit is the credential gate shared by dispatch and repair: the
// artifact must pass the validator before it reaches the credentialed Submit.
// LLM proposes, validator disposes.
func (m *Manager) validateThenSubmit(c graph.ClusterGraph, content cluster.Content) attemptResult {
	switch v, detail := m.validateContent(c, content); v {
	case verdictWrongTarget:
		return attemptResult{outcome: outcomeWrongTarget, note: detail, artifact: content.Payload}
	case verdictRepairable:
		return attemptResult{outcome: outcomeRepairable, note: detail, artifact: content.Payload}
	}
	drv, err := m.driverFor(c)
	if err != nil {
		return attemptResult{outcome: outcomeHardFail, note: err.Error(), artifact: content.Payload}
	}
	handle, err := drv.Submit(c, contentToDriver(content))
	if err != nil {
		return attemptResult{outcome: outcomeHardFail, note: "submit: " + err.Error(), artifact: content.Payload}
	}
	return attemptResult{outcome: outcomeSuccess, handle: handle, note: "dispatched", artifact: content.Payload}
}

func (m *Manager) status(c graph.ClusterGraph, handle string) (queue.State, string, error) {
	if m.statusFn != nil {
		return m.statusFn(c, handle)
	}
	drv, err := m.driverFor(c)
	if err != nil {
		return "", "", err
	}
	return drv.Status(c, handle)
}

// outcome asks the cluster why an ended attempt ended, when it can say.
func (m *Manager) outcome(c graph.ClusterGraph, handle string) (string, *int) {
	if m.statusFn != nil {
		return "", nil // a test seam standing in for the driver leaves none to ask
	}
	drv, err := m.driverFor(c)
	if err != nil {
		return "", nil
	}
	if o, ok := drv.(cluster.Outcomer); ok {
		return o.Outcome(c, handle)
	}
	return "", nil
}

func (m *Manager) cancelRemote(c graph.ClusterGraph, handle string) error {
	if m.cancelFn != nil {
		return m.cancelFn(c, handle)
	}
	drv, err := m.driverFor(c)
	if err != nil {
		return err
	}
	return drv.Cancel(c, handle)
}

// freeLocked releases the allocation exactly once. Caller holds m.mu.
func (m *Manager) freeLocked(j *queue.Job) {
	if j.AllocID == "" {
		return
	}
	_ = m.Matcher.Free(j.AllocID)
	j.AllocID = ""
}

// failByID frees + marks Failed under the lock. The user sees a terminal,
// unsatisfied job with the reason; resubmitting is on them.
func (m *Manager) failByID(id, note string) { m.finishByID(id, queue.Failed, note) }

// finishByID frees + moves a job to a terminal state under the lock.
func (m *Manager) finishByID(id string, st queue.State, note string) {
	m.mu.Lock()
	if j, ok := m.Queue.Get(id); ok {
		m.freeLocked(&j)
		j.State = st
		j.Note = note
		_ = m.Queue.Update(j)
	}
	m.mu.Unlock()
	m.logf("%s %s: %s", strings.ToLower(string(st)), id, note)
}

// --- stage handlers (return the next queue name; "" = none) ---

// handleDispatch: transform + submit (unlocked), then route.
func (m *Manager) handleDispatch(id string) (next string, retry bool) {
	m.mu.Lock()
	j, ok := m.Queue.Get(id)
	if !ok || j.State.Terminal() {
		m.mu.Unlock()
		return "", false
	}
	j.State = queue.Dispatching
	_ = m.Queue.Update(j)
	work := j
	m.mu.Unlock()

	res := m.runAttempt(work) // UNLOCKED — the future agent loop lives here

	switch res.outcome {
	case outcomeSuccess:
		m.mu.Lock()
		if j, ok := m.Queue.Get(id); ok {
			j.State = res.stateOr(queue.Running)
			j.RemoteHandle = res.handle
			j.Note = res.note
			j.Artifact = res.artifact
			_ = m.Queue.Update(j)
		}
		m.mu.Unlock()
		m.logf("dispatch %s -> %s as %s", id, strings.ToLower(string(res.stateOr(queue.Running))), res.handle)
		return "monitor", false

	case outcomeRepairable:
		m.mu.Lock()
		if j, ok := m.Queue.Get(id); ok {
			j.Note = res.note         // the validation error to fix
			j.Artifact = res.artifact // the rejected artifact repair will edit
			_ = m.Queue.Update(j)     // keep the allocation
		}
		m.mu.Unlock()
		return "repair", false

	case outcomeTransient:
		return "", true // keep allocation; caller signals river to retry with backoff

	case outcomeWrongTarget:
		m.reschedule(id, res.note)
		return "", false

	default: // outcomeHardFail
		m.failByID(id, res.note)
		return "", false
	}
}

// handleRepair: run the repair step (unlocked), then route. attempt/max come
// from the transport (river job attempt counters).
func (m *Manager) handleRepair(id, lastErr string, attempt, maxAttempt int) (next string, retry bool) {
	m.mu.Lock()
	j, ok := m.Queue.Get(id)
	if !ok || j.State.Terminal() {
		m.mu.Unlock()
		return "", false
	}
	work := j
	m.mu.Unlock()

	res := m.runRepair(work, lastErr) // UNLOCKED

	switch res.outcome {
	case outcomeSuccess: // repaired artifact validated AND submitted -> monitor
		m.mu.Lock()
		if j, ok := m.Queue.Get(id); ok {
			j.State = queue.Running
			j.RemoteHandle = res.handle
			j.Note = res.note
			j.Artifact = res.artifact
			_ = m.Queue.Update(j)
		}
		m.mu.Unlock()
		m.logf("repair %s -> running as %s", id, res.handle)
		return "monitor", false
	case outcomeWrongTarget:
		m.reschedule(id, res.note)
		return "", false
	case outcomeRepairable:
		if attempt < maxAttempt {
			m.mu.Lock()
			if j, ok := m.Queue.Get(id); ok {
				j.Note = res.note
				j.Artifact = res.artifact // carry the still-broken artifact into the next repair
				_ = m.Queue.Update(j)
			}
			m.mu.Unlock()
			return "", true // more attempts left: river backoff, retry repair
		}
		m.failByID(id, "repair exhausted: "+res.note)
		return "", false
	default: // outcomeHardFail
		m.failByID(id, "repair: "+res.note)
		return "", false
	}
}

// handleMonitor: poll status (unlocked); free on terminal. Returns whether the
// job is done and how long to wait before the next poll.
func (m *Manager) handleMonitor(id string) (done bool, snooze time.Duration) {
	m.mu.Lock()
	j, ok := m.Queue.Get(id)
	if !ok || j.State.Terminal() {
		m.mu.Unlock()
		return true, 0
	}
	if j.RemoteHandle == "" {
		m.mu.Unlock()
		return false, monitorInterval
	}
	c, _ := m.clusterOf(j)
	handle := j.RemoteHandle
	m.mu.Unlock()

	st, note, err := m.status(c, handle) // UNLOCKED
	if err != nil {
		return false, monitorInterval // transient; keep polling
	}
	if st == queue.Rejected || st == queue.Lost {
		// The attempt is over without the job being over. Back to scheduling;
		// the next dispatch starts its own monitor.
		if retry, notNow := m.deferred(c, handle, st); notNow {
			m.rescheduleLater(id, note, retry)
		} else {
			m.reschedule(id, note)
		}
		return true, 0
	}

	var cause string
	var exit *int
	if st.Terminal() {
		cause, exit = m.outcome(c, handle) // UNLOCKED
	}

	m.mu.Lock()
	if j, ok := m.Queue.Get(id); ok {
		if st != j.State || note != j.Note {
			j.State, j.Note = st, note
		}
		if st.Terminal() {
			j.Cause, j.Exit = cause, exit
			m.freeLocked(&j)
			m.logf("free %s (terminal %s)", id, st)
		}
		_ = m.Queue.Update(j)
	}
	m.mu.Unlock()
	return st.Terminal(), monitorInterval
}

// reschedule is the ONLY path back to the schedule queue: cancel any remote job
// (unlocked), free the allocation, and return the job to provisional for a
// fresh selection — possibly a better cluster given the fleet moved on. Bounded
// by Job.Reschedules so it cannot bounce forever.
func (m *Manager) reschedule(id, why string) { m.handBack(id, why, 0, false) }

// rescheduleLater is reschedule for an attempt that ended with the cluster
// saying "not now": it is not struck off, only left alone for retry, and the
// hand-back does not count against the job.
func (m *Manager) rescheduleLater(id, why string, retry time.Duration) {
	m.handBack(id, why, retry, true)
}

// deferred asks the cluster's driver whether a rejected attempt was only
// "not now" (cluster.Deferrer).
func (m *Manager) deferred(c graph.ClusterGraph, handle string, st queue.State) (time.Duration, bool) {
	// A test seam standing in for the driver leaves no driver to ask.
	if st != queue.Rejected || m.statusFn != nil {
		return 0, false
	}
	drv, err := m.driverFor(c)
	if err != nil {
		return 0, false
	}
	if d, ok := drv.(cluster.Deferrer); ok {
		return d.Deferred(c, handle)
	}
	return 0, false
}

func (m *Manager) handBack(id, why string, retry time.Duration, notNow bool) {
	m.mu.Lock()
	j, ok := m.Queue.Get(id)
	if !ok {
		m.mu.Unlock()
		return
	}
	c, _ := m.clusterOf(j)
	handle := j.RemoteHandle
	m.mu.Unlock()

	taken := false
	if handle != "" {
		taken = notNow && m.takenBack(c, handle) // UNLOCKED, as the cancel is
		_ = m.cancelRemote(c, handle)            // UNLOCKED — never cancel under the lock
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	j, ok = m.Queue.Get(id)
	if !ok {
		return
	}
	m.freeLocked(&j)
	j.RemoteHandle = ""
	// Back in the hold: what it was charged to go is given back.
	if m.Ledger != nil {
		m.Ledger.Refund(j.ID)
	}
	j.Charge, j.Released, j.ContestedWith = 0, "", nil
	if notNow {
		if j.Deferrals+1 > maxDeferrals {
			j.State = queue.Failed
			j.Note = fmt.Sprintf("handed back %d times by clusters that could not start it; last: %s", j.Deferrals, why)
			_ = m.Queue.Update(j)
			m.logf("fail %s: deferral limit reached", id)
			return
		}
		j.Deferrals++
		if j.ClusterID != "" {
			if j.NotBefore == nil {
				j.NotBefore = map[string]time.Time{}
			}
			j.NotBefore[j.ClusterID] = m.now().Add(retry).UTC()
			// A site the job was taken back from is remembered for as long
			// as the job lives (queue.Job.TakenFrom): how long it is left
			// alone wears off, and wore off just as the next site's time
			// was up, so two sites handed a job back and forth for good.
			if taken && !contains(j.TakenFrom, j.ClusterID) {
				j.TakenFrom = append(j.TakenFrom, j.ClusterID)
			}
		}
		j.ClusterID = ""
		j.State = queue.Submitted
		j.Note = reschedulingNote + why
		_ = m.Queue.Update(j)
		m.logf("reschedule %s (not now, ask again in %s): %s", id, retry, why)
		return
	}
	if j.Reschedules+1 > maxReschedules {
		j.State = queue.Failed
		j.Note = "reschedule limit reached: " + why
		_ = m.Queue.Update(j)
		m.logf("fail %s: reschedule limit reached", id)
		return
	}
	j.Reschedules++
	// A site that is paused has not turned the job down; it may have it back.
	if j.ClusterID != "" && !strings.HasPrefix(why, queue.PausedNote) && !contains(j.Declined, j.ClusterID) {
		j.Declined = append(j.Declined, j.ClusterID)
	}
	j.ClusterID = ""
	j.State = queue.Submitted
	j.Note = reschedulingNote + why
	_ = m.Queue.Update(j)
	m.logf("reschedule %s (attempt %d): %s", id, j.Reschedules, why)
}
