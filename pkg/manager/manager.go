// Package manager runs the pipeline: submit -> (select via policy+matcher) ->
// transform -> dispatch -> monitor -> free. It owns two loops. The schedule
// loop asks the policy which provisional jobs to place this tick, then for each
// placement transforms and dispatches. The monitor loop reconciles active jobs
// against their drivers and, on a terminal state, frees the Fluxion allocation
// so the resources return to the fleet.
package manager

import (
	"errors"
	"fmt"
	"log"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/converged-computing/fluxq/pkg/cluster"
	"github.com/converged-computing/fluxq/pkg/estimate"
	"github.com/converged-computing/fluxq/pkg/graph"
	"github.com/converged-computing/fluxq/pkg/hold"
	"github.com/converged-computing/fluxq/pkg/identity"
	"github.com/converged-computing/fluxq/pkg/jobspec"
	"github.com/converged-computing/fluxq/pkg/matcher"
	"github.com/converged-computing/fluxq/pkg/policy"
	"github.com/converged-computing/fluxq/pkg/queue"
	"github.com/converged-computing/fluxq/pkg/reconcile"
	"github.com/converged-computing/fluxq/pkg/score"
	"github.com/converged-computing/fluxq/pkg/transform"
)

type Manager struct {
	Fleet   *graph.Fleet
	Queue   queue.Queue
	Matcher matcher.Matcher
	Policy  policy.Policy
	// Hold (optional) decides which submitted jobs are let go each pass, to
	// which sites and for what charge (pkg/hold). When nil the Policy does,
	// as it always has: every job, in its order.
	Hold hold.Hold
	// Ledger (optional) is what users may spend. A job is charged what the
	// Hold said when it is placed, and given it back when a site hands the
	// job back.
	Ledger  hold.Ledger
	Scorer  score.Scorer
	Trans   transform.Transformer
	Drivers *cluster.Registry
	// RealDrivers (optional) holds backend-specific drivers that reach clusters
	// for real. A cluster is dispatched via RealDrivers only when it carries
	// dispatch Config (backend metadata); otherwise Drivers (emulated) is used.
	// When nil, every cluster uses Drivers — keeping offline/tests unchanged.
	RealDrivers *cluster.Registry
	// AgentDriver (optional) serves every cluster that carries an "agent"
	// config key: one reached through a site agent that pulls work, whatever the
	// site's own scheduler is.
	AgentDriver cluster.Driver
	// Placeable (optional) is asked before work is placed on a cluster. It is
	// how a cluster whose agent has gone quiet stops receiving new work while
	// staying visible to /satisfy.
	Placeable func(clusterID string) (ok bool, why string)
	// Wait (optional) is how long the cluster itself says this job would
	// wait in its queue, in seconds, when it has said.
	Wait func(cluster string, js jobspec.Jobspec) (seconds int, known bool)
	// QueueWaits (optional) is that wait in each queue the cluster lets
	// work into, for whoever is choosing a queue as well as a cluster.
	QueueWaits func(cluster string, js jobspec.Jobspec) []matcher.QueueWait
	// Price (optional) is what the cluster itself says one of its nodes
	// costs for an hour, when it has said.
	Price func(cluster string) (perNodeHour float64, known bool)
	// Trust (optional) is the control plane's own record of the cluster: the
	// chance a job it takes starts there, and the wait this job should
	// expect given how the cluster's word has held up (nil when there is
	// nothing to go on).
	Trust func(cluster string, js jobspec.Jobspec) (trust float64, expectedWaitS *int, known bool)
	// Learn (optional) is what the control plane has itself seen of the
	// cluster (see Seen), and Waits how the wait a job is ranked on is
	// arrived at from that and from what the cluster says.
	Learn func(cluster string, js jobspec.Jobspec, ahead int) (Seen, bool)
	Waits WaitPolicy
	// Move is when a job that has not started is taken back from its site
	// to be placed again (MovePolicy). The zero value never does.
	Move    MovePolicy
	movedAt time.Time
	waiting map[string]*waiting
	// Estimator (optional) is the control plane's estimate of each site's
	// wait, asked when Waits says the wait is its (package estimate). It
	// is told what happens by the event log, not by the manager.
	Estimator estimate.Estimator
	// ruleMu guards Scorer and Waits once the manager runs (SetRule).
	ruleMu sync.RWMutex
	// Cap (optional) is the most jobs a cluster says it takes from us at
	// once (a site's max_active_jobs), when it has said. A cluster that
	// has that many is not sent another until one ends.
	Cap func(cluster string) (jobs int, known bool)
	// CanRun, when set, is asked whether this particular job may be put on a
	// cluster that is otherwise placeable. An allocation that ends before the
	// job would is the case it exists for.
	CanRun func(cluster string, js jobspec.Jobspec) (bool, string)

	Tick   time.Duration
	Logger *log.Logger
	// Now (optional) is the clock; nil is the wall clock. A simulation moves
	// it by hand.
	Now func() time.Time

	// Optional: when a job is impossible on the fleet, ask the Reconciler for a
	// work-preserving reconfiguration. By default the suggestion is attached to
	// the failed job (suggest, don't act); set AutoResubmit to submit it.
	Reconciler   reconcile.Reconciler
	AutoResubmit bool

	// Dispatcher performs the matched-job -> running-handle step. Default is an
	// inline dispatcher (synchronous, used by tests and the offline demo). The
	// river dispatcher (NewRiverEngine) enqueues durable, retried dispatch jobs.
	Dispatcher Dispatcher

	// pipeline seams (nil => the real implementation); overridden in tests to
	// drive each transition edge deterministically.
	attempt  func(queue.Job) attemptResult
	repairFn func(j queue.Job, lastErr string) attemptResult
	statusFn func(graph.ClusterGraph, string) (queue.State, string, error)
	cancelFn func(graph.ClusterGraph, string) error
	validate func(graph.ClusterGraph, cluster.Content) (verdict, string)

	// riverInsert is set by NewRiverEngine* so stage workers can enqueue the
	// next stage. nil on the inline/memory path.
	riverInsert riverInserter

	mu         sync.Mutex
	seq        int
	statements map[string]string // signed statement id -> job id (built on first use)
}

// Submit places an agnostic jobspec into the provisional queue and returns its
// job id (the receipt). This is the entry point for both the HTTP API and the
// eventual "text prompt -> jobspec" front end.
func (m *Manager) Submit(js jobspec.Jobspec) (string, error) {
	return m.submit(js, nil)
}

// ErrDuplicate is a signed statement that was already submitted.
var ErrDuplicate = errors.New("this signed jobspec was already submitted")

// SubmitSigned queues work the user signed. The caller has verified the
// signature; statementID is the id inside it. A statement is accepted once:
// submitting the same signature again would otherwise be a way to run a job
// twice without the user signing twice.
//
// sites is the statement's own list of clusters allowed to run it (empty: any).
// Placement keeps to it; a site would refuse an offer that did not.
func (m *Manager) SubmitSigned(signed *identity.SignedJobspec, statementID string, sites []string, js jobspec.Jobspec) (string, error) {
	m.mu.Lock()
	if m.statements == nil {
		m.statements = map[string]string{}
		for _, j := range m.Queue.All() {
			if j.StatementID != "" {
				m.statements[j.StatementID] = j.ID
			}
		}
	}
	if prior, dup := m.statements[statementID]; dup {
		m.mu.Unlock()
		return prior, ErrDuplicate
	}
	m.statements[statementID] = "" // claimed; filled below
	m.mu.Unlock()
	id, err := m.submit(js, func(j *queue.Job) {
		j.Signed, j.StatementID, j.Sites = signed, statementID, sites
	})
	m.mu.Lock()
	if err != nil {
		delete(m.statements, statementID)
	} else {
		m.statements[statementID] = id
	}
	m.mu.Unlock()
	return id, err
}

func (m *Manager) now() time.Time {
	if m.Now != nil {
		return m.Now()
	}
	return time.Now()
}

func (m *Manager) submit(js jobspec.Jobspec, with func(*queue.Job)) (string, error) {
	m.mu.Lock()
	m.seq++
	// The counter starts at zero in every process, but a durable queue does
	// not: skip ids it already holds rather than overwrite an old job.
	for {
		if _, taken := m.Queue.Get(jobID(m.seq)); !taken {
			break
		}
		m.seq++
	}
	id := jobID(m.seq)
	m.mu.Unlock()
	j := queue.Job{ID: id, Spec: js, State: queue.Submitted, SubmittedAt: m.now()}
	if with != nil {
		with(&j)
	}
	if err := m.Queue.Enqueue(j); err != nil {
		return "", err
	}
	m.logf("submit %s (%s) -> provisional", id, js.Name())
	return id, nil
}

// ManagerSupport reports, per manager type, whether this server can dispatch to
// it for real (a backend driver is registered) and/or emulate it.
type ManagerSupport struct {
	Manager  graph.ManagerType
	Real     bool
	Emulated bool
}

// SupportedManagers lists every known manager with its real/emulated capability
// on this server. Real depends on which drivers were registered at serve time.
func (m *Manager) SupportedManagers() []ManagerSupport {
	out := make([]ManagerSupport, 0, len(graph.KnownManagers()))
	for _, mt := range graph.KnownManagers() {
		out = append(out, ManagerSupport{
			Manager:  mt,
			Real:     m.RealDrivers.Has(mt),
			Emulated: m.Drivers.Has(mt),
		})
	}
	return out
}

// setNote updates a job's note if it changed (used for the waiting reason).
func (m *Manager) setNote(j queue.Job, note string) {
	if j.Note != note {
		j.Note = note
		_ = m.Queue.Update(j)
		m.logf("wait %s: %s", j.ID, note)
	}
}

// RegisterCluster adds a cluster to the fleet AND the matcher. Order matters:
// add to the fleet first so the matcher never references a cluster the fleet
// lacks (dispatch/monitor look clusters up by id in the fleet).
// ErrNotImplemented is returned when a cluster asks to dispatch to a real
// backend for which no real driver exists yet. Register with config
// emulate=true to simulate the backend's dialect instead.
var ErrNotImplemented = errors.New("not implemented")

func (m *Manager) RegisterCluster(cg graph.ClusterGraph) error {
	// Asking for a real backend we don't have a driver for is an explicit error,
	// not a silent fall-back to the emulator. emulate=true opts into simulation.
	if !cg.Emulated() && !m.viaAgent(cg) && m.RealDrivers != nil {
		if _, err := m.RealDrivers.For(cg.Manager); err != nil {
			return fmt.Errorf("%w: no real driver for manager %q yet — register with --config emulate=true to simulate it", ErrNotImplemented, cg.Manager)
		}
	}
	m.Fleet.Add(cg)
	if err := m.Matcher.AddCluster(cg); err != nil {
		m.Fleet.Remove(cg.ID)
		return err
	}
	m.logf("register cluster %s (%s)", cg.ID, cg.Manager)
	return nil
}

// UnregisterCluster removes a cluster from the matcher first (freeing its
// allocations), then the fleet. Returns whether it was present.
func (m *Manager) UnregisterCluster(id string) bool {
	_ = m.Matcher.RemoveCluster(id)
	ok := m.Fleet.Remove(id)
	if ok {
		m.logf("unregister cluster %s", id)
	}
	return ok
}

// Clusters returns the registered clusters (for the API listing).
func (m *Manager) Clusters() []graph.ClusterGraph {
	if m.Fleet == nil {
		return nil
	}
	return m.Fleet.Clusters()
}

// Run drives both loops until ctx-like stop channel closes.
func (m *Manager) Run(stop <-chan struct{}) {
	if m.Tick == 0 {
		m.Tick = 500 * time.Millisecond
	}
	t := time.NewTicker(m.Tick)
	defer t.Stop()
	for {
		select {
		case <-stop:
			return
		case <-t.C:
			m.Step()
		}
	}
}

// Step runs exactly one schedule pass then one monitor pass. Exported so tests
// (and callers wanting manual control) can drive the pipeline deterministically
// without the ticker.
func (m *Manager) Step() {
	m.scheduleOnce()
	// The staged river pipeline runs its own monitor stage; running the inline
	// monitor too would double-free allocations and race the stage. Skip it
	// when the dispatcher owns monitoring. The inline/memory path (no such
	// dispatcher) monitors here as before.
	if !m.dispatcherOwnsMonitoring() {
		m.monitorOnce()
	}
	m.moveOnce()
}

// pipelineOwner is implemented by dispatchers that run their own monitor stage
// (the staged river pipeline), so the manager knows to skip inline monitoring.
type pipelineOwner interface{ ownsMonitoring() bool }

func (m *Manager) dispatcherOwnsMonitoring() bool {
	po, ok := m.Dispatcher.(pipelineOwner)
	return ok && po.ownsMonitoring()
}

// scheduleOnce runs one pass. The queue policy (the hold) says which waiting
// jobs go and in what order. Then for each job: the clusters it could be
// sent to now are picked out from what is already known (where.go), the
// graphs are asked only about those (satisfy-only), the feasible ones are
// ranked (scorer, random tie-break) and the job is allocated on the best
// that has room. A job no open cluster can run waits if a cluster that is
// full, quiet or holding it off could run it, and fails if none could.
func (m *Manager) scheduleOnce() {
	prov := m.Queue.Provisional()
	if m.Fleet == nil || m.Fleet.Len() == 0 {
		// No clusters registered yet: nothing is impossible, the fleet is not
		// ready. Jobs wait until a cluster appears.
		for _, j := range prov {
			m.setNote(j, "waiting: no clusters registered")
		}
		return
	}
	// A job waits no longer than its submitter allowed: past the time signed
	// into it no site will take it, so it is failed here and not offered
	// round. This is what ends the wait for a site that never comes back.
	prov = m.failOverdue(prov)
	scorer := m.scorer()
	// The hold says which of them may go this pass, in what order, to which
	// sites and for what charge. Without an answer nothing goes.
	h := m.theHold()
	resp, err := m.decide(h, prov)
	if err != nil {
		for _, j := range prov {
			m.setNote(j, fmt.Sprintf("held: %s gave no decision: %v", h.Name(), err))
		}
		return
	}
	submitted := map[string]bool{}
	for _, j := range prov {
		submitted[j.ID] = true
	}
	for _, k := range resp.GetKept() {
		if j, ok := m.Queue.Get(k.GetJob()); ok && submitted[j.ID] && j.State == queue.Submitted && k.GetReason() != "" {
			m.setNote(j, k.GetReason())
		}
	}
	block := resp.GetInOrder()
	for _, rel := range resp.GetReleases() {
		j, ok := m.Queue.Get(rel.GetJob())
		if !ok || j.State != queue.Submitted || !submitted[j.ID] {
			continue // not a job it was asked about, or named twice
		}
		submitted[j.ID] = false
		// Where it may go is settled before any graph is asked (where.go):
		// a cluster the job was not signed for or that turned it down is
		// never asked about, and one nothing can be sent to now is asked
		// about only below, when no open cluster can run the job.
		w := m.where(j)
		cands := m.evaluateOn(j.Spec, w.open)
		feasible := feasibleOnly(cands)
		if len(feasible) == 0 {
			// Nowhere it can be sent now. Whether it waits or fails turns on
			// the clusters left out: could any of them run it?
			could := m.couldRun(j.Spec, w.later)
			if len(could) == 0 {
				// A cluster whose agent has not reported its resources yet (it
				// just enrolled, or we just restarted) is unknown, not unable.
				// Nothing is impossible until every cluster has said what it has.
				unknown := m.awaitingResources()
				if len(j.Sites) > 0 {
					// Only the sites it was signed for matter, and one that has
					// not registered yet is waited for like one that has not
					// reported yet.
					waitFor := unknown[:0:0]
					for _, site := range j.Sites {
						if _, registered := m.Fleet.Get(site); !registered || contains(unknown, site) {
							waitFor = append(waitFor, site)
						}
					}
					unknown = waitFor
				}
				if len(unknown) > 0 {
					m.setNote(j, "waiting: no resource report yet from "+strings.Join(unknown, ", "))
					if block {
						break
					}
					continue
				}
				if w.declined {
					// It has been refused everywhere it could run, which is a
					// different answer from "impossible" and from "waiting".
					m.failByID(j.ID, "declined by every cluster that could run it; last: "+lastWhy(j.Note))
					continue
				}
				if len(j.Sites) > 0 {
					m.failByID(j.ID, fmt.Sprintf("impossible: signed for %s only, which cannot satisfy this job (submit without --site to let it run elsewhere)", strings.Join(j.Sites, ", ")))
					continue
				}
				m.failInfeasible(j) // impossible on this (non-empty) fleet
				continue
			}
			// It could run somewhere, later. A cluster that said "not now"
			// is waited for until the time it gave.
			var next time.Time
			nextAt := ""
			for _, c := range could {
				if at, held := w.notNow[c.Cluster]; held && (nextAt == "" || at.Before(next)) {
					next, nextAt = at, c.Cluster
				}
			}
			if nextAt != "" {
				m.setNote(j, fmt.Sprintf("%severy cluster that could run it has said not now; %s is asked again at %s; last: %s",
					notNowNote, nextAt, next.UTC().Format(time.RFC3339), lastWhy(j.Note)))
				// Even under strict first come, first served, this job does
				// not hold up the ones behind it. It has had its turn; what
				// it waits for is a site's say-so, and a site saying "not
				// now" to one job must not be able to stop every other.
				continue
			}
			// Otherwise it waits for a cluster that is quiet, or full, or
			// whose policy does not take it as things stand. A cluster that
			// was not asked has not turned the job down, so the job is not
			// refused everywhere while one of those could still run it.
			note := m.whyNotDispatchable(could, j.Spec)
			if w.declined {
				note += "; last: " + lastWhy(j.Note)
			}
			m.setNote(j, note)
			// A job waiting for room at a site that has as many of our
			// jobs as it takes does not hold up the ones behind it, even
			// first come, first served: they may be for another site, and
			// one site's limit must not stop every other.
			atLimit := false
			for _, c := range could {
				if full, _ := m.full(c.Cluster); full {
					atLimit = true
				}
			}
			if block && !atLimit {
				break
			}
			continue
		}
		// Rank before placing. Without this the order came from Matcher.Evaluate
		// and the first cluster that could allocate always won, so scoring was
		// decorative and the placement distribution across a fleet of equally
		// feasible clusters was badly lopsided: one cluster took none of a hundred
		// jobs and another took a third of them.
		//
		// A scorer that does not need the full set still gets a decision record,
		// it just keeps the cheap path: FirstFeasible exists to commit without
		// ranking, and ranking it anyway would defeat the point.
		scored := feasible
		var decision score.Trace
		if scorer.NeedsFullSet() {
			scored, decision = score.RankWithTrace(scorer, j.Spec, cands)
		} else {
			decision = score.Trace{
				Considered: len(cands), Feasible: len(feasible),
				Scorer:   fmt.Sprintf("%T", scorer),
				Unranked: true,
			}
			for _, c := range cands {
				if !c.Feasible {
					decision.Rejected = append(decision.Rejected, score.Rejection{
						Cluster: c.Cluster, Missing: c.Missing,
						Matched: c.Matched, FreeNodes: c.FreeNodes})
				}
			}
		}

		// Every cluster ranked can be sent the job now: the ones that cannot
		// were left out before the search, and the record says which and why.
		decision.NotAsked = w.notAsked
		// A site the job was taken back from is passed over while one that
		// has not had it can run it (move.go); the record says so.
		ranked := notHadFirst(j, scored)
		if len(ranked) < len(scored) {
			for _, c := range scored {
				if contains(j.TakenFrom, c.Cluster) {
					decision.NotAsked = append(decision.NotAsked[:len(decision.NotAsked):len(decision.NotAsked)], score.NotAsked{Cluster: c.Cluster,
						Why: "the job was taken back from it unstarted, and a site that has not had it can run it"})
				}
			}
		}

		if len(rel.GetSites()) > 0 {
			// The hold let it go to these sites only.
			if ranked = only(ranked, rel.GetSites()); len(ranked) == 0 {
				m.setNote(j, fmt.Sprintf("held: let go to %s, which cannot be sent it now", strings.Join(rel.GetSites(), ", ")))
				if block {
					break
				}
				continue
			}
		}
		if m.Ledger != nil && rel.GetCharge() > 0 {
			if err := m.Ledger.Charge(JobUser(j), j.ID, rel.GetCharge()); err != nil {
				m.setNote(j, "held: "+err.Error())
				if block {
					break
				}
				continue
			}
		}
		placed := false
		for _, c := range ranked {
			alloc, okA, err := m.Matcher.Allocate(j.Spec, c.Cluster)
			if err != nil {
				continue // genuine matcher error on this cluster; try the next
			}
			if okA {
				j.State = queue.Matched
				j.AllocID = alloc.ID
				j.ClusterID = alloc.ClusterID
				j.Note = ""
				j.Charge, j.Released = rel.GetCharge(), rel.GetReason()
				j.ContestedWith = rel.GetContestedWith()
				// The cluster actually taken may not be the top of the ranking:
				// a higher one can be out of capacity at Allocate. Record what
				// was chosen alongside how it was ranked, or the receipt implies
				// a decision that was overtaken by events.
				decision.Selected = alloc.ClusterID
				j.Decision = decision
				_ = m.Queue.Update(j)
				m.logf("match %s -> cluster %s (alloc %s)", j.ID, j.ClusterID, j.AllocID)
				_ = m.dispatcher().Dispatch(j)
				placed = true
				break
			}
			// okA=false: cluster full right now — fall through to next candidate
		}
		if !placed {
			if m.Ledger != nil {
				m.Ledger.Refund(j.ID)
			}
			m.setNote(j, fmt.Sprintf("waiting: %d feasible cluster(s), none with free capacity", len(feasible)))
			if block {
				break // strict FCFS: do not place jobs behind a blocked one
			}
		}
	}
}

// dispatchable filters candidates to clusters that can really dispatch —
// dropping explicitly-emulated (satisfy-only) clusters. Emulated clusters still
// participate in /satisfy and scoring; they just aren't placement targets.
func (m *Manager) dispatchable(cands []matcher.Candidate, js jobspec.Jobspec) []matcher.Candidate {
	out := cands[:0:0]
	for _, c := range cands {
		cg, ok := m.Fleet.Get(c.Cluster)
		if !ok || cg.Emulated() {
			continue
		}
		if m.Placeable != nil {
			if ok, _ := m.Placeable(c.Cluster); !ok {
				continue
			}
		}
		if m.CanRun != nil {
			if ok, _ := m.CanRun(c.Cluster, js); !ok {
				continue
			}
		}
		if full, _ := m.full(c.Cluster); full {
			continue
		}
		out = append(out, c)
	}
	return out
}

// onlySites keeps the clusters a job was signed for. An allocation held at a
// site belongs to that site (its "site" config names it): the same agent runs
// the job either way, so signing for the site covers it.
func (m *Manager) onlySites(cands []matcher.Candidate, sites []string) []matcher.Candidate {
	out := cands[:0:0]
	for _, c := range cands {
		ok := contains(sites, c.Cluster)
		if cg, found := m.Fleet.Get(c.Cluster); !ok && found && cg.Cfg("site") != "" {
			ok = contains(sites, cg.Cfg("site"))
		}
		if ok {
			out = append(out, c)
		}
	}
	return out
}

func feasibleOnly(cands []matcher.Candidate) []matcher.Candidate {
	out := cands[:0:0]
	for _, c := range cands {
		if c.Feasible {
			out = append(out, c)
		}
	}
	return out
}

func (m *Manager) scorer() score.Scorer {
	m.ruleMu.RLock()
	defer m.ruleMu.RUnlock()
	if m.Scorer != nil {
		return m.Scorer
	}
	return score.Default{}
}

func (m *Manager) waits() WaitPolicy {
	m.ruleMu.RLock()
	defer m.ruleMu.RUnlock()
	return m.Waits
}

// Rule is how the control plane chooses between the clusters a job could
// run on, now: the scorer, and what it takes a cluster's wait to be.
func (m *Manager) Rule() (score.Scorer, WaitPolicy) {
	return m.scorer(), m.waits()
}

// SetRule changes the rule while the control plane runs. Jobs already
// placed stay where they are; every choice made after this is by the new
// rule. It is not written down: a restart goes back to what it was
// started with.
func (m *Manager) SetRule(s score.Scorer, w WaitPolicy) {
	m.ruleMu.Lock()
	m.Scorer, m.Waits = s, w
	m.ruleMu.Unlock()
	if m.Logger != nil {
		m.Logger.Printf("rule: now %s; waits: %s", m.scorer().Name(), w)
	}
}

// Satisfy evaluates the fleet for a job and returns the ranked feasible
// candidates WITHOUT allocating anything (the /assess dry-run).
func (m *Manager) Satisfy(js jobspec.Jobspec) []matcher.Candidate {
	ranked, _ := score.RankWithTrace(m.scorer(), js, m.evaluate(js))
	return ranked
}

// evaluate is the matcher's view of the fleet, corrected by what we have
// heard lately. The matcher works from the last resource report; a cluster
// that has stopped reporting is assumed to have nothing to give until it
// reports again, so its free capacity is not counted and it ranks last.
func (m *Manager) evaluate(js jobspec.Jobspec) []matcher.Candidate {
	return m.heardLately(js, m.Matcher.Evaluate(js))
}

// heardLately corrects the matcher's answers by what the clusters have said
// since their last resource report: who is quiet, how long each says the job
// would wait, what it costs there, what we have seen it do.
func (m *Manager) heardLately(js jobspec.Jobspec, cands []matcher.Candidate) []matcher.Candidate {
	if len(cands) == 0 {
		return cands
	}
	placed := m.placed()
	for i := range cands {
		if m.Placeable != nil {
			if ok, why := m.Placeable(cands[i].Cluster); !ok {
				cands[i].Offline, cands[i].FreeNow, cands[i].FreeNodes = why, false, 0
				continue // what it said about its queue is as stale as the rest
			}
		}
		if m.Wait != nil && cands[i].Feasible {
			if s, known := m.Wait(cands[i].Cluster, js); known {
				cands[i].EstWaitS = &s
			}
		}
		if m.QueueWaits != nil && cands[i].Feasible {
			cands[i].Queues = m.QueueWaits(cands[i].Cluster, js)
		}
		if m.Trust != nil && cands[i].Feasible {
			if t, expect, known := m.Trust(cands[i].Cluster, js); known {
				cands[i].Trust, cands[i].ExpectedWaitS = &t, expect
			}
		}
		if m.Price != nil && cands[i].Feasible {
			if p, known := m.Price(cands[i].Cluster); known {
				cands[i].PricePerNodeHour = &p
			}
		}
		if m.Learn != nil && cands[i].Feasible {
			// What is counted as on its way is ours to count: a job is
			// placed here before its site has been told of it.
			on := placed[cands[i].Cluster]
			if v, ok := m.Learn(cands[i].Cluster, js, on.unstarted); ok {
				v.Out, v.OutNodes = max(v.Out, on.unstarted), max(v.OutNodes, on.nodes)
				waits := m.waits()
				var est *estimate.Estimate
				if m.Estimator != nil && waits.estimated() {
					ask := estimate.Ask{Nodes: js.Nodes(), Ahead: v.Out, SaidS: cands[i].EstWaitS}
					if e, ok := m.Estimator.Predict(cands[i].Cluster, ask, m.now()); ok {
						est = &e
					}
				}
				waits.apply(&cands[i], v, js.Nodes(), est)
			}
		}
	}
	return cands
}

// SatisfyWithTrace is Satisfy plus a record of how the decision was reached:
// every cluster considered, what each was missing, the score broken into terms,
// and whether the winner was a tie the shuffle happened to break.
//
// Ranked candidates alone say where a job would go. Answering why needs the
// clusters that lost and the reason each lost, which is the half Rank discards.
// SatisfyDispatchable is Satisfy limited to clusters a job could really be
// sent to now: not emulated, and (for a site agent) enrolled and reporting.
func (m *Manager) SatisfyDispatchable(js jobspec.Jobspec) []matcher.Candidate {
	return m.dispatchable(m.Satisfy(js), js)
}

func (m *Manager) SatisfyWithTrace(js jobspec.Jobspec) ([]matcher.Candidate, score.Trace) {
	return score.RankWithTrace(m.scorer(), js, m.evaluate(js))
}

func (m *Manager) anyFeasible(js jobspec.Jobspec) bool {
	for _, c := range m.Matcher.Evaluate(js) {
		if c.Feasible {
			return true
		}
	}
	return false
}

// RegisterSubsystem attaches a named subsystem tree to an existing cluster in
// both the fleet and the matcher. descriptive=true means satisfy-only.
// DiscoverCluster asks the cluster's own driver to introspect its nodes (if the
// driver supports it), then registers the resulting descriptive subsystems the
// same way manual registration does. Dispatch is by capability, not by manager
// name — a backend gets discovery by implementing cluster.Discoverer.
func (m *Manager) DiscoverCluster(clusterID string) ([]string, error) {
	cg, ok := m.Fleet.Get(clusterID)
	if !ok {
		return nil, fmt.Errorf("cluster %q not registered", clusterID)
	}
	drv, err := m.driverFor(cg)
	if err != nil {
		return nil, err
	}
	dsc, ok := drv.(cluster.Discoverer)
	if !ok {
		return nil, fmt.Errorf("manager %q does not support discovery", cg.Manager)
	}
	facts, err := dsc.Discover(cg)
	if err != nil {
		return nil, err
	}
	// Containment FIRST: it is the consuming graph Fluxion's traverser needs
	// before any descriptive subsystem can attach (and what makes the cluster
	// non-empty / schedulable).
	cont := cluster.ContainmentFromFacts(clusterID, cg.Manager, cg.Handle, facts)
	// Ask the cluster, do not assume. Containment is countable by default, but a
	// cluster registered with reserve=false wants it satisfy-only: the work runs on
	// that cluster's own scheduler, so a reservation here is a private ledger that
	// can drift from reality, and a leaked one is permanent — the cluster stays
	// feasible, keeps ranking first, and never takes another job.
	//
	// Passing false literally here overrode IsDescriptive entirely, so reserve=false
	// was accepted, stored, and silently ignored.
	if err := m.RegisterSubsystem(clusterID, graph.ContainmentSubsystem, cont,
		cg.IsDescriptive(graph.ContainmentSubsystem)); err != nil {
		return nil, fmt.Errorf("register containment: %w", err)
	}
	subs, _, err := cluster.SubsystemsFromFacts(facts)
	if err != nil {
		return nil, err
	}
	names := []string{graph.ContainmentSubsystem}
	for name, g := range subs {
		if err := m.RegisterSubsystem(clusterID, name, g, true); err != nil {
			return names, err
		}
		names = append(names, name)
	}
	sort.Strings(names)
	return names, nil
}

func (m *Manager) RegisterSubsystem(clusterID, name string, g *graph.JGF, descriptive bool) error {
	cg, ok := m.Fleet.Get(clusterID)
	if !ok {
		return fmt.Errorf("cluster %q not registered", clusterID)
	}
	if err := m.Matcher.AddSubsystem(clusterID, name, g, descriptive); err != nil {
		return err
	}
	cg.AttachSubsystem(name, g, descriptive)
	m.Fleet.Add(cg)
	m.logf("register subsystem %s on %s (descriptive=%v)", name, clusterID, descriptive)
	return nil
}

// UnregisterSubsystem detaches a named subsystem from a cluster.
func (m *Manager) UnregisterSubsystem(clusterID, name string) error {
	if err := m.Matcher.RemoveSubsystem(clusterID, name); err != nil {
		return err
	}
	if cg, ok := m.Fleet.Get(clusterID); ok {
		cg.DetachSubsystem(name)
		m.Fleet.Add(cg)
	}
	m.logf("unregister subsystem %s on %s", name, clusterID)
	return nil
}

// Dispatcher drives a matched job toward a running remote handle. It may run
// synchronously (inline) or enqueue durable work (river).
type Dispatcher interface {
	Dispatch(job queue.Job) error
}

// inlineDispatcher is the synchronous default.
type inlineDispatcher struct{ m *Manager }

func (d inlineDispatcher) Dispatch(j queue.Job) error { d.m.dispatchNow(j.ID); return nil }

func (m *Manager) dispatcher() Dispatcher {
	if m.Dispatcher != nil {
		return m.Dispatcher
	}
	return inlineDispatcher{m}
}

// dispatchNow transforms the agnostic intent for the chosen cluster and submits.
// It reloads the job by id so it is safe to call from a river worker after a
// crash/retry. Exported-ish via the river worker in river.go.
func (m *Manager) dispatchNow(id string) {
	j, ok := m.Queue.Get(id)
	if !ok {
		return
	}
	c, ok := m.Fleet.Get(j.ClusterID)
	if !ok {
		m.failJob(j, "assigned cluster not found")
		return
	}
	j.State = queue.Dispatching
	_ = m.Queue.Update(j)

	drv, err := m.driverFor(c)
	if err != nil {
		m.failJob(j, err.Error())
		return
	}
	var res attemptResult
	if js, ok := drv.(cluster.JobSubmitter); ok {
		// The driver takes the job itself: nothing to transform here.
		handle, st, err := js.SubmitJob(c, j)
		if err != nil {
			m.failJob(j, "offer: "+err.Error())
			return
		}
		res = attemptResult{handle: handle, state: st, note: "offered to " + c.ID}
	} else {
		content, err := m.Trans.Transform(j.Spec.WithJobID(j.ID), c)
		if err != nil {
			m.failJob(j, "transform: "+err.Error())
			return
		}
		handle, err := drv.Submit(c, contentToDriver(content))
		if err != nil {
			m.failJob(j, "submit: "+err.Error())
			return
		}
		res = attemptResult{handle: handle, note: "dispatched"}
	}
	j.RemoteHandle = res.handle
	j.State = res.stateOr(queue.Running)
	j.Note = res.note
	_ = m.Queue.Update(j)
	m.logf("dispatch %s -> %s:%s as %s (%s)", j.ID, c.Manager, c.ID, res.handle, j.State)
}

// driverFor selects the dispatch driver for a cluster. Clusters that provide
// backend dispatch Config (a flux URI, a kubeconfig, …) go to the real driver
// for their manager; clusters without it (the offline default) are emulated.
func (m *Manager) driverFor(c graph.ClusterGraph) (cluster.Driver, error) {
	if m.viaAgent(c) {
		return m.AgentDriver, nil
	}
	if c.Emulated() {
		return m.Drivers.For(c.Manager) // explicit simulation of this manager's dialect
	}
	if m.RealDrivers == nil {
		return m.Drivers.For(c.Manager) // offline/tests: no real registry wired
	}
	d, err := m.RealDrivers.For(c.Manager)
	if err != nil {
		return nil, fmt.Errorf("%w: no real driver for manager %q yet — register with --config emulate=true to simulate it", ErrNotImplemented, c.Manager)
	}
	return d, nil
}

// DispatchMode reports how a cluster will dispatch: "emulated" (explicit
// simulation), "real" (a real backend driver exists), or "not-implemented"
// (asked for a real backend with no driver yet).
func (m *Manager) DispatchMode(c graph.ClusterGraph) string {
	if m.viaAgent(c) {
		return "agent"
	}
	if c.Emulated() {
		return "emulated"
	}
	if m.RealDrivers == nil {
		return "emulated"
	}
	if _, err := m.RealDrivers.For(c.Manager); err == nil {
		return "real"
	}
	return "not-implemented"
}

// monitorOnce reconciles every active job against its driver.
func (m *Manager) monitorOnce() {
	for _, j := range m.Queue.Active() {
		if j.RemoteHandle == "" {
			continue // matched but not yet dispatched
		}
		c, ok := m.clusterOf(j)
		if !ok {
			continue
		}
		drv, err := m.driverFor(c)
		if err != nil {
			continue
		}
		st, note, err := drv.Status(c, j.RemoteHandle)
		if err != nil {
			// Log it: a driver that persistently cannot answer pins capacity,
			// and silence makes that invisible.
			m.logf("status %s: %v", j.ID, err)
			continue
		}
		if st == queue.Rejected || st == queue.Lost {
			// This attempt is over; plan another.
			if retry, notNow := m.deferred(c, j.RemoteHandle, st); notNow {
				m.rescheduleLater(j.ID, note, retry)
			} else {
				m.reschedule(j.ID, note)
			}
			continue
		}
		if st != j.State || note != j.Note {
			j.State, j.Note = st, note
			if st.Terminal() {
				if o, ok := drv.(cluster.Outcomer); ok {
					j.Cause, j.Exit = o.Outcome(c, j.RemoteHandle)
				}
			}
			_ = m.Queue.Update(j)
			m.logf("status %s -> %s (%s)", j.ID, st, note)
		}
		if st.Terminal() {
			if err := m.Matcher.Free(j.AllocID); err == nil {
				m.logf("free %s (alloc %s) back to cluster %s", j.ID, j.AllocID, j.ClusterID)
			}
		}
	}
}

func (m *Manager) failJob(j queue.Job, note string) {
	if j.AllocID != "" {
		_ = m.Matcher.Free(j.AllocID)
	}
	j.State = queue.Failed
	j.Note = note
	_ = m.Queue.Update(j)
	m.logf("fail %s: %s", j.ID, note)
}

// failInfeasible fails a job that can never run, first asking an optional
// Reconciler for a work-preserving suggestion. Default is suggest-not-act: the
// job fails but carries the proposed spec; AutoResubmit submits it as a new job.
func (m *Manager) failInfeasible(j queue.Job) {
	note := "impossible: no cluster can ever satisfy this job (subsystems or capacity)"
	if m.Reconciler != nil {
		if prop, ok := m.Reconciler.Propose(j.Spec, reconcile.BuildFleetView(m.Fleet)); ok {
			if m.anyFeasible(prop.Jobspec) {
				sp := prop.Jobspec
				j.SuggestedSpec = &sp
				j.Suggestion = prop.Rationale
				note = "impossible as submitted; suggested: " + prop.Rationale
				if m.AutoResubmit {
					nid, _ := m.Submit(prop.Jobspec)
					note += " (auto-resubmitted as " + nid + ")"
				}
			}
		}
	}
	j.State = queue.Failed
	j.Note = note
	_ = m.Queue.Update(j)
	m.logf("fail %s: %s", j.ID, note)
}

func (m *Manager) logf(format string, args ...any) {
	if m.Logger != nil {
		m.Logger.Printf(format, args...)
	}
}

func contentToDriver(c cluster.Content) cluster.Content { return c }

func jobID(n int) string { return "job-" + pad(n) }

func pad(n int) string {
	s := []byte{'0', '0', '0', '0'}
	i := len(s) - 1
	for n > 0 && i >= 0 {
		s[i] = byte('0' + n%10)
		n /= 10
		i--
	}
	return string(s)
}

// Cancel stops a job at its cluster and releases what it held.
func (m *Manager) Cancel(jobID string) error {
	m.mu.Lock()
	j, ok := m.Queue.Get(jobID)
	m.mu.Unlock()
	if !ok {
		return fmt.Errorf("job %q not found", jobID)
	}
	if j.State.Terminal() {
		return nil // already done; nothing to stop and nothing held
	}

	// Best effort remotely; the allocation must be released either way.
	var cancelErr error
	if j.RemoteHandle != "" && j.ClusterID != "" {
		if c, ok := m.Fleet.Get(j.ClusterID); ok {
			if drv, err := m.driverFor(c); err == nil {
				cancelErr = drv.Cancel(c, j.RemoteHandle)
			}
		}
	}
	note := "cancelled with fluxq cancel"
	if cancelErr != nil {
		note = fmt.Sprintf("cancelled with fluxq cancel (remote: %v)", cancelErr)
	}
	m.finishByID(jobID, queue.Cancelled, note)
	return nil
}

// awaitingResources lists agent clusters that have no containment graph yet.
func (m *Manager) awaitingResources() []string {
	var out []string
	for _, cg := range m.Fleet.Clusters() {
		if m.viaAgent(cg) && cg.Containment() == nil {
			out = append(out, cg.ID)
		}
	}
	return out
}

// whyNotDispatchable explains a job that is feasible somewhere but has nowhere
// to go right now.
func (m *Manager) whyNotDispatchable(feasible []matcher.Candidate, js jobspec.Jobspec) string {
	emulated := 0
	var quiet []string
	for _, c := range feasible {
		cg, ok := m.Fleet.Get(c.Cluster)
		switch {
		case ok && cg.Emulated():
			emulated++
		default:
			why := ""
			if m.Placeable != nil {
				_, why = m.Placeable(c.Cluster)
			}
			if why == "" && m.CanRun != nil {
				_, why = m.CanRun(c.Cluster, js)
			}
			if why == "" {
				_, why = m.full(c.Cluster)
			}
			if why != "" {
				quiet = append(quiet, c.Cluster+" ("+why+")")
			}
		}
	}
	if len(quiet) == 0 {
		return fmt.Sprintf("waiting: feasible only on %d emulated (satisfy-only) cluster(s) — register a real dispatch target", emulated)
	}
	return "waiting: " + strings.Join(quiet, "; ")
}

// clusterOf is the cluster a job was placed on. A cluster reached through an
// agent can leave the fleet while its work is still open (an allocation ends,
// an agent is revoked). The agent link still knows how that work ended, so a
// stand-in that routes to it is returned; otherwise the job would never be
// looked at again.
func (m *Manager) clusterOf(j queue.Job) (graph.ClusterGraph, bool) {
	if c, ok := m.Fleet.Get(j.ClusterID); ok {
		return c, true
	}
	if m.AgentDriver != nil && j.Signed != nil && strings.Contains(j.RemoteHandle, "#") {
		return graph.ClusterGraph{ID: j.ClusterID, Config: map[string]string{"agent": "gone"}}, true
	}
	return graph.ClusterGraph{}, false
}

// viaAgent reports a cluster reached through a site agent.
func (m *Manager) viaAgent(c graph.ClusterGraph) bool {
	return m.AgentDriver != nil && c.Cfg("agent") != ""
}

func contains(xs []string, x string) bool {
	for _, v := range xs {
		if v == x {
			return true
		}
	}
	return false
}

// Cancel stops a job at its cluster and releases what it held.
func (m *Manager) CancelAll() []string {
	m.mu.Lock()
	var ids []string
	for _, j := range m.Queue.All() {
		if !j.State.Terminal() {
			ids = append(ids, j.ID)
		}
	}
	m.mu.Unlock()
	for _, id := range ids {
		_ = m.Cancel(id)
	}
	return ids
}

func (m *Manager) Logs(jobID string) (string, error) {
	j, ok := m.Queue.Get(jobID)
	if !ok {
		return "", fmt.Errorf("job %s not found", jobID)
	}
	c, ok := m.Fleet.Get(j.ClusterID)
	if !ok {
		return "", fmt.Errorf("cluster %s not found", j.ClusterID)
	}
	drv, err := m.driverFor(c)
	if err != nil {
		return "", err
	}
	return drv.Logs(c, j.RemoteHandle)
}
