package manager

import (
	"fmt"
	"time"

	"github.com/converged-computing/fluxq/pkg/graph"
	"github.com/converged-computing/fluxq/pkg/matcher"
	"github.com/converged-computing/fluxq/pkg/queue"
)

// Placing a job is not the end of deciding where it runs. A site is chosen
// on what was expected of it, and what was expected can be wrong: a queue
// that was moving stops. Until the job starts the control plane can still
// do better by it, and a job left for ever in a queue that does not move is
// a job lost. So jobs that have not started are looked at again, with the
// same rule and what is known now.

// MovePolicy says when a job that a site has taken and not started is asked
// back, to be placed again. The zero value never asks: where a job is
// placed is where it stays, as it was before.
type MovePolicy struct {
	// After is how long a job is left before the rule is asked again. From
	// then on it is taken back when the rule would now send it to another
	// site that could take it, and expects it to start there in less than
	// half the time it expects where it is (and a minute sooner at least:
	// a place in a queue is not given up for a little). 0 never.
	After time.Duration
	// Patience is how long a job may wait at one site at all. Past it the
	// job is taken back whatever is expected, if another site could take
	// it. This is what holds for a rule that does not look at waits. 0 is
	// no limit.
	Patience time.Duration
}

// ParseMove reads a move policy as it is written on a command line: two
// durations such as 3m and 15m, either of them empty or 0 for never.
func ParseMove(after, patience string) (MovePolicy, error) {
	var p MovePolicy
	for _, f := range []struct {
		name, text string
		to         *time.Duration
	}{{"move after", after, &p.After}, {"patience", patience, &p.Patience}} {
		if f.text == "" {
			continue
		}
		d, err := time.ParseDuration(f.text)
		if err != nil || d < 0 {
			return p, fmt.Errorf("%s %q (want a duration such as 3m, or 0 for never)", f.name, f.text)
		}
		*f.to = d
	}
	if p.After > 0 && p.Patience > 0 && p.Patience < p.After {
		return p, fmt.Errorf("patience %s is shorter than move after %s: a job would be taken back before the rule was asked", p.Patience, p.After)
	}
	return p, nil
}

func (p MovePolicy) on() bool { return p.After > 0 || p.Patience > 0 }

func (p MovePolicy) String() string {
	if !p.on() {
		return "a job stays where it is placed"
	}
	s := ""
	if p.After > 0 {
		s = fmt.Sprintf("a job not started after %s is moved when the rule would now send it elsewhere and expects it to start in under half the time", p.After)
	}
	if p.Patience > 0 {
		if s != "" {
			s += "; "
		}
		s += fmt.Sprintf("a job not started after %s is taken back if another site could take it", p.Patience)
	}
	return s
}

const (
	// moveEvery is how often the jobs that have not started are looked at.
	moveEvery = 10 * time.Second
	// askAgain is how long a site is given to answer before it is asked
	// for the same job again (an agent from before the question existed
	// never answers).
	askAgain = 2 * time.Minute
	// moveMargin and moveFactor are how much sooner another site must be
	// expected to start a job for the job to be moved there.
	moveMargin = time.Minute
	moveFactor = 2
	// maxMoves is how many times one job is moved because another site
	// looked better. Patience is not counted: that is the site's failing.
	maxMoves = 3
)

// withdrawer is a driver that can ask its site for a job back unstarted.
type withdrawer interface {
	Withdraw(c graph.ClusterGraph, handle, why string, retry time.Duration) (bool, error)
}

// takenBacker is a driver that can say an attempt came back because the
// site was asked for it, and not of the site's own accord.
type takenBacker interface {
	TakenBack(c graph.ClusterGraph, handle string) bool
}

// takenBack reports whether an attempt that was handed back was one we asked
// the site for.
func (m *Manager) takenBack(c graph.ClusterGraph, handle string) bool {
	// A test seam standing in for the driver leaves no driver to ask.
	if m.statusFn != nil || m.cancelFn != nil {
		return false
	}
	drv, err := m.driverFor(c)
	if err != nil {
		return false
	}
	tb, ok := drv.(takenBacker)
	return ok && tb.TakenBack(c, handle)
}

// notHadFirst keeps a job from going back to a site it was taken from: when
// any of the candidates is a site that has not had the job, the ones that
// have are dropped. When every candidate has had it they all stay, so the job
// still has somewhere to go.
func notHadFirst(j queue.Job, cands []matcher.Candidate) []matcher.Candidate {
	if len(j.TakenFrom) == 0 {
		return cands
	}
	out := cands[:0:0]
	for _, c := range cands {
		if !contains(j.TakenFrom, c.Cluster) {
			out = append(out, c)
		}
	}
	if len(out) == 0 {
		return cands
	}
	return out
}

// waiting is one attempt that a site has taken and not started.
type waiting struct {
	since time.Time // when it was first seen waiting there
	asked time.Time // when the site was last asked for it back
}

// SetMove changes when jobs that have not started are moved, while the
// manager runs.
func (m *Manager) SetMove(p MovePolicy) {
	m.ruleMu.Lock()
	defer m.ruleMu.Unlock()
	m.Move = p
}

// MoveRule is the move policy in force.
func (m *Manager) MoveRule() MovePolicy {
	m.ruleMu.RLock()
	defer m.ruleMu.RUnlock()
	return m.Move
}

// moveOnce looks at every job a site has taken and not started, and asks
// the site for the ones the policy says should be placed again. The site's
// answer ends the attempt as a hand-back does (handleMonitor), and the job
// is placed by the usual pass, kept from that site for a while.
func (m *Manager) moveOnce() {
	p := m.MoveRule()
	if !p.on() {
		return
	}
	now := m.now()
	if m.waiting == nil {
		m.waiting = map[string]*waiting{}
	}
	// Who is waiting, and since when, is noted on every pass: how long a
	// job has waited is counted from when it was first seen to, not from
	// when it was next thought about.
	var pending []queue.Job
	seen := map[string]bool{}
	for _, j := range m.Queue.Active() {
		if j.State != queue.Pending || j.ClusterID == "" || j.RemoteHandle == "" {
			continue
		}
		key := j.ID + " " + j.RemoteHandle
		seen[key] = true
		if m.waiting[key] == nil {
			m.waiting[key] = &waiting{since: now}
		}
		pending = append(pending, j)
	}
	for key := range m.waiting {
		if !seen[key] {
			delete(m.waiting, key)
		}
	}
	// Whether to move them is asked less often: it is the rule, run again
	// for each.
	if now.Sub(m.movedAt) < moveEvery {
		return
	}
	m.movedAt = now
	for _, j := range pending {
		w := m.waiting[j.ID+" "+j.RemoteHandle]
		if !w.asked.IsZero() && now.Sub(w.asked) < askAgain {
			continue
		}
		waited := now.Sub(w.since)
		why, retry := m.shouldMove(j, p, waited)
		if why == "" {
			continue
		}
		c, ok := m.clusterOf(j)
		if !ok {
			continue
		}
		drv, err := m.driverFor(c)
		if err != nil {
			continue
		}
		wd, ok := drv.(withdrawer)
		if !ok {
			continue // only a site reached through an agent can be asked
		}
		if asked, err := wd.Withdraw(c, j.RemoteHandle, why, retry); err == nil && asked {
			w.asked = now
			m.logf("move %s: asked %s for it back after %s: %s", j.ID, j.ClusterID, waited.Round(time.Second), why)
		}
	}
}

// shouldMove says why a job that has waited this long where it is should be
// taken back, and how long it should then be kept from that site; "" to
// leave it. It is never taken back unless another site could take it now:
// a place in a queue is not given up for nothing. And never for a site it
// was already taken back from: that site had its turn and did not start it,
// whatever wait it states now, so a job goes round the fleet at most once and
// stays at the last site that could take it.
func (m *Manager) shouldMove(j queue.Job, p MovePolicy, waited time.Duration) (string, time.Duration) {
	patience := p.Patience > 0 && waited >= p.Patience
	rule := p.After > 0 && waited >= p.After && j.Deferrals < maxMoves
	if !patience && !rule {
		return "", 0
	}
	ranked := m.Satisfy(j.Spec)
	if len(j.Sites) > 0 {
		ranked = m.onlySites(ranked, j.Sites)
	}
	var here *matcher.Candidate
	hereAt := -1
	for i := range ranked {
		if ranked[i].Cluster == j.ClusterID {
			here, hereAt = &ranked[i], i
		}
	}
	now := m.now()
	open := map[string]bool{}
	for _, c := range m.dispatchable(feasibleOnly(ranked), j.Spec) {
		open[c.Cluster] = true
	}
	var other *matcher.Candidate
	otherAt := -1
	for i := range ranked {
		c := &ranked[i]
		if c.Cluster == j.ClusterID || !open[c.Cluster] || contains(j.Declined, c.Cluster) || contains(j.TakenFrom, c.Cluster) {
			continue
		}
		if at, held := j.NotBefore[c.Cluster]; held && at.After(now) {
			continue
		}
		other, otherAt = c, i
		break
	}
	if other == nil {
		return "", 0
	}
	if patience {
		return fmt.Sprintf("not started after %s at %s, and %s could take it", waited.Round(time.Second), j.ClusterID, other.Cluster), p.Patience
	}
	// The rule's own choice now, and sooner by enough to be worth the move.
	if here == nil || hereAt < otherAt || here.ExpectedWaitS == nil || other.ExpectedWaitS == nil {
		return "", 0
	}
	hereS, otherS := time.Duration(*here.ExpectedWaitS)*time.Second, time.Duration(*other.ExpectedWaitS)*time.Second
	if hereS < moveFactor*otherS || hereS < otherS+moveMargin {
		return "", 0
	}
	retry := min(max(hereS, p.After), time.Hour)
	return fmt.Sprintf("the rule would now send it to %s: a wait of %s is expected there and %s at %s", other.Cluster, otherS, hereS, j.ClusterID), retry
}
