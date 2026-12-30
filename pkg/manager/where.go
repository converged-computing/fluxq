package manager

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/converged-computing/fluxq/pkg/identity"
	"github.com/converged-computing/fluxq/pkg/jobspec"
	"github.com/converged-computing/fluxq/pkg/matcher"
	"github.com/converged-computing/fluxq/pkg/queue"
	"github.com/converged-computing/fluxq/pkg/score"
)

// where is the fleet sorted for one job before any graph is asked. What is
// known without a search is used first, so the search is only over clusters
// the job could be sent to now:
//
//   - a cluster the job was not signed for, or that turned it down, is never
//     asked about: no answer could send the job there;
//   - a cluster nothing can be sent to now (it is quiet, its policy does not
//     take this job, it has as many of our jobs as it takes, it said "not
//     now", it is emulated) is asked about only when no open cluster can run
//     the job, to tell a job that waits from one nothing will ever take;
//   - the rest are open, and the graphs are asked about those.
type where struct {
	open     []string             // may be sent the job now
	later    []string             // could be sent it, not now
	notNow   map[string]time.Time // those of later that said "not now", and until when
	declined bool                 // a cluster it might have gone to turned it down for good
	// notAsked is every cluster not open, and why, for the job's record.
	notAsked []score.NotAsked
}

func (m *Manager) where(j queue.Job) where {
	now := m.now()
	w := where{notNow: map[string]time.Time{}}
	for _, cg := range m.Fleet.Clusters() {
		id := cg.ID
		skip := func(why string) { w.notAsked = append(w.notAsked, score.NotAsked{Cluster: id, Why: why}) }
		later := func(why string) { w.later = append(w.later, id); skip(why) }
		if len(j.Sites) > 0 && !contains(j.Sites, id) && (cg.Cfg("site") == "" || !contains(j.Sites, cg.Cfg("site"))) {
			skip("the job is signed for other clusters only")
			continue
		}
		if contains(j.Declined, id) {
			w.declined = true
			skip("it turned the job down")
			continue
		}
		if cg.Emulated() {
			later("emulated: nothing is sent to it")
			continue
		}
		if m.Placeable != nil {
			if ok, why := m.Placeable(id); !ok {
				later(why)
				continue
			}
		}
		if m.CanRun != nil {
			if ok, why := m.CanRun(id, j.Spec); !ok {
				later(why)
				continue
			}
		}
		if full, why := m.full(id); full {
			later(why)
			continue
		}
		if at, held := j.NotBefore[id]; held && now.Before(at) {
			w.notNow[id] = at
			later(fmt.Sprintf("it said not now; it is asked again at %s", at.UTC().Format(time.RFC3339)))
			continue
		}
		w.open = append(w.open, id)
	}
	return w
}

// evaluateOn is evaluate for the clusters named only: no other cluster's
// graphs are asked.
func (m *Manager) evaluateOn(js jobspec.Jobspec, clusters []string) []matcher.Candidate {
	return m.heardLately(js, matcher.EvaluateOn(m.Matcher, js, clusters))
}

// couldRun is which of the clusters named could run the job, were it
// possible to send them work: only whether, nothing of how soon or for how
// much. The matcher keeps what it said (matcher.Rememberer), so a job that
// waits many passes for a full site is not searched for on every one.
func (m *Manager) couldRun(js jobspec.Jobspec, clusters []string) []matcher.Candidate {
	return feasibleOnly(matcher.EvaluateOn(m.Matcher, js, clusters))
}

// placeBy is the time by which a job must have been placed: what its
// submitter signed (`fluxq submit --max-wait`, a week when they did not
// say). A job that was not signed has none.
func placeBy(j queue.Job) (time.Time, bool) {
	if j.Signed == nil {
		return time.Time{}, false
	}
	var st identity.Statement
	if json.Unmarshal(j.Signed.Payload, &st) != nil || st.NotAfter.IsZero() {
		return time.Time{}, false
	}
	return st.NotAfter, true
}

// failOverdue fails the waiting jobs whose time to be placed has passed,
// and returns the rest. Whatever a job waited for (a site that is full, one
// that is quiet, one that said "not now"), it does not wait past this.
func (m *Manager) failOverdue(waiting []queue.Job) []queue.Job {
	now := m.now()
	out := waiting[:0:0]
	for _, j := range waiting {
		if by, ok := placeBy(j); ok && now.After(by) {
			m.failByID(j.ID, fmt.Sprintf("expired: not placed by %s, the longest its submitter let it wait (fluxq submit --max-wait); last: %s",
				by.UTC().Format(time.RFC3339), lastWhy(j.Note)))
			continue
		}
		out = append(out, j)
	}
	return out
}
