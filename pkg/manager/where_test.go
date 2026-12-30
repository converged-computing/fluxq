package manager

import (
	"crypto/ed25519"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/converged-computing/fluxq/pkg/graph"
	"github.com/converged-computing/fluxq/pkg/identity"
	"github.com/converged-computing/fluxq/pkg/jobspec"
	"github.com/converged-computing/fluxq/pkg/matcher"
	"github.com/converged-computing/fluxq/pkg/queue"
	"github.com/converged-computing/fluxq/pkg/score"
)

// asking is a matcher that writes down which clusters each question was
// about. can says which clusters could run a job (every job alike).
type asking struct {
	*fakeMatcher
	can   map[string]bool
	asked [][]string
}

func (a *asking) Evaluate(js jobspec.Jobspec) []matcher.Candidate {
	var all []string
	for c := range a.can {
		all = append(all, c)
	}
	sort.Strings(all)
	return a.EvaluateOn(js, all)
}

func (a *asking) EvaluateOn(_ jobspec.Jobspec, clusters []string) []matcher.Candidate {
	q := append([]string(nil), clusters...)
	sort.Strings(q)
	a.asked = append(a.asked, q)
	var out []matcher.Candidate
	for _, c := range q {
		cand := matcher.Candidate{Cluster: c, Feasible: a.can[c]}
		if cand.Feasible {
			cand.FreeNow, cand.FreeNodes = true, 8
		} else {
			cand.Missing = []string{graph.ContainmentSubsystem}
		}
		out = append(out, cand)
	}
	return out
}

func fleetAsking(can map[string]bool) (*Manager, *asking) {
	m, fm := newTestManager()
	var cgs []graph.ClusterGraph
	var ids []string
	for c := range can {
		ids = append(ids, c)
	}
	sort.Strings(ids)
	for _, c := range ids {
		cgs = append(cgs, graph.ClusterGraph{ID: c, Manager: graph.K8sJob})
	}
	m.Fleet = graph.NewFleet(cgs...)
	a := &asking{fakeMatcher: fm, can: can}
	m.Matcher = a
	m.Dispatcher = noDispatch{}
	return m, a
}

func whyNotAsked(j queue.Job) map[string]string {
	out := map[string]string{}
	tr, _ := j.Decision.(score.Trace)
	for _, n := range tr.NotAsked {
		out[n.Cluster] = n.Why
	}
	return out
}

// What is known of a job and the sites without a search is used before the
// search: a site the job was not signed for, one that turned it down, one
// that is full, one that is quiet and one that said "not now" are not asked
// about when another site can take the job. The job's record says which
// were left out and why.
func TestTheGraphsAreAskedOnlyAboutSitesTheJobCouldBeSentToNow(t *testing.T) {
	m, a := fleetAsking(map[string]bool{"open": true, "small": false, "unsigned": true, "declined": true, "full": true, "quiet": true, "notnow": true})
	m.Cap = func(c string) (int, bool) { return map[string]int{"full": 1}[c], c == "full" }
	m.Placeable = func(c string) (bool, string) {
		if c == "quiet" {
			return false, "not heard from for 5m"
		}
		return true, ""
	}
	_ = m.Queue.Enqueue(queue.Job{ID: "running", State: queue.Running, ClusterID: "full", AllocID: "a0"})
	_ = m.Queue.Enqueue(queue.Job{ID: "j1", State: queue.Submitted,
		Sites:     []string{"open", "small", "declined", "full", "quiet", "notnow"},
		Declined:  []string{"declined"},
		NotBefore: map[string]time.Time{"notnow": time.Now().Add(time.Hour)}})

	m.scheduleOnce()
	j := stateOf(m, "j1")
	if j.State != queue.Matched || j.ClusterID != "open" {
		t.Fatalf("want matched to open, got %s at %q (%s)", j.State, j.ClusterID, j.Note)
	}
	if want := [][]string{{"open", "small"}}; !reflect.DeepEqual(a.asked, want) {
		t.Fatalf("the graphs were asked about %v, want %v", a.asked, want)
	}
	if tr, _ := j.Decision.(score.Trace); tr.Considered != 2 || tr.Feasible != 1 || len(tr.Rejected) != 1 || tr.Rejected[0].Cluster != "small" {
		t.Errorf("the record of the search: %+v", j.Decision)
	}
	why := whyNotAsked(j)
	for site, part := range map[string]string{"unsigned": "signed for other", "declined": "turned the job down",
		"full": "full:", "quiet": "not heard from", "notnow": "not now"} {
		if !strings.Contains(why[site], part) {
			t.Errorf("%s was left out, and the record should say why (%q): %q", site, part, why[site])
		}
	}
	if len(why) != 5 {
		t.Errorf("five sites were left out: %v", why)
	}
}

// When no site it can be sent to now could run it, the sites left out for
// the time being are asked about, to tell a job that waits from one nothing
// will take. The ones it can never go to are still not asked about.
func TestSitesLeftOutForNowAreAskedOnlyToTellWaitingFromImpossible(t *testing.T) {
	m, a := fleetAsking(map[string]bool{"small": false, "full": true, "declined": true, "unsigned": true})
	m.Cap = func(c string) (int, bool) { return map[string]int{"full": 1}[c], c == "full" }
	_ = m.Queue.Enqueue(queue.Job{ID: "running", State: queue.Running, ClusterID: "full", AllocID: "a0"})
	_ = m.Queue.Enqueue(queue.Job{ID: "j1", State: queue.Submitted, Sites: []string{"small", "full", "declined"}, Declined: []string{"declined"},
		Note: reschedulingNote + "declined declined (internal): no"})

	m.scheduleOnce()
	j := stateOf(m, "j1")
	if j.State != queue.Submitted || !strings.Contains(j.Note, "full (full") {
		t.Fatalf("it could run at full, which has no room: want it waiting for that, got %s (%s)", j.State, j.Note)
	}
	if want := [][]string{{"small"}, {"full"}}; !reflect.DeepEqual(a.asked, want) {
		t.Fatalf("the graphs were asked about %v, want %v", a.asked, want)
	}

	// Nothing could run it: it fails, and "impossible" and "declined" stay
	// different answers.
	m, a = fleetAsking(map[string]bool{"small": false, "full": false})
	m.Cap = func(c string) (int, bool) { return map[string]int{"full": 1}[c], c == "full" }
	_ = m.Queue.Enqueue(queue.Job{ID: "running", State: queue.Running, ClusterID: "full", AllocID: "a0"})
	_ = m.Queue.Enqueue(queue.Job{ID: "j2", State: queue.Submitted})
	m.scheduleOnce()
	if j := stateOf(m, "j2"); j.State != queue.Failed || !strings.Contains(j.Note, "impossible") {
		t.Fatalf("no site could run it: want failed as impossible, got %s (%s)", j.State, j.Note)
	}
	if want := [][]string{{"small"}, {"full"}}; !reflect.DeepEqual(a.asked[:2], want) {
		t.Fatalf("the graphs were asked about %v, want %v first", a.asked, want)
	}
}

// A site that is quiet has not turned a job down either: a job declined by
// the one site that answered waits for the quiet one, as it does for a full
// one, and fails only when every site that could run it has refused.
func TestAJobDeclinedWhereThereIsRoomWaitsForASiteThatIsQuiet(t *testing.T) {
	m, _ := fleetAsking(map[string]bool{"hpc": true, "cloud": true})
	quiet := true
	m.Placeable = func(c string) (bool, string) {
		if c == "hpc" && quiet {
			return false, "not heard from for 5m"
		}
		return true, ""
	}
	_ = m.Queue.Enqueue(queue.Job{ID: "j1", State: queue.Submitted, Declined: []string{"cloud"},
		Note: reschedulingNote + "cloud declined (internal): no instance type"})
	m.scheduleOnce()
	j := stateOf(m, "j1")
	if j.State != queue.Submitted || !strings.Contains(j.Note, "hpc (not heard from") {
		t.Fatalf("hpc is only quiet: want the job waiting for it, got %s (%s)", j.State, j.Note)
	}
	if got := lastWhy(j.Note); got != "cloud declined (internal): no instance type" {
		t.Errorf("the last refusal is kept in the note: %q", got)
	}
	quiet = false
	m.scheduleOnce()
	if j := stateOf(m, "j1"); j.State != queue.Matched || j.ClusterID != "hpc" {
		t.Fatalf("hpc is back: want matched to hpc, got %s at %q (%s)", j.State, j.ClusterID, j.Note)
	}
}

// A job waits no longer than its submitter signed for, whatever it waits
// for: here a site that never comes back. A job that was not signed has no
// such time and goes on waiting.
func TestAJobDoesNotWaitPastTheTimeItsSubmitterAllowed(t *testing.T) {
	m, a := fleetAsking(map[string]bool{"hpc": true})
	m.Placeable = func(string) (bool, string) { return false, "not heard from for 5m" }
	start := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
	clock := start
	m.Now = func() time.Time { return clock }
	_, priv, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	signed, err := identity.SignJobspec(priv, []byte(`{"version":1,"resources":[]}`), identity.SignOptions{Now: start, Validity: 30 * time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	_ = m.Queue.Enqueue(queue.Job{ID: "signed", State: queue.Submitted, Signed: signed})
	_ = m.Queue.Enqueue(queue.Job{ID: "unsigned", State: queue.Submitted})

	clock = start.Add(29 * time.Minute)
	m.scheduleOnce()
	for _, id := range []string{"signed", "unsigned"} {
		if j := stateOf(m, id); j.State != queue.Submitted || !strings.Contains(j.Note, "hpc (not heard from") {
			t.Fatalf("%s, inside its time: want it waiting for hpc, got %s (%s)", id, j.State, j.Note)
		}
	}
	asked := len(a.asked)
	clock = start.Add(31 * time.Minute)
	m.scheduleOnce()
	j := stateOf(m, "signed")
	if j.State != queue.Failed || !strings.HasPrefix(j.Note, "expired: not placed by 2026-12-25T12:30:00Z") || !strings.Contains(j.Note, "hpc (not heard from") {
		t.Fatalf("past its time: want failed as expired, with what it last waited for, got %s (%s)", j.State, j.Note)
	}
	if j := stateOf(m, "unsigned"); j.State != queue.Submitted {
		t.Fatalf("a job that was not signed has no such time: %s (%s)", j.State, j.Note)
	}
	// The overdue job was not searched for again: only the other one was.
	if got := len(a.asked) - asked; got != 1 {
		t.Errorf("questions put to the graphs on the last pass: %d (%v), want 1, for the job still waiting", got, a.asked[asked:])
	}
}
