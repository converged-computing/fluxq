package score

import (
	"testing"

	"github.com/converged-computing/fluxq/pkg/jobspec"
	"github.com/converged-computing/fluxq/pkg/matcher"
)

func secs(n int) *int { return &n }

func first(s Scorer, cands ...matcher.Candidate) string {
	return Rank(s, jobspec.Jobspec{}, cands)[0].Cluster
}

func TestWaitSendsAJobWhereItStartsSoonest(t *testing.T) {
	// The better fit and the free nodes are with the site that starts later.
	soon := matcher.Candidate{Cluster: "soon", Feasible: true, FreeNodes: 500, ExpectedWaitS: secs(30)}
	later := matcher.Candidate{Cluster: "later", Feasible: true, FreeNow: true, FreeNodes: 1, Owned: true, ExpectedWaitS: secs(31)}
	for i := 0; i < 20; i++ {
		if got := first(Wait{}, soon, later); got != "soon" {
			t.Fatalf("a second sooner, and it went to %s", got)
		}
	}
	// The site's own word counts where the control plane has none.
	said := matcher.Candidate{Cluster: "said", Feasible: true, EstWaitS: secs(10)}
	if got := first(Wait{}, soon, said); got != "said" {
		t.Errorf("10 s said against 30 s expected: %s", got)
	}
}

func TestSpreadDealsJobsOutAmongTheSites(t *testing.T) {
	// The site with fewer of our jobs waiting wins, however short the
	// other's wait.
	busy := matcher.Candidate{Cluster: "busy", Feasible: true, Out: 2, ExpectedWaitS: secs(0)}
	idle := matcher.Candidate{Cluster: "idle", Feasible: true, Out: 1, ExpectedWaitS: secs(86400)}
	for i := 0; i < 20; i++ {
		if got := first(Spread{}, busy, idle); got != "idle" {
			t.Fatalf("one job waiting against two, and it went to %s", got)
		}
	}
	// With the same number waiting, the shorter wait.
	a := matcher.Candidate{Cluster: "a", Feasible: true, Out: 1, ExpectedWaitS: secs(600)}
	b := matcher.Candidate{Cluster: "b", Feasible: true, Out: 1, ExpectedWaitS: secs(60)}
	for i := 0; i < 20; i++ {
		if got := first(Spread{}, a, b); got != "b" {
			t.Fatalf("as many waiting at each, and it went to the longer wait")
		}
	}
}

func TestRandomChoosesAmongAllThatCouldRunIt(t *testing.T) {
	a := matcher.Candidate{Cluster: "a", Feasible: true, ExpectedWaitS: secs(0), FreeNow: true}
	b := matcher.Candidate{Cluster: "b", Feasible: true, ExpectedWaitS: secs(86400)}
	no := matcher.Candidate{Cluster: "no"}
	got := map[string]int{}
	for i := 0; i < 400; i++ {
		got[first(Random{}, a, b, no)]++
	}
	if got["no"] != 0 || got["a"] < 140 || got["b"] < 140 {
		t.Errorf("400 jobs between two sites that could run them: %v", got)
	}
}
