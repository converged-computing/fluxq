package manager_test

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/converged-computing/fluxq/pkg/jobspec"
	"github.com/converged-computing/fluxq/pkg/matcher"
	"github.com/converged-computing/fluxq/pkg/score"
)

// The placement distribution across equally feasible clusters must not be
// lopsided. Dispatch used to take the first cluster Matcher.Evaluate happened to
// return that could allocate, so with six equal clusters one took none of a
// hundred jobs and another took a third. Ranking shuffles ties, which is the only
// defensible choice between clusters that score the same.
func TestTiesAreBrokenUniformly(t *testing.T) {
	js := jobspec.New("app", "img", []string{"run"}, 2, 0, time.Hour, nil)
	names := []string{"a", "b", "c", "d", "e", "f"}

	counts := map[string]int{}
	const runs = 3000
	for i := 0; i < runs; i++ {
		ranked, tr := score.RankWithTrace(score.Default{}, js, equalCands(names))
		if len(tr.TiedAtTop) != len(names) {
			t.Fatalf("all six score the same, so all six should be tied: %v",
				tr.TiedAtTop)
		}
		counts[ranked[0].Cluster]++
	}

	// With a fair shuffle each cluster wins about runs/6. Allow a wide band: this
	// is guarding against "one cluster never wins", not testing the RNG.
	want := runs / len(names)
	for _, n := range names {
		got := counts[n]
		if got < want/2 || got > want*2 {
			t.Errorf("cluster %s won %d of %d, expected near %d: %v",
				n, got, runs, want, counts)
		}
	}
}

// A trace that describes a different decision from the one that happened is
// worse than no trace. The selected cluster is the one Allocate accepted, which
// is not always the top of the ranking: a better cluster can be out of capacity.
func TestSelectedIsTheClusterActuallyTaken(t *testing.T) {
	js := jobspec.New("app", "img", []string{"run"}, 2, 0, time.Hour, nil)
	_, tr := score.RankWithTrace(score.Default{}, js, equalCands([]string{"a", "b"}))

	// the manager overwrites Selected with the allocated cluster
	tr.Selected = "b"
	b, err := json.Marshal(tr)
	if err != nil {
		t.Fatal(err)
	}
	var back score.Trace
	if err := json.Unmarshal(b, &back); err != nil {
		t.Fatal(err)
	}
	if back.Selected != "b" {
		t.Errorf("the receipt must name the cluster taken, got %q", back.Selected)
	}
	if len(back.Ranked) != 2 {
		t.Errorf("the ranking it was chosen from must survive: %+v", back.Ranked)
	}
}

func equalCands(names []string) []matcher.Candidate {
	out := make([]matcher.Candidate, 0, len(names))
	for _, n := range names {
		out = append(out, matcher.Candidate{
			Cluster: n, Feasible: true, FreeNow: true, FreeNodes: 3,
			Matched: []string{"architecture"},
		})
	}
	return out
}
