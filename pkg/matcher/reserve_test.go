package matcher_test

import (
	"testing"
	"time"

	"github.com/converged-computing/fluxq/pkg/cluster"
	"github.com/converged-computing/fluxq/pkg/graph"
	"github.com/converged-computing/fluxq/pkg/jobspec"
	"github.com/converged-computing/fluxq/pkg/matcher"
)

func fleetOf(reserve string) graph.ClusterGraph {
	f := make([]cluster.NodeFacts, 3)
	for i := range f {
		f[i] = cluster.NodeFacts{Arch: "amd64", Network: "ethernet", Cores: 8,
			MemoryGB: 64}
	}
	sub, _, _ := cluster.SubsystemsFromFacts(f)
	sub[graph.ContainmentSubsystem] = cluster.ContainmentFromFacts(
		"c1", graph.FluxOperator, "c1", f)
	cfg := map[string]string{}
	if reserve != "" {
		cfg["reserve"] = reserve
	}
	return graph.ClusterGraph{ID: "c1", Manager: graph.FluxOperator, Handle: "c1",
		Subsystems: sub, Config: cfg}
}

// Reserving against the matcher only helps when the matcher runs the work. Here
// the cluster's own scheduler does, so the reservation is a private ledger that
// drifts: over two iterations of the study the top-ranked cluster kept losing the
// allocation and the loop fell through to a lower one — one cluster ranked first
// ten times and was selected four. A leaked reservation is permanent, and the
// cluster then stays feasible and never takes another job.
func TestSatisfyOnlyContainmentNeverFillsUp(t *testing.T) {
	js := jobspec.New("app", "img", []string{"run"}, 3, 0, time.Hour, nil)

	for _, tc := range []struct {
		name, reserve string
		wantAllAccept bool
	}{
		{"default reserves", "", false},
		{"reserve=false", "false", true},
	} {
		m := matcher.NewSim(nil)
		cg := fleetOf(tc.reserve)
		if err := m.AddCluster(cg); err != nil {
			t.Fatal(err)
		}

		// Allocate the whole cluster, repeatedly, without ever freeing. With
		// reservation this fills up; satisfy-only never does.
		accepted := 0
		for i := 0; i < 5; i++ {
			if _, ok, err := m.Allocate(js, "c1"); err != nil {
				t.Fatal(err)
			} else if ok {
				accepted++
			}
		}
		if tc.wantAllAccept && accepted != 5 {
			t.Errorf("%s: satisfy-only must never report full, accepted %d of 5",
				tc.name, accepted)
		}
		if !tc.wantAllAccept && accepted != 1 {
			t.Errorf("%s: a 3-node cluster holds one 3-node job, accepted %d",
				tc.name, accepted)
		}

		// and the job must still have to FIT: satisfy is not weakened
		big := jobspec.New("app", "img", []string{"run"}, 99, 0, time.Hour, nil)
		cands := m.Evaluate(big)
		for _, c := range cands {
			if c.Feasible {
				t.Errorf("%s: a 99-node job must not be feasible on 3 nodes: %+v",
					tc.name, c)
			}
		}
	}
}

func TestReservesIsTheOneConfigKey(t *testing.T) {
	if !fleetOf("").Reserves() {
		t.Error("reserving is the default: a scheduler that owns resources reserves")
	}
	if fleetOf("false").Reserves() {
		t.Error("reserve=false must turn it off")
	}
	if !fleetOf("true").Reserves() {
		t.Error("reserve=true is explicit and on")
	}
	// and it is what makes containment descriptive
	if fleetOf("").IsDescriptive(graph.ContainmentSubsystem) {
		t.Error("reserving containment is countable, not descriptive")
	}
	if !fleetOf("false").IsDescriptive(graph.ContainmentSubsystem) {
		t.Error("reserve=false makes containment satisfy-only")
	}
}
