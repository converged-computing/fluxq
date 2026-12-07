package manager_test

import (
	"os"
	"strings"
	"testing"

	"github.com/converged-computing/fluxq/pkg/cluster"
	"github.com/converged-computing/fluxq/pkg/graph"
)

// reserve=false has to reach the registration, not just the graph's opinion of
// itself. Discovery passed `false` literally for containment, so IsDescriptive was
// never consulted on the path that actually registers a discovered cluster: the
// flag was accepted, stored, and silently ignored, and the log kept printing
// descriptive=false while placement kept reserving.
func TestReserveFalseMakesContainmentDescriptive(t *testing.T) {
	facts := make([]cluster.NodeFacts, 3)
	for i := range facts {
		facts[i] = cluster.NodeFacts{Arch: "amd64", Network: "ethernet", Cores: 8,
			MemoryGB: 64}
	}
	for _, tc := range []struct {
		name    string
		cfg     map[string]string
		wantDes bool
	}{
		{"no config reserves", nil, false},
		{"reserve=true reserves", map[string]string{"reserve": "true"}, false},
		{"reserve=false is satisfy-only", map[string]string{"reserve": "false"}, true},
	} {
		cg := graph.ClusterGraph{ID: "c1", Manager: graph.FluxOperator,
			Handle: "c1", Config: tc.cfg}
		got := cg.IsDescriptive(graph.ContainmentSubsystem)
		if got != tc.wantDes {
			t.Errorf("%s: IsDescriptive(containment)=%v want %v",
				tc.name, got, tc.wantDes)
		}
		if cg.Reserves() == tc.wantDes {
			t.Errorf("%s: Reserves and IsDescriptive must be opposites", tc.name)
		}
	}
}

// The value passed at registration must come from the cluster, not a literal.
// This reads the source because the bug was a hardcoded argument: a behavioural
// test needs a live Fluxion worker, and the mistake is visible without one.
func TestDiscoveryDoesNotHardcodeContainmentAsCountable(t *testing.T) {
	src, err := readSource("manager.go")
	if err != nil {
		t.Skip("source not available")
	}
	if strings.Contains(src, "ContainmentSubsystem, cont, false)") {
		t.Error("discovery passes descriptive=false literally, which overrides " +
			"IsDescriptive and makes reserve=false a no-op")
	}
	if !strings.Contains(src, "IsDescriptive(graph.ContainmentSubsystem)") {
		t.Error("discovery must ask the cluster whether containment is descriptive")
	}
}

func readSource(name string) (string, error) {
	b, err := os.ReadFile(name)
	return string(b), err
}
