package matcher_test

import (
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/converged-computing/fluxq/pkg/graph"
	"github.com/converged-computing/fluxq/pkg/jobspec"
	"github.com/converged-computing/fluxq/pkg/matcher"
)

// The subsystem graphs of every cluster are asked at the same time. What
// comes back is what asking each alone gives: a candidate for every cluster,
// in the order the clusters were added, with what matched and what is
// missing in the order of the subsystems' names.
func TestSubsystemsAskedAtTheSameTimeGiveTheSameAnswer(t *testing.T) {
	const sites = 40
	need := map[string][]jobspec.Resource{
		"software": {{Type: "lammps", Count: 1, With: []jobspec.Resource{{Type: "kokkos", Count: 1}}}},
		"network":  {{Type: "infiniband", Count: 1}},
		"storage":  {{Type: "lustre", Count: 1}},
	}
	job := jobspec.New("j", "", []string{"true"}, 2, 4, time.Hour, need)
	for name, engine := range engines {
		t.Run(name, func(t *testing.T) {
			m, err := engine.mk(graph.NewFleet())
			if err != nil {
				t.Fatal(err)
			}
			var want []matcher.Candidate
			for i := 0; i < sites; i++ {
				id := fmt.Sprintf("c%03d", i)
				// A site is big enough or not, and has each subsystem or not,
				// by its number.
				nodes := 1 + i%3
				cg, err := graph.ClusterSpec{Name: id, Manager: "flux-operator", Nodes: []graph.NodeSpec{{Count: nodes, Cores: 8}}}.Build()
				if err != nil {
					t.Fatal(err)
				}
				if err := m.AddCluster(cg); err != nil {
					t.Fatal(err)
				}
				c := matcher.Candidate{Cluster: id}
				for k, sub := range []string{"network", "software", "storage"} { // by name
					has := i&(1<<k) != 0
					if has {
						g := graph.SingletonSubsystem(sub, need[sub][0].Type)
						if sub == "software" {
							g = softwareWith("lammps", "kokkos")
						}
						if err := m.AddSubsystem(id, sub, g, true); err != nil {
							t.Fatal(err)
						}
						c.Matched = append(c.Matched, sub)
					} else {
						c.Missing = append(c.Missing, sub)
					}
				}
				if nodes < 2 {
					c.Missing = append(c.Missing, graph.ContainmentSubsystem)
				}
				c.Feasible = len(c.Missing) == 0
				want = append(want, c)
			}
			for round := 0; round < 5; round++ {
				got := m.Evaluate(job)
				if len(got) != sites {
					t.Fatalf("want a candidate for each of %d sites, got %d", sites, len(got))
				}
				for i, c := range got {
					w := want[i]
					if c.Cluster != w.Cluster || c.Feasible != w.Feasible || !reflect.DeepEqual(c.Matched, w.Matched) || !reflect.DeepEqual(lacking(c.Missing), lacking(w.Missing)) {
						t.Fatalf("site %d: got %s feasible=%v matched=%v missing=%v, want %s feasible=%v matched=%v missing=%v",
							i, c.Cluster, c.Feasible, c.Matched, c.Missing, w.Cluster, w.Feasible, w.Matched, w.Missing)
					}
				}
			}
		})
	}
}

// lacking is the subsystems a candidate is missing, apart from containment:
// the engines differ in where they list that, and one (foldmatch) lists it
// only for a site that has everything else.
func lacking(missing []string) []string {
	var out []string
	for _, m := range missing {
		if m != graph.ContainmentSubsystem {
			out = append(out, m)
		}
	}
	return out
}

// softwareWith is a software graph of one package with one thing under it.
func softwareWith(pkg, with string) *graph.JGF {
	g := &graph.JGF{}
	for i, v := range []struct{ kind, name, path string }{
		{"cluster", "software", "/software"},
		{pkg, pkg + "1", "/software/" + pkg + "1"},
		{with, with + "2", "/software/" + pkg + "1/" + with + "2"},
	} {
		g.Graph.Nodes = append(g.Graph.Nodes, graph.Vertex{ID: fmt.Sprint(i), Metadata: graph.VertexMeta{Type: v.kind, Basename: v.kind, Name: v.name,
			ID: i, UniqID: i, Rank: -1, Size: 1, Paths: map[string]string{"containment": v.path}}})
		if i > 0 {
			g.Graph.Edges = append(g.Graph.Edges, graph.Edge{Source: fmt.Sprint(i - 1), Target: fmt.Sprint(i),
				Metadata: graph.EdgeMeta{Subsystem: "containment", Name: "contains"}})
		}
	}
	return g
}
