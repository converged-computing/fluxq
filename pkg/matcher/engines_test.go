package matcher_test

// Every engine, and every way of composing a feasibility engine with a
// placement engine, must honour the same contract and give the same answers.
// The engines are listed once (engines) and each test runs over all of them;
// conformance_fluxion_test.go adds real Fluxion under -tags fluxion.

import (
	"encoding/json"
	"fmt"
	"testing"

	"github.com/converged-computing/fluxq/pkg/graph"
	"github.com/converged-computing/fluxq/pkg/jobspec"
	"github.com/converged-computing/fluxq/pkg/matcher"
)

func foldMk(f *graph.Fleet) (matcher.Matcher, error) { return matcher.NewFold(f) }

// composeMk pairs matchbox feasibility with a placement engine.
func composeMk(algorithm string, place mkMatcher) mkMatcher {
	return func(f *graph.Fleet) (matcher.Matcher, error) {
		feas, err := matcher.NewMatchbox(nil, algorithm)
		if err != nil {
			return nil, err
		}
		p, err := place(nil)
		if err != nil {
			return nil, err
		}
		m := matcher.Compose(feas, p)
		if f != nil {
			for _, c := range f.Clusters() {
				if err := m.AddCluster(c); err != nil {
					return nil, err
				}
			}
		}
		return m, nil
	}
}

// engines is every matcher under test. subsystems says whether it can load
// fluxq's subsystem graphs (real Fluxion's reader refuses their types).
type engineCase struct {
	mk         mkMatcher
	subsystems bool
}

var engines = map[string]engineCase{
	"sim":                    {simMk, true},
	"foldmatch":              {foldMk, true},
	"matchbox+sim":           {composeMk("quotient", simMk), true},
	"matchbox+foldmatch":     {composeMk("quotient", foldMk), true},
	"matchbox(twostage)+sim": {composeMk("twostage", simMk), true},
	"sim+foldmatch": {func(f *graph.Fleet) (matcher.Matcher, error) {
		p, err := matcher.NewFold(nil)
		if err != nil {
			return nil, err
		}
		m := matcher.Compose(matcher.NewSim(nil), p)
		for _, c := range f.Clusters() {
			if err := m.AddCluster(c); err != nil {
				return nil, err
			}
		}
		return m, nil
	}, true},
}

func TestEngineConformance(t *testing.T) {
	for name, e := range engines {
		t.Run(name, func(t *testing.T) { runConformance(t, e.mk) })
	}
}

func mkCluster(t testing.TB, name string, config map[string]string, nodes ...graph.NodeSpec) graph.ClusterGraph {
	t.Helper()
	cg, err := graph.ClusterSpec{Name: name, Manager: "flux-operator", Nodes: nodes}.Build()
	if err != nil {
		t.Fatal(err)
	}
	for k, v := range config {
		if cg.Config == nil {
			cg.Config = map[string]string{}
		}
		cg.Config[k] = v
	}
	return cg
}

func tree(t testing.TB, text string) *graph.JGF {
	t.Helper()
	var g graph.JGF
	if err := json.Unmarshal([]byte(text), &g); err != nil {
		t.Fatal(err)
	}
	return &g
}

// The engines must agree with each other on what is feasible where, over a
// fleet of mixed node shapes and a grid of requests. A disagreement is a bug
// in one of them (or in how fluxq describes the job to it).
func TestEnginesAgreeOnFeasibility(t *testing.T) {
	fleet := func() *graph.Fleet {
		return graph.NewFleet(
			mkCluster(t, "tiny", nil, graph.NodeSpec{Count: 1, Cores: 4}),
			mkCluster(t, "wide", nil, graph.NodeSpec{Count: 16, Cores: 8}),
			mkCluster(t, "fat", nil, graph.NodeSpec{Count: 2, Cores: 64, MemGB: 512}),
			mkCluster(t, "gpu", nil, graph.NodeSpec{Count: 4, Cores: 32, GPUs: 4, MemGB: 128}),
			mkCluster(t, "mixed", nil, graph.NodeSpec{Count: 6, Cores: 16}, graph.NodeSpec{Count: 2, Cores: 48, GPUs: 2}),
		)
	}
	type shape struct{ nodes, cores, gpus, mem int }
	var jobs []shape
	for _, n := range []int{1, 2, 4, 6, 8, 16, 17} {
		for _, c := range []int{1, 4, 8, 16, 32, 48, 64, 65} {
			for _, g := range []int{0, 1, 2, 4, 5} {
				jobs = append(jobs, shape{n, c, g, 0})
			}
		}
	}
	jobs = append(jobs, shape{1, 1, 0, 100}, shape{2, 8, 0, 512}, shape{1, 1, 0, 513}, shape{4, 1, 1, 128})

	built := map[string]matcher.Matcher{}
	for name, e := range engines {
		m, err := e.mk(fleet())
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		built[name] = m
	}
	feasible, total := 0, 0
	for _, s := range jobs {
		js := jobspec.Jobspec{Version: 1, Resources: jobspec.Containment(s.nodes, s.cores, s.gpus, s.mem)}
		want := map[string]bool{}
		for _, c := range built["sim"].Evaluate(js) {
			want[c.Cluster] = c.Feasible
			total++
			if c.Feasible {
				feasible++
			}
		}
		for name, m := range built {
			for _, c := range m.Evaluate(js) {
				if c.Feasible != want[c.Cluster] {
					t.Errorf("%s says feasible=%v for %+v on %s; sim says %v", name, c.Feasible, s, c.Cluster, want[c.Cluster])
				}
			}
		}
	}
	if feasible == 0 || feasible == total {
		t.Fatalf("the grid does not discriminate: %d of %d feasible", feasible, total)
	}
}

// The subsystem gates (structure, anyof, AND across subsystems) on every
// engine that can load fluxq's subsystem graphs.
func TestEngineSubsystemGates(t *testing.T) {
	for name, e := range engines {
		if !e.subsystems {
			continue
		}
		t.Run(name, func(t *testing.T) {
			m, err := e.mk(graph.NewFleet())
			if err != nil {
				t.Fatal(err)
			}
			if err := m.AddCluster(oneNodeCluster(t, "c1")); err != nil {
				t.Fatal(err)
			}
			if err := m.AddCluster(oneNodeCluster(t, "bare")); err != nil {
				t.Fatal(err)
			}
			if err := m.AddSubsystem("c1", "software", tree(t, swTree), true); err != nil {
				t.Fatal(err)
			}
			if err := m.AddSubsystem("c1", "network", tree(t, netTreeEFA), true); err != nil {
				t.Fatal(err)
			}
			r := func(typ string, with ...jobspec.Resource) jobspec.Resource {
				return jobspec.Resource{Type: typ, With: with}
			}
			anyof := func(types ...string) jobspec.Resource {
				a := jobspec.Resource{Type: jobspec.AnyOfType}
				for _, typ := range types {
					a.With = append(a.With, r(typ))
				}
				return a
			}
			for _, tc := range []struct {
				what string
				req  map[string][]jobspec.Resource
				want bool
			}{
				{"lammps", map[string][]jobspec.Resource{"software": {r("lammps")}}, true},
				{"lammps with kokkos", map[string][]jobspec.Resource{"software": {r("lammps", r("kokkos"))}}, true},
				{"lammps with mpi (absent)", map[string][]jobspec.Resource{"software": {r("lammps", r("mpi"))}}, false},
				{"gromacs (absent)", map[string][]jobspec.Resource{"software": {r("gromacs")}}, false},
				{"anyof(efa, infiniband)", map[string][]jobspec.Resource{"network": {anyof("efa", "infiniband")}}, true},
				{"anyof(infiniband, ethernet)", map[string][]jobspec.Resource{"network": {anyof("infiniband", "ethernet")}}, false},
				{"software AND network", map[string][]jobspec.Resource{
					"software": {r("lammps", r("kokkos"))}, "network": {anyof("efa", "infiniband")}}, true},
				{"software AND a network it lacks", map[string][]jobspec.Resource{
					"software": {r("lammps")}, "network": {r("infiniband")}}, false},
				{"a subsystem nobody registered", map[string][]jobspec.Resource{"storage": {r("lustre")}}, false},
			} {
				js := jobspec.New("j", "", nil, 1, 1, 0, tc.req)
				if got := feasibleOn(m, js, "c1"); got != tc.want {
					t.Errorf("%s: feasible=%v, want %v", tc.what, got, tc.want)
				}
				if feasibleOn(m, js, "bare") {
					t.Errorf("%s: a cluster with no subsystems must not satisfy a requires", tc.what)
				}
			}
			// The gate is satisfy-only: nothing above took anything.
			js := jobspec.New("j", "", nil, 1, 8, 0, map[string][]jobspec.Resource{"software": {r("lammps")}})
			a, ok, err := m.Allocate(js, "c1")
			if err != nil || !ok {
				t.Fatalf("allocate with a requires: ok=%v err=%v", ok, err)
			}
			if _, ok, _ := m.Allocate(js, "c1"); ok {
				t.Fatal("the node is taken; a second allocate must be full")
			}
			// Detaching a subsystem while a job holds resources keeps the job.
			if err := m.RemoveSubsystem("c1", "network"); err != nil {
				t.Fatal(err)
			}
			if _, ok, _ := m.Allocate(jobspec.New("j", "", nil, 1, 8, 0, nil), "c1"); ok {
				t.Fatal("a change to the cluster's subsystems must not forget what is allocated")
			}
			if err := m.Free(a.ID); err != nil {
				t.Fatal(err)
			}
			if _, ok, _ := m.Allocate(jobspec.New("j", "", nil, 1, 8, 0, nil), "c1"); !ok {
				t.Fatal("after free the node must be available")
			}
		})
	}
}

// What the split is for. A cluster we only reach is never allocated from, by
// any engine: its own scheduler decides, and a ledger kept here would fill up
// and lie. A cluster we own is modelled exactly: it fills, and it says so.
func TestOwnedIsAllocatedSharedIsNot(t *testing.T) {
	for name, e := range engines {
		t.Run(name, func(t *testing.T) {
			m, err := e.mk(graph.NewFleet(
				mkCluster(t, "shared", map[string]string{"reserve": "false"}, graph.NodeSpec{Count: 2, Cores: 8}),
				mkCluster(t, "owned", nil, graph.NodeSpec{Count: 2, Cores: 8}),
			))
			if err != nil {
				t.Fatal(err)
			}
			js := jobspec.Jobspec{Version: 1, Resources: jobspec.Containment(2, 8, 0, 0)}
			for i := 0; i < 5; i++ {
				if _, ok, err := m.Allocate(js, "shared"); err != nil || !ok {
					t.Fatalf("placement %d on a shared cluster must go through: ok=%v err=%v", i, ok, err)
				}
			}
			a, ok, err := m.Allocate(js, "owned")
			if err != nil || !ok {
				t.Fatalf("first allocation on the owned cluster: ok=%v err=%v", ok, err)
			}
			if _, ok, _ := m.Allocate(js, "owned"); ok {
				t.Fatal("the owned cluster is full; a second allocation must be refused")
			}
			for _, c := range m.Evaluate(js) {
				switch c.Cluster {
				case "shared":
					if !c.Feasible || !c.FreeNow {
						t.Errorf("shared cluster must stay worth offering to: %+v", c)
					}
				case "owned":
					if !c.Feasible || c.FreeNow {
						t.Errorf("a full owned cluster is feasible and not free now: %+v", c)
					}
				}
			}
			if err := m.Free(a.ID); err != nil {
				t.Fatal(err)
			}
			for _, c := range m.Evaluate(js) {
				if c.Cluster == "owned" && !c.FreeNow {
					t.Errorf("after free the owned cluster is free now: %+v", c)
				}
			}
			if _, _, err := m.Allocate(js, "nowhere"); err == nil {
				t.Error("allocating on an unknown cluster is an error, not 'full'")
			}
		})
	}
}

// foldmatch keeps its allocations through a change of graph (an agent reports
// its resources again), and a probe takes nothing.
func TestFoldKeepsAllocationsAcrossRegraph(t *testing.T) {
	spec := graph.NodeSpec{Count: 3, Cores: 8}
	m, err := matcher.NewFold(graph.NewFleet(mkCluster(t, "c", nil, spec)))
	if err != nil {
		t.Fatal(err)
	}
	node := jobspec.Jobspec{Version: 1, Resources: jobspec.Containment(1, 8, 0, 0)}
	a, ok, _ := m.Allocate(node, "c")
	_, ok2, _ := m.Allocate(node, "c")
	if !ok || !ok2 {
		t.Fatalf("two of three nodes: %v %v", ok, ok2)
	}
	if free, n := m.Probe(node, "c"); !free || n != 1 {
		t.Fatalf("one node is left: free=%v nodes=%d", free, n)
	}
	if err := m.AddCluster(mkCluster(t, "c", nil, spec)); err != nil {
		t.Fatal(err)
	}
	if free, n := m.Probe(node, "c"); !free || n != 1 {
		t.Fatalf("re-registering the cluster must not forget its allocations: free=%v nodes=%d", free, n)
	}
	for i := 0; i < 3; i++ {
		m.Probe(node, "c")
	}
	if _, ok, _ := m.Allocate(node, "c"); !ok {
		t.Fatal("probing must not consume")
	}
	if free, n := m.Probe(node, "c"); free || n != 0 {
		t.Fatalf("the cluster is full: free=%v nodes=%d", free, n)
	}
	_ = m.Free(a.ID)
	c := m.Evaluate(node)[0]
	if !c.FreeNow || c.FreeNodes != 1 {
		t.Fatalf("after one job ends there is room for one more: %+v", c)
	}
	// The cluster comes back smaller than what is running on it: nothing new fits.
	if err := m.AddCluster(mkCluster(t, "c", nil, graph.NodeSpec{Count: 2, Cores: 8})); err != nil {
		t.Fatal(err)
	}
	if free, _ := m.Probe(node, "c"); free {
		t.Fatal("two nodes, two running jobs: nothing is free")
	}
}

// What only foldmatch can do: a subsystem that points at the nodes it is on
// narrows the match to those nodes. Two of four nodes have the package, so a
// job that needs it fits on two nodes and not on three.
func TestFoldSubsystemNarrowsToNodes(t *testing.T) {
	cg := mkCluster(t, "c", nil, graph.NodeSpec{Count: 4, Cores: 8})
	var names []string
	for _, n := range cg.Containment().VerticesOfTypeExported("node") {
		names = append(names, n.Metadata.Name)
	}
	if len(names) != 4 || names[0] == "" {
		t.Skipf("containment nodes carry no names to share: %q", names)
	}
	sw := fmt.Sprintf(`{"graph":{"nodes":[
	 {"id":"100","metadata":{"type":"package","name":"gromacs"}},
	 {"id":"101","metadata":{"type":"node","name":%q}},
	 {"id":"102","metadata":{"type":"node","name":%q}}
	],"edges":[
	 {"source":"100","target":"101","metadata":{"subsystem":"software"}},
	 {"source":"100","target":"102","metadata":{"subsystem":"software"}}
	]}}`, names[0], names[2])
	m, err := matcher.NewFold(graph.NewFleet(cg))
	if err != nil {
		t.Fatal(err)
	}
	if err := m.AddSubsystem("c", "software", tree(t, sw), true); err != nil {
		t.Fatal(err)
	}
	want := func(nodes int) jobspec.Jobspec {
		return jobspec.New("j", "", nil, nodes, 8, 0, map[string][]jobspec.Resource{"software": {{Type: "gromacs"}}})
	}
	if !feasibleOn(m, want(2), "c") {
		t.Fatal("two nodes have gromacs: a 2-node job must be feasible")
	}
	if feasibleOn(m, want(3), "c") {
		t.Fatal("only two nodes have gromacs: a 3-node job must not be feasible")
	}
	if !feasibleOn(m, jobspec.New("j", "", nil, 4, 8, 0, nil), "c") {
		t.Fatal("without the requirement all four nodes are usable")
	}
}

func BenchmarkFoldEvaluate(b *testing.B) { benchEvaluate(b, foldMk) }
func BenchmarkMatchboxSimEvaluate(b *testing.B) {
	benchEvaluate(b, composeMk("quotient", simMk))
}
