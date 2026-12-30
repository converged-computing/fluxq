package siteagent_test

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/converged-computing/fluxq/pkg/graph"
	"github.com/converged-computing/fluxq/pkg/siteagent"
)

// softwareFile writes a software graph into an agent's directory as a site
// would: under a package manager, each package with what it was built with.
func softwareFile(t *testing.T, dir string, packages map[string][]string) {
	t.Helper()
	g := graph.JGF{}
	add := func(kind, parent string) string {
		id := fmt.Sprint(len(g.Graph.Nodes))
		path := "/" + kind + id
		g.Graph.Nodes = append(g.Graph.Nodes, graph.Vertex{ID: id, Metadata: graph.VertexMeta{Type: kind, Basename: kind, Name: kind + id,
			Size: 1, Rank: -1, Paths: map[string]string{"containment": path}}})
		if parent != "" {
			g.Graph.Edges = append(g.Graph.Edges, graph.Edge{Source: parent, Target: id, Metadata: graph.EdgeMeta{Subsystem: "containment", Name: "contains"}})
		}
		return id
	}
	spack := add("spack", add("cluster", ""))
	for name, with := range packages {
		p := add(name, spack)
		for _, w := range with {
			add(w, p)
		}
	}
	raw, _ := json.Marshal(g)
	if err := os.MkdirAll(siteagent.SubsystemsDir(dir), 0o755); err != nil {
		t.Fatal(err)
	}
	// Written beside its place and moved into it, as the site's own tool does.
	tmp := filepath.Join(siteagent.SubsystemsDir(dir), ".software.tmp")
	if err := os.WriteFile(tmp, raw, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(tmp, filepath.Join(siteagent.SubsystemsDir(dir), "software.json")); err != nil {
		t.Fatal(err)
	}
}

const wantsLammpsWithKokkos = `{"version":1,
 "resources":[{"type":"node","count":1,"with":[{"type":"slot","count":1,"label":"default","with":[{"type":"core","count":1}]}]}],
 "tasks":[{"command":["lmp"],"slot":"default","count":{"per_slot":1}}],
 "attributes":{"system":{"duration":60,"job":{"name":"t"}}},
 "requires":{"software":[{"type":"lammps","count":1,"with":[{"type":"kokkos","count":1}]}]}}`

// A job that requires software is matched against what the site says it has:
// a graph the site put in its agent's directory, passed on with its
// resources. Nothing about the software is known to the agent itself.
func TestAJobIsMatchedAgainstTheSoftwareASiteReports(t *testing.T) {
	r := newRig(t)
	r.pull()
	job := mustSpec(t, []byte(wantsLammpsWithKokkos))
	// can is whether hazel could take the job, and what it lacks if not.
	can := func() (bool, []string) {
		t.Helper()
		ranked, trace := r.m.SatisfyWithTrace(job)
		if len(ranked) == 1 && ranked[0].Cluster == "hazel" && len(trace.Rejected) == 0 {
			return true, ranked[0].Matched
		}
		if len(ranked) != 0 || len(trace.Rejected) != 1 || trace.Rejected[0].Cluster != "hazel" {
			t.Fatalf("want hazel taken or turned down, got %+v and %+v", ranked, trace.Rejected)
		}
		return false, trace.Rejected[0].Missing
	}
	if ok, missing := can(); ok || len(missing) != 1 || missing[0] != "software" {
		t.Fatalf("a site that has said nothing of its software cannot take a job that requires some: %v, missing %v", ok, missing)
	}

	// LAMMPS without Kokkos is not what the job asks for.
	softwareFile(t, r.dir, map[string][]string{"lammps": {"openmp"}, "gromacs": nil})
	r.advance(time.Second)
	r.pull()
	if ok, _ := can(); ok {
		t.Fatal("lammps without kokkos must not satisfy lammps with kokkos")
	}

	// The site builds it (or its list is brought up to date), and the next
	// heartbeat carries the new graph.
	softwareFile(t, r.dir, map[string][]string{"lammps": {"openmp", "kokkos"}, "gromacs": nil})
	r.advance(time.Second)
	r.pull()
	if ok, matched := can(); !ok || len(matched) != 1 || matched[0] != "software" {
		t.Fatalf("the site now has lammps with kokkos: %v, matched %v", ok, matched)
	}
	// It holds over heartbeats that carry only its hash.
	r.advance(time.Second)
	r.pull()
	r.advance(time.Second)
	r.pull()
	if ok, _ := can(); !ok {
		t.Fatal("the software graph did not last")
	}
	// A job that requires nothing is as before.
	if c := r.m.Satisfy(mustSpec(t, jobJSON(1, 60, "hostname"))); len(c) != 1 || !c[0].Feasible {
		t.Fatalf("a job with no requirements: %+v", c)
	}

	// The file is taken away, and the site no longer claims the software.
	if err := os.Remove(filepath.Join(siteagent.SubsystemsDir(r.dir), "software.json")); err != nil {
		t.Fatal(err)
	}
	r.advance(time.Second)
	r.pull()
	if ok, missing := can(); ok || len(missing) != 1 || missing[0] != "software" {
		t.Fatalf("the site no longer reports software: %v, missing %v", ok, missing)
	}
}

// The files may be there before the agent first reports: the first heartbeat
// carries the resources and the software together.
func TestSoftwareThatIsThereWhenTheAgentStarts(t *testing.T) {
	r := newRig(t)
	softwareFile(t, r.dir, map[string][]string{"lammps": {"kokkos"}})
	r.pull()
	ranked, trace := r.m.SatisfyWithTrace(mustSpec(t, []byte(wantsLammpsWithKokkos)))
	if len(ranked) != 1 || ranked[0].Cluster != "hazel" || len(trace.Rejected) != 0 {
		t.Fatalf("want hazel taken, got %+v and %+v", ranked, trace.Rejected)
	}
	if c := r.m.Satisfy(mustSpec(t, jobJSON(1, 60, "hostname"))); len(c) != 1 || !c[0].Feasible {
		t.Fatalf("a job with no requirements: %+v", c)
	}
}
