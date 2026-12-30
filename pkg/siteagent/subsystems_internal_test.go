package siteagent

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/converged-computing/fluxq/pkg/graph"
	"github.com/converged-computing/fluxq/pkg/protocol"
)

// softwareJGF is a software graph as a site would write it: a root, a package
// manager under it, and under that each package with what it was built with.
func softwareJGF(packages map[string][]string) []byte {
	g := graph.JGF{}
	add := func(kind, parent string) string {
		id := fmt.Sprint(len(g.Graph.Nodes))
		g.Graph.Nodes = append(g.Graph.Nodes, graph.Vertex{ID: id, Metadata: graph.VertexMeta{Type: kind, Basename: kind, Name: kind + id, Size: 1, Rank: -1}})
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
	raw, _ := json.MarshalIndent(g, "", " ")
	return raw
}

func subsystemAgent(t *testing.T) (*Agent, *bytes.Buffer, func(name string, raw []byte)) {
	t.Helper()
	var out bytes.Buffer
	a := &Agent{Dir: t.TempDir(), Logger: log.New(&out, "", 0)}
	if err := os.MkdirAll(SubsystemsDir(a.Dir), 0o755); err != nil {
		t.Fatal(err)
	}
	stamp := time.Now()
	write := func(name string, raw []byte) {
		t.Helper()
		path := filepath.Join(SubsystemsDir(a.Dir), name)
		if err := os.WriteFile(path, raw, 0o644); err != nil {
			t.Fatal(err)
		}
		// A file's time is how a change is seen; make each write a new one.
		stamp = stamp.Add(time.Second)
		if err := os.Chtimes(path, stamp, stamp); err != nil {
			t.Fatal(err)
		}
	}
	return a, &out, write
}

// The agent reports the graphs in its directory: each whole once, then by
// hash until it changes, and no longer when the file is gone.
func TestSubsystemsAreReadFromTheAgentsDirectory(t *testing.T) {
	a, out, write := subsystemAgent(t)
	if got := a.subsystemReport(); len(got) != 0 {
		t.Fatalf("an empty directory reported %v", got)
	}
	write("software.json", softwareJGF(map[string][]string{"lammps": {"kokkos"}}))
	write("network.json", softwareJGF(nil))
	write("notes.txt", []byte("not a subsystem"))
	got := a.subsystemReport()
	if len(got) != 2 || got[0].Name != "network" || got[1].Name != "software" {
		t.Fatalf("want network and software, in order, got %+v", got)
	}
	for _, s := range got {
		if len(s.Graph) == 0 || s.Hash == "" {
			t.Errorf("%s: the first report carries the graph and its hash", s.Name)
		}
	}
	first := got[1].Hash

	// The control plane says what it holds; the graph is not sent again.
	a.subsystemsKnown = map[string]string{"software": first, "network": got[0].Hash}
	for _, s := range a.subsystemReport() {
		if len(s.Graph) != 0 || s.Hash == "" {
			t.Errorf("%s: a graph the control plane holds is reported by hash only", s.Name)
		}
	}
	// A control plane that started again holds nothing, and gets it whole.
	a.subsystemsKnown = nil
	if got := a.subsystemReport(); len(got[1].Graph) == 0 {
		t.Error("a graph the control plane does not hold must be sent")
	}

	// A change is a new hash and a new graph.
	a.subsystemsKnown = map[string]string{"software": first}
	write("software.json", softwareJGF(map[string][]string{"lammps": {"kokkos"}, "gromacs": nil}))
	got = a.subsystemReport()
	if got[1].Hash == first || len(got[1].Graph) == 0 {
		t.Error("a changed file must be read again and sent")
	}

	// A file that is gone is no longer reported.
	if err := os.Remove(filepath.Join(SubsystemsDir(a.Dir), "network.json")); err != nil {
		t.Fatal(err)
	}
	if got := a.subsystemReport(); len(got) != 1 || got[0].Name != "software" {
		t.Errorf("want software only, got %+v", got)
	}
	if !strings.Contains(out.String(), "network is gone") {
		t.Errorf("the log does not say the file went:\n%s", out.String())
	}
}

// A file that cannot be used is said once and never sent; what was read from
// it before stands until it is good again.
func TestASubsystemFileThatCannotBeUsed(t *testing.T) {
	a, out, write := subsystemAgent(t)
	good := softwareJGF(map[string][]string{"lammps": nil})
	write("software.json", good)
	before := a.subsystemReport()[0].Hash

	escape := softwareJGF(map[string][]string{"lammps\x1b[2J": nil})
	for name, raw := range map[string][]byte{
		"not JSON":               []byte("{half a file"),
		"not a graph":            []byte(`{"graph": {"nodes": []}}`),
		"text that is not shown": escape,
	} {
		out.Reset()
		write("software.json", raw)
		for i := 0; i < 3; i++ {
			got := a.subsystemReport()
			if len(got) != 1 || got[0].Hash != before {
				t.Fatalf("%s: what was read before must stand, got %+v", name, got)
			}
		}
		if n := strings.Count(out.String(), "software.json"); n != 1 {
			t.Errorf("%s: want one line in the log, got %d:\n%s", name, n, out.String())
		}
		if !strings.Contains(out.String(), "what was read before stands") {
			t.Errorf("%s: the log does not say the old graph stands:\n%s", name, out.String())
		}
	}
	// A file that was never good reports nothing.
	write("storage.json", []byte("nope"))
	if got := a.subsystemReport(); len(got) != 1 {
		t.Errorf("a file that was never a graph was reported: %+v", got)
	}
	// And a good file is taken again.
	write("software.json", softwareJGF(map[string][]string{"lammps": {"kokkos"}}))
	if got := a.subsystemReport(); got[0].Hash == before {
		t.Error("the file is good again and was not read")
	}
}

// Names a subsystem may not have, and more files than are kept, are left
// out and said once each.
func TestSubsystemFilesThatAreLeftOut(t *testing.T) {
	a, out, write := subsystemAgent(t)
	g := softwareJGF(nil)
	for _, name := range []string{"containment.json", "Software.json", "a b.json", ".hidden.json"} {
		write(name, g)
	}
	for i := 0; i < maxSubsystems+2; i++ {
		write(fmt.Sprintf("s%02d.json", i), g)
	}
	for i := 0; i < 2; i++ {
		got := a.subsystemReport()
		if len(got) != maxSubsystems {
			t.Fatalf("want %d subsystems, got %d", maxSubsystems, len(got))
		}
		for _, s := range got {
			if !strings.HasPrefix(s.Name, "s") {
				t.Errorf("%q must not be reported", s.Name)
			}
		}
	}
	log := out.String()
	for _, want := range []string{"containment.json is not reported", "Software.json is not reported", "s16.json is not reported", "s17.json is not reported"} {
		if strings.Count(log, want) != 1 {
			t.Errorf("want %q once in the log:\n%s", want, log)
		}
	}
	if strings.Contains(log, ".hidden") {
		t.Errorf("a hidden file (one being written) is not a subsystem and is not mentioned:\n%s", log)
	}
}

// A site with more to say than one request can carry says it over several
// heartbeats: each carries what fits, and at least one graph.
func TestLargeSubsystemsAreSentOverSeveralHeartbeats(t *testing.T) {
	a, _, write := subsystemAgent(t)
	// Four graphs of about 5 MiB each as sent: three fit in one heartbeat.
	big := map[string][]string{}
	for i := 0; i < 5000; i++ {
		big[fmt.Sprintf("package-%05d", i)] = []string{fmt.Sprintf("1.%d.0", i), "openmp", "mpi"}
	}
	raw := softwareJGF(big)
	for _, name := range []string{"a.json", "b.json", "c.json", "d.json"} {
		write(name, raw)
	}
	whole := func(report []protocol.Subsystem) (names []string) {
		for _, s := range report {
			if len(s.Graph) > 0 {
				names = append(names, s.Name)
			}
		}
		return names
	}
	first := a.subsystemReport()
	if len(first) != 4 {
		t.Fatalf("all four are listed in every heartbeat, got %d", len(first))
	}
	if got := whole(first); len(got) != 3 || got[0] != "a" || got[2] != "c" {
		t.Fatalf("the first heartbeat carries what fits: %v", got)
	}
	// The control plane now holds the three it was sent.
	a.subsystemsKnown = map[string]string{"a": first[0].Hash, "b": first[1].Hash, "c": first[2].Hash}
	if got := whole(a.subsystemReport()); len(got) != 1 || got[0] != "d" {
		t.Fatalf("the next carries the one left out: %v", got)
	}
	a.subsystemsKnown["d"] = first[3].Hash
	if got := whole(a.subsystemReport()); len(got) != 0 {
		t.Fatalf("and then none: %v", got)
	}
}
