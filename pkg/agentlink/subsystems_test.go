package agentlink

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/converged-computing/fluxq/pkg/graph"
	"github.com/converged-computing/fluxq/pkg/protocol"
)

// described records the subsystems the link hands the fleet.
type described struct {
	set     map[string]int // name -> vertices of its last graph
	dropped []string
	sets    int
}

func describedBy(l *Link) *described {
	d := &described{set: map[string]int{}}
	l.Hooks.SetSubsystem = func(a Agent, name string, g *graph.JGF) error {
		d.set[name] = len(g.Graph.Nodes)
		d.sets++
		return nil
	}
	l.Hooks.DropSubsystem = func(a Agent, name string) {
		delete(d.set, name)
		d.dropped = append(d.dropped, name)
	}
	return d
}

// subsystem is a small graph of the given types under a root, as a heartbeat
// carries it.
func subsystem(name string, types ...string) protocol.Subsystem {
	g := graph.JGF{}
	for i, kind := range append([]string{"cluster"}, types...) {
		id := fmt.Sprint(i)
		g.Graph.Nodes = append(g.Graph.Nodes, graph.Vertex{ID: id, Metadata: graph.VertexMeta{Type: kind, Basename: kind, Name: kind + id}})
		if i > 0 {
			g.Graph.Edges = append(g.Graph.Edges, graph.Edge{Source: "0", Target: id, Metadata: graph.EdgeMeta{Subsystem: "containment", Name: "contains"}})
		}
	}
	return packed(name, &g)
}

func packed(name string, g *graph.JGF) protocol.Subsystem {
	raw, _ := json.Marshal(g)
	sum := sha256.Sum256(raw)
	return protocol.Subsystem{Name: name, Hash: hex.EncodeToString(sum[:]), Graph: raw}
}

func hashOnly(s protocol.Subsystem) protocol.Subsystem { s.Graph = nil; return s }

// A site describes itself with graphs beyond its resources. Each is taken
// whole once and by hash after that, replaced when it changes, and dropped
// when the site no longer lists it.
func TestASiteDescribesItselfWithSubsystems(t *testing.T) {
	c := &clock{time.Now()}
	l := New(NewMemory(), Config{HeartbeatInterval: 10 * time.Second})
	l.Now = c.now
	hooked(l)
	d := describedBy(l)
	hazel := join(t, l, "hazel")
	report(t, l, c, hazel, "hazel", 2)

	software, network := subsystem("software", "lammps", "gromacs"), subsystem("network", "infiniband")
	send := func(subs ...protocol.Subsystem) protocol.Batch {
		t.Helper()
		out, err := l.Sync(hazel, beat(t, c, hazel, protocol.Heartbeat{Subsystems: subs}), 0)
		if err != nil {
			t.Fatal(err)
		}
		return out
	}
	out := send(software, network)
	if d.set["software"] != 3 || d.set["network"] != 2 || d.sets != 2 {
		t.Fatalf("both graphs must reach the fleet: %+v", d)
	}
	if out.SubsystemHashes["software"] != software.Hash || out.SubsystemHashes["network"] != network.Hash {
		t.Fatalf("the reply must say what is held: %v", out.SubsystemHashes)
	}
	// By hash, and even whole again, nothing is handed to the fleet twice.
	send(hashOnly(software), hashOnly(network))
	send(software, hashOnly(network))
	if d.sets != 2 || len(d.dropped) != 0 {
		t.Fatalf("an unchanged graph was handed over again or dropped: %+v", d)
	}
	// A change replaces it.
	changed := subsystem("software", "lammps", "gromacs", "amber")
	if out := send(changed, hashOnly(network)); d.set["software"] != 4 || out.SubsystemHashes["software"] != changed.Hash {
		t.Fatalf("a changed graph must replace the old one: %+v %v", d, out.SubsystemHashes)
	}
	// One the site no longer lists is dropped.
	if out := send(hashOnly(changed)); len(d.dropped) != 1 || d.dropped[0] != "network" || len(out.SubsystemHashes) != 1 {
		t.Fatalf("a subsystem that is not listed must be dropped: %+v %v", d, out.SubsystemHashes)
	}
	// A hash the control plane does not hold is not counted as held: the
	// reply leaves it out and the site sends the graph.
	if out := send(hashOnly(changed), hashOnly(network)); out.SubsystemHashes["network"] != "" || d.set["network"] != 0 {
		t.Fatalf("a hash alone must not stand for a graph that is not held: %+v %v", d, out.SubsystemHashes)
	}
	// The site's resources are untouched by all of it.
	if ok, why := l.Placeable("hazel"); !ok {
		t.Fatalf("hazel must still take work: %s", why)
	}
	// A revoked agent leaves nothing behind.
	if err := l.Revoke(hazel); err != nil {
		t.Fatal(err)
	}
	if len(l.subs) != 0 {
		t.Errorf("a revoked agent's subsystems are still tracked: %v", l.subs)
	}
}

// What a site says of itself is the site's to choose, so it is bounded and
// checked like its resources: a heartbeat that breaks a rule is refused
// whole, and nothing of it reaches the fleet.
func TestSubsystemsFromAnAgentAreChecked(t *testing.T) {
	c := &clock{time.Now()}
	l := New(NewMemory(), Config{HeartbeatInterval: 10 * time.Second})
	l.Now = c.now
	hooked(l)
	d := describedBy(l)
	hazel := join(t, l, "hazel")
	report(t, l, c, hazel, "hazel", 2)

	good := subsystem("software", "lammps")
	wrongHash := good
	wrongHash.Hash = strings.Repeat("0", 64)
	empty := packed("software", &graph.JGF{})
	escape := subsystem("software", "lammps\x1b[2J")
	var many []protocol.Subsystem
	for i := 0; i <= maxSubsystems; i++ {
		many = append(many, subsystem(fmt.Sprintf("s%d", i), "x"))
	}
	huge := protocol.Subsystem{Name: "software", Graph: []byte(`{"graph":{"nodes":[{"id":"0","metadata":{"type":"` + strings.Repeat("x", maxSubsystemBytes) + `"}}]}}`)}
	sum := sha256.Sum256(huge.Graph)
	huge.Hash = hex.EncodeToString(sum[:])

	for name, subs := range map[string][]protocol.Subsystem{
		"the resources' own name":    {subsystem("containment", "node")},
		"a name with an escape":      {subsystem("soft\x1bware", "lammps")},
		"an uppercase name":          {subsystem("Software", "lammps")},
		"no name":                    {subsystem("", "lammps")},
		"the same name twice":        {good, good},
		"a hash that is not its own": {wrongHash},
		"a graph with no vertices":   {empty},
		"text that cannot be shown":  {escape},
		"too many":                   many,
		"too large":                  {huge},
	} {
		if _, err := l.Sync(hazel, beat(t, c, hazel, protocol.Heartbeat{Subsystems: subs}), 0); err == nil {
			t.Errorf("%s: the heartbeat must be refused", name)
		}
	}
	if d.sets != 0 {
		t.Errorf("a refused subsystem reached the fleet: %+v", d)
	}
	if _, err := l.Sync(hazel, beat(t, c, hazel, protocol.Heartbeat{Subsystems: []protocol.Subsystem{good}}), 0); err != nil || d.set["software"] != 2 {
		t.Errorf("an ordinary one is still taken: %v %+v", err, d)
	}
}
