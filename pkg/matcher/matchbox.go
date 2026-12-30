package matcher

import (
	"fmt"
	"sort"
	"strings"
	"sync"

	mbgraph "github.com/converged-computing/matchbox/pkg/graph"
	"github.com/converged-computing/matchbox/pkg/match"
	"github.com/converged-computing/matchbox/pkg/shapes"

	"github.com/converged-computing/fluxq/pkg/graph"
	"github.com/converged-computing/fluxq/pkg/jobspec"
)

// MatchboxFeasibility answers "which clusters could run this?" with matchbox.
// It is a Feasibility engine only: it keeps no allocations, so it is the right
// tool for resources we can reach and do not schedule, and for a large
// catalog where most of the fleet is the same few node shapes.
//
// Every distinct node shape of every cluster becomes one matchbox instance. A
// job's per-node request is matched against all of them at once (matchbox's
// quotient matcher decides each distinct shape once, however many clusters
// have it), and a cluster is feasible when the nodes of its matching shapes
// number at least what the job asks for.
//
// matchbox matches what a node holds. It has nothing to say about `requires`
// (software, network), so those go through the same subsystem gate the sim
// uses.
type MatchboxFeasibility struct {
	mu        sync.Mutex
	algorithm string
	clusters  map[string]graph.ClusterGraph
	order     []string

	// Built from clusters, and rebuilt when they change.
	stale     bool
	matcher   match.Matcher
	instances []*mbgraph.Instance
	owner     []string // instance -> cluster
	nodes     []int    // instance -> nodes of that shape in the cluster
}

// MatchboxAlgorithms lists the matchbox matchers that can be asked for.
func MatchboxAlgorithms() []string {
	out := make([]string, 0, len(match.Builders))
	for name := range match.Builders {
		out = append(out, name)
	}
	sort.Strings(out)
	return out
}

// NewMatchbox builds the engine. algorithm names a matchbox matcher
// ("quotient" when empty; see MatchboxAlgorithms).
func NewMatchbox(fleet *graph.Fleet, algorithm string) (*MatchboxFeasibility, error) {
	if algorithm == "" {
		algorithm = "quotient"
	}
	if _, ok := match.Builders[algorithm]; !ok {
		return nil, fmt.Errorf("matchbox has no matcher %q (it has %s)", algorithm, strings.Join(MatchboxAlgorithms(), ", "))
	}
	m := &MatchboxFeasibility{algorithm: algorithm, clusters: map[string]graph.ClusterGraph{}, stale: true}
	if fleet != nil {
		for _, c := range fleet.Clusters() {
			_ = m.AddCluster(c)
		}
	}
	return m, nil
}

func (m *MatchboxFeasibility) AddCluster(cg graph.ClusterGraph) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.clusters[cg.ID]; !ok {
		m.order = append(m.order, cg.ID)
	}
	m.clusters[cg.ID] = cg
	m.stale = true
	return nil
}

func (m *MatchboxFeasibility) RemoveCluster(id string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.clusters, id)
	for i, c := range m.order {
		if c == id {
			m.order = append(m.order[:i], m.order[i+1:]...)
			break
		}
	}
	m.stale = true
	return nil
}

func (m *MatchboxFeasibility) AddSubsystem(clusterID, name string, g *graph.JGF, descriptive bool) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	cg, ok := m.clusters[clusterID]
	if !ok {
		return fmt.Errorf("cluster %q not registered", clusterID)
	}
	cg.AttachSubsystem(name, g, descriptive)
	m.clusters[clusterID] = cg
	m.stale = m.stale || name == graph.ContainmentSubsystem
	return nil
}

func (m *MatchboxFeasibility) RemoveSubsystem(clusterID, name string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	cg, ok := m.clusters[clusterID]
	if !ok {
		return fmt.Errorf("cluster %q not registered", clusterID)
	}
	if !cg.DetachSubsystem(name) {
		return fmt.Errorf("subsystem %q not found on %q", name, clusterID)
	}
	m.clusters[clusterID] = cg
	m.stale = m.stale || name == graph.ContainmentSubsystem
	return nil
}

// rebuild turns every cluster's nodes into matchbox instances, one per
// distinct (cores, gpus, memory) shape per cluster.
func (m *MatchboxFeasibility) rebuild() error {
	m.instances, m.owner, m.nodes = nil, nil, nil
	for _, id := range m.order {
		g := m.clusters[id].Containment()
		if g == nil {
			continue
		}
		at := map[[3]int]int{}
		for _, n := range g.VerticesOfTypeExported("node") {
			cores, gpus, mem := nodeCapacity(g, n.ID)
			shape := [3]int{cores, gpus, mem}
			if i, ok := at[shape]; ok {
				m.nodes[i]++
				continue
			}
			inst := &mbgraph.Instance{
				ID: fmt.Sprintf("%s/%dc-%dg-%dm", id, cores, gpus, mem), Cloud: id, Name: id,
				Cores: cores, Threads: cores, GPUs: gpus, MemoryMB: mem,
				GPUVendors: map[string]bool{},
			}
			for typ, size := range map[string]int{"core": cores, "gpu": gpus, "memory": mem} {
				if size > 0 {
					inst.Children = append(inst.Children, mbgraph.Resource{Type: typ, Size: size})
				}
			}
			sort.Slice(inst.Children, func(a, b int) bool { return inst.Children[a].Type < inst.Children[b].Type })
			at[shape] = len(m.instances)
			m.instances = append(m.instances, inst)
			m.owner = append(m.owner, id)
			m.nodes = append(m.nodes, 1)
		}
	}
	mm, err := match.Builders[m.algorithm](m.instances)
	if err != nil {
		return err
	}
	m.matcher, m.stale = mm, false
	return nil
}

// template is the job's per-node request in matchbox's canonical form. Memory
// is in the unit the cluster graphs use; the two sides only have to agree.
func template(js jobspec.Jobspec) *shapes.Template {
	var parts []string
	for _, r := range []struct {
		typ string
		n   int
	}{{"core", js.CoresPerNode()}, {"gpu", js.GPUsPerNode()}, {"memory", js.MemGBPerNode()}} {
		if r.n > 0 {
			parts = append(parts, fmt.Sprintf("%s[%d]", r.typ, r.n))
		}
	}
	shape := strings.Join(parts, ",")
	return &shapes.Template{ID: shape, NodeShape: shape, Multinode: js.Nodes() > 1}
}

func (m *MatchboxFeasibility) Evaluate(js jobspec.Jobspec) []Candidate {
	m.mu.Lock()
	defer m.mu.Unlock()
	fitting := map[string]int{} // cluster -> nodes that can hold the job's per-node request
	if m.stale {
		if err := m.rebuild(); err != nil {
			m.matcher = nil
		}
	}
	if m.matcher != nil {
		for _, i := range m.matcher.Match(template(js)) {
			fitting[m.owner[i]] += m.nodes[i]
		}
	}
	// The subsystem graphs of every cluster are asked at the same time
	// (together.go).
	subs := required(js)
	clusters := make([]graph.ClusterGraph, len(m.order))
	for i, id := range m.order {
		clusters[i] = m.clusters[id]
	}
	run := newTogether()
	ok := satisfyAll(run, clusters, js, subs)
	run.Wait()
	out := make([]Candidate, 0, len(m.order))
	for i, id := range m.order {
		c := Candidate{Cluster: id}
		subsOK := gate(&c, subs, ok[i])
		structOK := fitting[id] >= js.Nodes()
		if !structOK {
			c.Missing = append(c.Missing, graph.ContainmentSubsystem)
		}
		c.Feasible = subsOK && structOK
		// No allocations are kept here: this is capacity, not what is free.
		// Compose replaces both for clusters a placement engine allocates.
		c.FreeNodes = fitting[id]
		c.FreeNow = c.Feasible
		out = append(out, c)
	}
	return out
}
