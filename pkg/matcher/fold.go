package matcher

import (
	"encoding/json"
	"fmt"
	"os"
	"sort"
	"sync"

	"github.com/converged-computing/foldmatch/pkg/fold"

	"github.com/converged-computing/fluxq/pkg/graph"
	"github.com/converged-computing/fluxq/pkg/jobspec"
)

// FoldMatcher matches with foldmatch: each cluster's containment graph is
// folded (identical subtrees are stored once) and requests are matched and
// allocated on the folded form, by Fluxion's rules. It is pure Go, so it runs
// where the flux-sched toolchain is not installed.
//
// It is a whole Matcher (feasibility and placement) and a Prober.
//
// Subsystems are foldmatch's: a `requires` section is a pattern asked of the
// subsystem's own graph. A subsystem that shares no vertex with containment
// describes the cluster as a whole, which is what fluxq has always meant. One
// that does share vertices (a package that points at the nodes it is on)
// narrows the match to those vertices, which the sim cannot do.
type FoldMatcher struct {
	mu       sync.Mutex
	clusters map[string]*foldCluster
	order    []string
	live     map[string]foldAlloc
	next     int64
}

type foldCluster struct {
	cg graph.ClusterGraph
	g  *fold.Graph // nil until the cluster has a containment graph
}

type foldAlloc struct {
	cluster string
	id      int64
	js      jobspec.Jobspec
	held    bool // false: nothing was taken (a shared cluster, or lost in a rebuild)
}

func NewFold(fleet *graph.Fleet) (*FoldMatcher, error) {
	m := &FoldMatcher{clusters: map[string]*foldCluster{}, live: map[string]foldAlloc{}}
	if fleet != nil {
		for _, c := range fleet.Clusters() {
			if err := m.AddCluster(c); err != nil {
				return nil, err
			}
		}
	}
	return m, nil
}

// probeID is the job id used for a look that is undone at once.
const probeID = int64(-1)

// ---- membership ----

func (m *FoldMatcher) AddCluster(cg graph.ClusterGraph) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	g, err := loadFold(cg)
	if err != nil {
		return fmt.Errorf("cluster %q: %w", cg.ID, err)
	}
	if _, ok := m.clusters[cg.ID]; !ok {
		m.order = append(m.order, cg.ID)
	}
	m.clusters[cg.ID] = &foldCluster{cg: cg, g: g}
	m.replay(cg.ID)
	return nil
}

func (m *FoldMatcher) RemoveCluster(id string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.clusters, id)
	for i, c := range m.order {
		if c == id {
			m.order = append(m.order[:i], m.order[i+1:]...)
			break
		}
	}
	for allocID, a := range m.live {
		if a.cluster == id {
			delete(m.live, allocID)
		}
	}
	return nil
}

func (m *FoldMatcher) AddSubsystem(clusterID, name string, g *graph.JGF, descriptive bool) error {
	return m.change(clusterID, func(cg *graph.ClusterGraph) error {
		cg.AttachSubsystem(name, g, descriptive)
		return nil
	})
}

func (m *FoldMatcher) RemoveSubsystem(clusterID, name string) error {
	return m.change(clusterID, func(cg *graph.ClusterGraph) error {
		if !cg.DetachSubsystem(name) {
			return fmt.Errorf("subsystem %q not found on %q", name, clusterID)
		}
		return nil
	})
}

// change edits a cluster's graphs. foldmatch takes no change to a graph that
// holds jobs, so the cluster is folded again and what it held is put back.
func (m *FoldMatcher) change(clusterID string, edit func(*graph.ClusterGraph) error) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	c, ok := m.clusters[clusterID]
	if !ok {
		return fmt.Errorf("cluster %q not registered", clusterID)
	}
	cg := c.cg
	if err := edit(&cg); err != nil {
		return err
	}
	g, err := loadFold(cg)
	if err != nil {
		return fmt.Errorf("cluster %q: %w", clusterID, err)
	}
	m.clusters[clusterID] = &foldCluster{cg: cg, g: g}
	m.replay(clusterID)
	return nil
}

// replay gives every live allocation of a cluster its resources again on a
// freshly folded graph, oldest first. One that no longer fits (the cluster
// shrank) keeps its id and holds nothing.
func (m *FoldMatcher) replay(clusterID string) {
	c := m.clusters[clusterID]
	var ids []string
	for allocID, a := range m.live {
		if a.cluster == clusterID && a.held {
			ids = append(ids, allocID)
		}
	}
	sort.Slice(ids, func(i, j int) bool { return m.live[ids[i]].id < m.live[ids[j]].id })
	for _, allocID := range ids {
		a := m.live[allocID]
		a.held = c.g != nil && c.cg.Reserves() && c.place(a.id, a.js)
		m.live[allocID] = a
	}
}

// loadFold folds a cluster's containment graph and attaches its subsystems.
// foldmatch reads graphs from files, so each is written to a temporary file
// for the length of the load.
func loadFold(cg graph.ClusterGraph) (*fold.Graph, error) {
	if cg.Containment() == nil {
		return nil, nil
	}
	dir, err := os.MkdirTemp("", "fluxq-fold-")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(dir)
	write := func(name string, j *graph.JGF) (string, error) {
		text, err := j.JSON()
		if err != nil {
			return "", err
		}
		path := dir + "/" + name + ".json"
		return path, os.WriteFile(path, []byte(text), 0o600)
	}
	path, err := write("0", cg.Containment())
	if err != nil {
		return nil, err
	}
	g, _, err := fold.LoadJGF(path)
	if err != nil {
		return nil, err
	}
	names := make([]string, 0, len(cg.Subsystems))
	for name, j := range cg.Subsystems {
		if name != graph.ContainmentSubsystem && j != nil {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	for i, name := range names {
		path, err := write(fmt.Sprint(i+1), cg.Subsystems[name])
		if err != nil {
			return nil, err
		}
		if err := g.AddSubsystem(name, path); err != nil {
			return nil, fmt.Errorf("subsystem %q: %w", name, err)
		}
	}
	return g, nil
}

// ---- requests ----

// pattern turns one fluxq requires entry into a foldmatch pattern. fluxq
// matches an entry by type OR by name ("lammps" finds a vertex of type lammps,
// or a vertex of type software named lammps); foldmatch matches type and name
// separately, so the entry is resolved against the subsystem's graph here.
func pattern(j *graph.JGF, r jobspec.Resource) fold.Pattern {
	p := fold.Pattern{Type: r.Type}
	typed := j.FindExported(func(v graph.Vertex) bool { return v.Metadata.Type == r.Type })
	if typed == nil {
		if named := j.FindExported(func(v graph.Vertex) bool { return v.Metadata.Name == r.Type }); named != nil {
			p.Type, p.Name = named.Metadata.Type, named.Metadata.Name
		}
	}
	for _, w := range r.With {
		p.With = append(p.With, pattern(j, w))
	}
	return p
}

// requests builds the foldmatch requests a job stands for on one cluster: one
// per way of choosing among its `anyof` alternatives. The job is met when any
// of them is. only limits `requires` to the named subsystems (nil: all).
func (c *foldCluster) requests(js jobspec.Jobspec, only map[string]bool) ([]*fold.Request, error) {
	text, err := js.ToFluxSpec()
	if err != nil {
		return nil, err
	}
	var doc map[string]any
	if err := json.Unmarshal([]byte(text), &doc); err != nil {
		return nil, err
	}
	// The cross product of every subsystem's alternatives.
	combos := []map[string][]fold.Pattern{{}}
	subs := make([]string, 0, len(js.Requires))
	for sub := range js.Requires {
		if only == nil || only[sub] {
			subs = append(subs, sub)
		}
	}
	sort.Strings(subs)
	for _, sub := range subs {
		j := c.cg.Subsystems[sub]
		if j == nil {
			return nil, fmt.Errorf("no subsystem %q", sub)
		}
		var next []map[string][]fold.Pattern
		for _, alt := range jobspec.ExpandSection(js.Requires[sub]) {
			patterns := make([]fold.Pattern, 0, len(alt))
			for _, r := range alt {
				patterns = append(patterns, pattern(j, r))
			}
			for _, base := range combos {
				row := map[string][]fold.Pattern{sub: patterns}
				for k, v := range base {
					row[k] = v
				}
				next = append(next, row)
			}
		}
		combos = next
	}
	var out []*fold.Request
	for _, combo := range combos {
		delete(doc, "requires")
		if len(combo) > 0 {
			doc["requires"] = combo
		}
		blob, err := json.Marshal(doc)
		if err != nil {
			return nil, err
		}
		req, err := c.g.ParseJobspec(blob)
		if err != nil {
			return nil, err
		}
		// The control plane frees an allocation when the job ends; the
		// matcher does not run a clock of its own.
		req.Duration = 0
		for _, other := range req.Else {
			other.Duration = 0
		}
		out = append(out, req)
	}
	return out, nil
}

func (c *foldCluster) satisfiable(js jobspec.Jobspec, only map[string]bool) bool {
	reqs, err := c.requests(js, only)
	if err != nil {
		return false
	}
	for _, req := range reqs {
		if c.g.Satisfiable(req) {
			return true
		}
	}
	return false
}

// place allocates the job under id, trying each alternative in order.
func (c *foldCluster) place(id int64, js jobspec.Jobspec) bool {
	reqs, err := c.requests(js, nil)
	if err != nil {
		return false
	}
	for _, req := range reqs {
		if c.g.Allocate(id, req, 0) {
			return true
		}
	}
	return false
}

// fits reports whether the job would fit now, taking nothing.
func (c *foldCluster) fits(js jobspec.Jobspec) bool {
	if !c.place(probeID, js) {
		return false
	}
	c.g.Cancel(probeID)
	return true
}

// one is the smallest containment request: the subsystems are judged with it,
// apart from the size of the job.
var one = jobspec.Jobspec{Version: 1, Resources: jobspec.Containment(1, 1, 0, 0)}

// ---- the seam ----

func (m *FoldMatcher) Evaluate(js jobspec.Jobspec) []Candidate { return m.evaluate(js, nil) }

// EvaluateOn is Evaluate for the clusters named only.
func (m *FoldMatcher) EvaluateOn(js jobspec.Jobspec, clusters []string) []Candidate {
	return m.evaluate(js, among(clusters))
}

func (m *FoldMatcher) evaluate(js jobspec.Jobspec, want map[string]bool) []Candidate {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]Candidate, 0, len(m.order))
	bare := js
	bare.Requires = nil
	for _, id := range m.order {
		if want != nil && !want[id] {
			continue
		}
		c := m.clusters[id]
		cand := Candidate{Cluster: id}
		if c.g == nil {
			cand.Missing = append(cand.Missing, graph.ContainmentSubsystem)
			out = append(out, cand)
			continue
		}
		subsOK := true
		for sub := range js.Requires {
			probe := one
			probe.Requires = js.Requires
			if c.satisfiable(probe, map[string]bool{sub: true}) {
				cand.Matched = append(cand.Matched, sub)
			} else {
				cand.Missing = append(cand.Missing, sub)
				subsOK = false
			}
		}
		sort.Strings(cand.Matched)
		sort.Strings(cand.Missing)
		// Structure alone, and then everything together: nodes that are big
		// enough may not be the nodes the subsystems allow.
		cand.Feasible = subsOK && c.satisfiable(bare, nil) && (len(js.Requires) == 0 || c.satisfiable(js, nil))
		if subsOK && !cand.Feasible {
			cand.Missing = append(cand.Missing, graph.ContainmentSubsystem)
		}
		if cand.Feasible {
			cand.FreeNow, cand.FreeNodes = c.free(js)
		}
		out = append(out, cand)
	}
	return out
}

// free reports whether the job fits now and how many nodes of its shape do. A
// cluster that is not allocated from always has room as far as we know.
func (c *foldCluster) free(js jobspec.Jobspec) (bool, int) {
	if !c.fits(js) {
		// Fewer than asked for are free. Find how many, by halving.
		lo, hi := 0, js.Nodes()-1
		for lo < hi {
			mid := (lo + hi + 1) / 2
			if c.fits(resized(js, mid)) {
				lo = mid
			} else {
				hi = mid - 1
			}
		}
		return false, lo
	}
	// At least what was asked for. Grow until it stops fitting.
	n := js.Nodes()
	for step := n; step > 0; {
		if c.fits(resized(js, n+step)) {
			n += step
			step *= 2
		} else {
			step /= 2
		}
	}
	return true, n
}

// resized is the job's per-node shape over another number of nodes.
func resized(js jobspec.Jobspec, nodes int) jobspec.Jobspec {
	out := js
	out.Resources = jobspec.Containment(nodes, js.CoresPerNode(), js.GPUsPerNode(), js.MemGBPerNode())
	return out
}

func (m *FoldMatcher) Probe(js jobspec.Jobspec, clusterID string) (bool, int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	c, ok := m.clusters[clusterID]
	if !ok || c.g == nil {
		return false, 0
	}
	return c.free(js)
}

func (m *FoldMatcher) Allocate(js jobspec.Jobspec, clusterID string) (Allocation, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	c, ok := m.clusters[clusterID]
	if !ok {
		return Allocation{}, false, fmt.Errorf("cluster %q not registered", clusterID)
	}
	m.next++
	rec := foldAlloc{cluster: clusterID, id: m.next, js: js}
	allocID := fmt.Sprintf("fold-%d", rec.id)
	// Something else schedules these resources: place, and record nothing.
	if c.cg.Reserves() {
		if c.g == nil || !c.place(rec.id, js) {
			return Allocation{}, false, nil
		}
		rec.held = true
	}
	m.live[allocID] = rec
	return Allocation{ID: allocID, ClusterID: clusterID}, true, nil
}

func (m *FoldMatcher) Free(allocID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	rec, ok := m.live[allocID]
	if !ok {
		return nil
	}
	delete(m.live, allocID)
	if c := m.clusters[rec.cluster]; rec.held && c != nil && c.g != nil {
		c.g.Cancel(rec.id)
	}
	return nil
}
