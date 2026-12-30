package matcher

import (
	"encoding/json"
	"fmt"
	"slices"
	"sync"

	"github.com/converged-computing/fluxq/pkg/graph"
	"github.com/converged-computing/fluxq/pkg/jobspec"
)

// Compose builds a Matcher from a feasibility engine and a placement engine.
//
// Every cluster is given to the feasibility engine: it answers for the whole
// reachable fleet. Only OWNED clusters (those whose containment is reserved,
// graph.ClusterGraph.Reserves) are given to the placement engine, and only
// they are ever allocated from. A cluster that is not owned is placed on
// without an allocation: its own scheduler decides, and a ledger kept here
// would only drift from it.
//
// The two may be the same engine (pass it twice); it is then told about each
// cluster once.
func Compose(f Feasibility, p Placement) Matcher {
	same := false
	if fm, ok := f.(Matcher); ok {
		if pm, ok := p.(Matcher); ok {
			same = fm == pm
		}
	}
	return &composed{f: f, p: p, same: same, owned: map[string]bool{},
		remember: true, said: map[string]map[string]Candidate{}, graphs: map[string]uint64{}}
}

// Rememberer is what Compose returns besides a Matcher. Whether a cluster
// could run a job is a question about its graphs and the job's request, and
// the answer holds until one of that cluster's graphs changes, so it is kept
// and the graph is not asked the same thing twice: jobs that ask for the same
// resources share one answer. Remember(false) turns that off, for measuring
// what a search costs.
type Rememberer interface {
	Remember(on bool)
	// Asked is how many times the feasibility engine has been asked about a
	// cluster, and how many answers were given from memory instead.
	Asked() (asked, remembered int)
}

type composed struct {
	f    Feasibility
	p    Placement
	same bool

	mu     sync.Mutex
	owned  map[string]bool // cluster id -> allocated from here
	order  []string        // the clusters, in the order they were added
	shared int             // counter for placements that take nothing

	// What the feasibility engine said, cluster by cluster and request by
	// request (said), dropped for a cluster whenever one of its graphs
	// changes (graphs counts those changes, so an answer worked out across a
	// change is not kept).
	remember          bool
	said              map[string]map[string]Candidate
	graphs            map[string]uint64
	kept              int
	asked, remembered int
}

// maxKept bounds what is remembered. Past it everything is dropped and
// asked again as needed: simple, and a fleet's jobs come in few shapes.
const maxKept = 100000

func (c *composed) Remember(on bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.remember = on
	c.said, c.kept = map[string]map[string]Candidate{}, 0
}

func (c *composed) Asked() (int, int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.asked, c.remembered
}

// changed is called when a graph of the cluster may be different: what was
// said of it no longer holds.
func (c *composed) changed(id string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.graphs[id]++
	c.kept -= len(c.said[id])
	delete(c.said, id)
}

// request is what of a job a feasibility answer depends on: the resources
// it asks for, the subsystems it requires, and the two attributes a
// scheduler reads when matching (how long, and constraints on where). Two
// jobs alike in these get the same answer whatever they run. Empty when it
// cannot be written down: such a job is always asked about.
func request(js jobspec.Jobspec) string {
	k := struct {
		R []jobspec.Resource            `json:"r"`
		Q map[string][]jobspec.Resource `json:"q,omitempty"`
		D any                           `json:"d,omitempty"`
		C any                           `json:"c,omitempty"`
	}{R: js.Resources, Q: js.Requires}
	if js.Attributes != nil {
		k.D, k.C = js.Attributes.System["duration"], js.Attributes.System["constraints"]
	}
	b, err := json.Marshal(k)
	if err != nil {
		return ""
	}
	return string(b)
}

// feasibility is the feasibility engine's answer for the clusters named (nil:
// every cluster), in the order the clusters were added. A cluster it has
// answered for on the same request, with no graph of it changed since, is
// not asked again. The one answer that is never kept is "feasible" on a
// cluster this same engine allocates from: its free capacity comes with the
// answer and changes with every job placed.
func (c *composed) feasibility(js jobspec.Jobspec, clusters []string) []Candidate {
	key := request(js)
	want := among(clusters)
	c.mu.Lock()
	if !c.remember || key == "" {
		c.mu.Unlock()
		if clusters == nil {
			return c.f.Evaluate(js)
		}
		return EvaluateOn(c.f, js, clusters)
	}
	have := map[string]Candidate{}
	at := map[string]uint64{}
	var ask, in []string
	for _, id := range c.order {
		if want != nil && !want[id] {
			continue
		}
		in = append(in, id)
		if cand, ok := c.said[id][key]; ok {
			have[id] = cand
			c.remembered++
			continue
		}
		ask = append(ask, id)
		at[id] = c.graphs[id]
		c.asked++
	}
	c.mu.Unlock()

	fresh := EvaluateOn(c.f, js, ask)

	c.mu.Lock()
	for _, cand := range fresh {
		id := cand.Cluster
		have[id] = cand
		owned, known := c.owned[id]
		if !known || c.graphs[id] != at[id] || (cand.Feasible && owned && c.same) {
			continue
		}
		if c.kept >= maxKept {
			c.said, c.kept = map[string]map[string]Candidate{}, 0
		}
		if c.said[id] == nil {
			c.said[id] = map[string]Candidate{}
		}
		if _, there := c.said[id][key]; !there {
			c.kept++
		}
		c.said[id][key] = cand
	}
	c.mu.Unlock()

	out := make([]Candidate, 0, len(in))
	for _, id := range in {
		if cand, ok := have[id]; ok {
			// The caller gets its own copy: what is kept is not theirs to change.
			cand.Matched, cand.Missing = slices.Clone(cand.Matched), slices.Clone(cand.Missing)
			out = append(out, cand)
		}
	}
	return out
}

func (c *composed) isOwned(id string) (owned, known bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	owned, known = c.owned[id]
	return
}

func (c *composed) AddCluster(cg graph.ClusterGraph) error {
	if err := c.f.AddCluster(cg); err != nil {
		return err
	}
	owned := cg.Reserves()
	if owned && !c.same {
		if err := c.p.AddCluster(ownCopy(cg)); err != nil {
			_ = c.f.RemoveCluster(cg.ID)
			return err
		}
	}
	c.mu.Lock()
	was, known := c.owned[cg.ID]
	c.owned[cg.ID] = owned
	if !known {
		c.order = append(c.order, cg.ID)
	}
	c.mu.Unlock()
	c.changed(cg.ID)
	if known && was && !owned && !c.same {
		_ = c.p.RemoveCluster(cg.ID) // re-registered as shared
	}
	return nil
}

func (c *composed) RemoveCluster(id string) error {
	owned, _ := c.isOwned(id)
	c.mu.Lock()
	delete(c.owned, id)
	c.order = slices.DeleteFunc(c.order, func(o string) bool { return o == id })
	c.mu.Unlock()
	defer c.changed(id)
	if owned && !c.same {
		_ = c.p.RemoveCluster(id)
	}
	return c.f.RemoveCluster(id)
}

func (c *composed) AddSubsystem(clusterID, name string, g *graph.JGF, descriptive bool) error {
	defer c.changed(clusterID)
	if err := c.f.AddSubsystem(clusterID, name, g, descriptive); err != nil {
		return err
	}
	if owned, _ := c.isOwned(clusterID); owned && !c.same {
		return c.p.AddSubsystem(clusterID, name, g, descriptive)
	}
	return nil
}

func (c *composed) RemoveSubsystem(clusterID, name string) error {
	defer c.changed(clusterID)
	if owned, _ := c.isOwned(clusterID); owned && !c.same {
		_ = c.p.RemoveSubsystem(clusterID, name)
	}
	return c.f.RemoveSubsystem(clusterID, name)
}

// Evaluate asks the feasibility engine, then corrects the capacity facts with
// what only the placement engine knows: how full an owned cluster is. For a
// cluster that is not owned, "free now" is not ours to know, so a feasible one
// is reported as worth offering to.
func (c *composed) Evaluate(js jobspec.Jobspec) []Candidate {
	return c.corrected(js, c.feasibility(js, nil))
}

// EvaluateOn is Evaluate for the clusters named only: neither engine is
// asked about any other.
func (c *composed) EvaluateOn(js jobspec.Jobspec, clusters []string) []Candidate {
	if len(clusters) == 0 {
		return nil
	}
	return c.corrected(js, c.feasibility(js, clusters))
}

func (c *composed) corrected(js jobspec.Jobspec, cands []Candidate) []Candidate {
	prober, _ := c.p.(Prober)
	for i := range cands {
		if !cands[i].Feasible {
			cands[i].FreeNow = false
			continue
		}
		owned, _ := c.isOwned(cands[i].Cluster)
		cands[i].Owned = owned
		switch {
		case !owned:
			cands[i].FreeNow = true
		case prober != nil && !c.same:
			cands[i].FreeNow, cands[i].FreeNodes = prober.Probe(js, cands[i].Cluster)
		}
	}
	return cands
}

const sharedPrefix = "shared-"

func (c *composed) Allocate(js jobspec.Jobspec, clusterID string) (Allocation, bool, error) {
	owned, known := c.isOwned(clusterID)
	if !known {
		return Allocation{}, false, fmt.Errorf("cluster %q not registered", clusterID)
	}
	if !owned {
		c.mu.Lock()
		c.shared++
		id := fmt.Sprintf("%s%d", sharedPrefix, c.shared)
		c.mu.Unlock()
		return Allocation{ID: id, ClusterID: clusterID}, true, nil
	}
	return c.p.Allocate(js, clusterID)
}

func (c *composed) Free(allocID string) error {
	if len(allocID) > len(sharedPrefix) && allocID[:len(sharedPrefix)] == sharedPrefix {
		return nil // nothing was taken
	}
	return c.p.Free(allocID)
}

// ownCopy gives the second engine its own maps: each engine attaches and
// detaches subsystems on the cluster graph it was handed.
func ownCopy(cg graph.ClusterGraph) graph.ClusterGraph {
	out := cg
	out.Subsystems = make(map[string]*graph.JGF, len(cg.Subsystems))
	for k, v := range cg.Subsystems {
		out.Subsystems[k] = v
	}
	if cg.Descriptive != nil {
		out.Descriptive = make(map[string]bool, len(cg.Descriptive))
		for k, v := range cg.Descriptive {
			out.Descriptive[k] = v
		}
	}
	return out
}
