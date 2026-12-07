package matcher

import (
	"fmt"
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
	return &composed{f: f, p: p, same: same, owned: map[string]bool{}}
}

type composed struct {
	f    Feasibility
	p    Placement
	same bool

	mu     sync.Mutex
	owned  map[string]bool // cluster id -> allocated from here
	shared int             // counter for placements that take nothing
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
	c.mu.Unlock()
	if known && was && !owned && !c.same {
		_ = c.p.RemoveCluster(cg.ID) // re-registered as shared
	}
	return nil
}

func (c *composed) RemoveCluster(id string) error {
	owned, _ := c.isOwned(id)
	c.mu.Lock()
	delete(c.owned, id)
	c.mu.Unlock()
	if owned && !c.same {
		_ = c.p.RemoveCluster(id)
	}
	return c.f.RemoveCluster(id)
}

func (c *composed) AddSubsystem(clusterID, name string, g *graph.JGF, descriptive bool) error {
	if err := c.f.AddSubsystem(clusterID, name, g, descriptive); err != nil {
		return err
	}
	if owned, _ := c.isOwned(clusterID); owned && !c.same {
		return c.p.AddSubsystem(clusterID, name, g, descriptive)
	}
	return nil
}

func (c *composed) RemoveSubsystem(clusterID, name string) error {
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
	cands := c.f.Evaluate(js)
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
