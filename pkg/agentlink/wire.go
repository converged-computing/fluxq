package agentlink

import (
	"github.com/converged-computing/fluxq/pkg/graph"
	"github.com/converged-computing/fluxq/pkg/jobspec"
	"github.com/converged-computing/fluxq/pkg/manager"
	"github.com/converged-computing/fluxq/pkg/matcher"
)

// allocationsAt is the fleet clusters that are allocations an agent holds at
// its site.
func allocationsAt(m *manager.Manager, a Agent) []string {
	var out []string
	for _, cg := range m.Fleet.Clusters() {
		if cg.Config[ConfigKey] == a.ID && cg.Config["site"] == a.Cluster && cg.ID != a.Cluster {
			out = append(out, cg.ID)
		}
	}
	return out
}

// Wire connects a link to a manager: agent clusters join and leave the fleet,
// heartbeats replace their resource graph, and the manager dispatches to them
// through the agent driver and stops placing on them when they go quiet.
func Wire(l *Link, m *manager.Manager) {
	l.Hooks = Hooks{
		ClusterExists: func(name string) bool { _, ok := m.Fleet.Get(name); return ok },
		AddCluster: func(a Agent) error {
			cfg := map[string]string{ConfigKey: a.ID}
			if !a.Owned {
				// A shared site queue is not ours to hand out: satisfy
				// against it, never reserve from it.
				cfg["reserve"] = "false"
			}
			return m.RegisterCluster(graph.ClusterGraph{ID: a.Cluster, Manager: graph.ManagerType(a.Manager),
				Handle: "agent://" + a.Cluster, Config: cfg,
				Subsystems: map[string]*graph.JGF{}, Descriptive: map[string]bool{}})
		},
		RemoveCluster: func(name string) { m.UnregisterCluster(name) },
		SetSlice: func(a Agent, g *graph.JGF) error {
			return m.RegisterSubsystem(a.Cluster, graph.ContainmentSubsystem, g, !a.Owned)
		},
		// What a site says of itself (software, network, ...) holds for the
		// allocations it has too: they are the same machines.
		SetSubsystem: func(a Agent, name string, g *graph.JGF) error {
			if err := m.RegisterSubsystem(a.Cluster, name, g, true); err != nil {
				return err
			}
			for _, cluster := range allocationsAt(m, a) {
				if err := m.RegisterSubsystem(cluster, name, g, true); err != nil {
					return err
				}
			}
			return nil
		},
		DropSubsystem: func(a Agent, name string) {
			for _, cluster := range append(allocationsAt(m, a), a.Cluster) {
				_ = m.UnregisterSubsystem(cluster, name)
			}
		},
	}
	// An allocation the agent holds is a cluster of its own, and ours: it
	// reserves (the default), so the matcher allocates from it exactly and
	// the scorer puts it ahead of anything shared. "site" names the agent's
	// own cluster, so a job signed for the site may run in it.
	l.Hooks.AddAllocation = func(a Agent, cluster, alloc string, g *graph.JGF) error {
		if _, ok := m.Fleet.Get(cluster); !ok {
			if err := m.RegisterCluster(graph.ClusterGraph{ID: cluster, Manager: graph.ManagerType(a.Manager),
				Handle:     "agent://" + cluster,
				Config:     map[string]string{ConfigKey: a.ID, "alloc": alloc, "site": a.Cluster},
				Subsystems: map[string]*graph.JGF{}, Descriptive: map[string]bool{}}); err != nil {
				return err
			}
		}
		if err := m.RegisterSubsystem(cluster, graph.ContainmentSubsystem, g, false); err != nil {
			return err
		}
		if site, ok := m.Fleet.Get(a.Cluster); ok {
			for name, sg := range site.Subsystems {
				if name != graph.ContainmentSubsystem && sg != nil && site.IsDescriptive(name) {
					if err := m.RegisterSubsystem(cluster, name, sg, true); err != nil {
						return err
					}
				}
			}
		}
		return nil
	}
	m.AgentDriver = &Driver{Link: l}
	m.Placeable = l.Placeable
	m.Wait = func(cluster string, js jobspec.Jobspec) (int, bool) {
		return l.WaitAsk(cluster, AskOf(js))
	}
	m.QueueWaits = func(cluster string, js jobspec.Jobspec) []matcher.QueueWait {
		return l.QueueWaits(cluster, AskOf(js))
	}
	m.Price = l.Price
	m.Trust = func(cluster string, js jobspec.Jobspec) (float64, *int, bool) {
		s, ok := l.StandingAsk(cluster, AskOf(js))
		return s.Trust, s.ExpectedWaitS, ok
	}
	m.Cap = l.Cap
	m.Learn = func(cluster string, js jobspec.Jobspec, ahead int) (manager.Seen, bool) {
		v, ok := l.LearnedAhead(cluster, AskOf(js), ahead)
		if !ok {
			return manager.Seen{}, false
		}
		out := manager.Seen{LearnedS: v.WaitS, Known: v.Known, Spread: v.Spread, SeenJobs: v.Seen,
			Out: v.Out, OutNodes: v.OutNodes, OpenS: v.OpenS}
		if s, ok := l.StandingAsk(cluster, AskOf(js)); ok {
			out.PenaltyS = s.PenaltyS
		}
		return out, true
	}
	m.CanRun = func(cluster string, js jobspec.Jobspec) (bool, string) {
		return l.CanRun(cluster, js.Duration())
	}
}
