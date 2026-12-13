package agentlink

import (
	"github.com/converged-computing/fluxq/pkg/graph"
	"github.com/converged-computing/fluxq/pkg/jobspec"
	"github.com/converged-computing/fluxq/pkg/manager"
)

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
		return m.RegisterSubsystem(cluster, graph.ContainmentSubsystem, g, false)
	}
	m.AgentDriver = &Driver{Link: l}
	m.Placeable = l.Placeable
	m.Wait = func(cluster string, js jobspec.Jobspec) (int, bool) {
		return l.Wait(cluster, js.Nodes())
	}
	m.Price = l.Price
	m.Trust = func(cluster string, js jobspec.Jobspec) (float64, *int, bool) {
		s, ok := l.Standing(cluster, js.Nodes())
		return s.Trust, s.ExpectedWaitS, ok
	}
	m.CanRun = func(cluster string, js jobspec.Jobspec) (bool, string) {
		return l.CanRun(cluster, js.Duration())
	}
}
