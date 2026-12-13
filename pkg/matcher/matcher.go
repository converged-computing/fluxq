// Package matcher is the boundary between the queue manager and Fluxion. It
// follows the resource model as GENERALIZED subsystems: every subsystem is a
// tree (containment, network, software, quantum, ...). Two independent axes:
//
//   - request set: every subsystem a job requests MUST satisfy for a cluster to
//     be a candidate (feasibility). This is a SATISFY traversal — side-effect
//     free — so Evaluate can fan out across the whole fleet in parallel and be
//     repeated freely (that is what /assess uses).
//   - countable vs descriptive: a subsystem is Descriptive=false (countable:
//     resources are consumed and must be scheduled/accounted, e.g. containment)
//     or Descriptive=true (satisfy-only: just confirm it exists, e.g. network).
//     Only countable subsystems are ALLOCATED, and only on the one cluster we
//     commit to, at dispatch time.
//
// Two implementations: SimMatcher (pure-Go traversal, runs anywhere) and
// FluxionMatcher (fluxion.go, //go:build fluxion; reapi bindings over the same
// JGF trees).
package matcher

import (
	"github.com/converged-computing/fluxq/pkg/graph"
	"github.com/converged-computing/fluxq/pkg/jobspec"
)

// Allocation is a successful countable-subsystem match: the selected cluster
// plus the specific containment vertices consumed (so Free releases exactly
// those). The cluster is the root of the allocated containment path.
type Allocation struct {
	ID        string
	ClusterID string
	VertexIDs []string
}

// Candidate is one cluster's evaluation of a job. Evaluate returns one per
// registered cluster (feasible or not) so the manager can tell "no clusters"
// from "clusters but none feasible" from "feasible but full". Score is filled
// in by the Scorer, not the matcher.
type Candidate struct {
	Cluster   string   `json:"cluster"`
	Feasible  bool     `json:"feasible"` // all requested subsystems satisfy AND containment can structurally hold the job
	FreeNow   bool     `json:"free_now"` // countable capacity is available to run right now (best guess; Allocate is authority)
	FreeNodes int      `json:"free_nodes"`
	Matched   []string `json:"matched,omitempty"` // requested subsystems that satisfied
	Missing   []string `json:"missing,omitempty"` // requested subsystems (or "containment") that did not
	// Owned: the control plane allocates this cluster's resources itself (an
	// allocation we hold, a cluster we provisioned), so FreeNow is exact. On a
	// cluster that is not owned, FreeNow only means "worth offering to".
	Owned bool `json:"owned,omitempty"`
	// Offline, when set, says why nothing can be sent to the cluster right
	// now (its agent missed its heartbeats, has not reported yet, ...). What
	// it last reported is not counted on: FreeNow is false and FreeNodes is 0
	// until it is heard from again. It can still be Feasible: the job could
	// run there once it is back.
	Offline string `json:"offline,omitempty"`
	// EstWaitS is how long the cluster itself says this job would wait in
	// its queue before starting, in seconds. Nil when it has not said: a
	// cluster with no agent, or an allocation, where FreeNow is exact.
	EstWaitS *int `json:"est_wait_s,omitempty"`
	// PricePerNodeHour is what the cluster itself says one of its nodes
	// costs for an hour. Nil when it has not said.
	PricePerNodeHour *float64 `json:"price_per_node_hour,omitempty"`
	// Trust and ExpectedWaitS are the control plane's own, from what it has
	// seen the cluster do with work it took (agentlink.Trust). Trust is the
	// chance a job the cluster takes starts there. ExpectedWaitS is its wait
	// estimate corrected by how its estimates have turned out, plus the time
	// a job should expect to lose to work handed back. Nil where no record is
	// kept.
	Trust         *float64 `json:"trust,omitempty"`
	ExpectedWaitS *int     `json:"expected_wait_s,omitempty"`
	Score         float64  `json:"score"`
}

// WaitS is how long the job is expected to wait at the cluster, in seconds:
// the control plane's own expectation where it has one, otherwise what the
// cluster said.
func (c Candidate) WaitS() (int, bool) {
	if c.ExpectedWaitS != nil {
		return *c.ExpectedWaitS, true
	}
	if c.EstWaitS != nil {
		return *c.EstWaitS, true
	}
	return 0, false
}

// The match seam is split along the line between what the control plane can
// only REACH and what it OWNS.
//
//   - Evaluator: "where could this job run?" Feasibility over everything
//     reachable. It holds no job state, so it works for resources somebody
//     else schedules: a shared site queue, a cloud catalog.
//   - Allocator: "put this job exactly here." Exact, stateful placement. It is
//     only ever asked about clusters the control plane owns (an allocation, a
//     provisioned cluster), because only there is its ledger the truth.
//   - Membership: clusters and subsystem graphs come and go at runtime.
//
// An engine may do one job or both. Compose builds a Matcher from a
// feasibility engine and a placement engine, so each can be swapped and
// compared on its own (sim, Fluxion, foldmatch, matchbox).

// Evaluator runs satisfy-only across every cluster and reports per-cluster
// feasibility and capacity facts. It allocates NOTHING, so it is safe to call
// for /satisfy and on every schedule tick.
type Evaluator interface {
	Evaluate(js jobspec.Jobspec) []Candidate
}

// Allocator commits countable resources on one chosen cluster.
type Allocator interface {
	// Allocate: allocated=false with err=nil means "no room on that cluster
	// right now" (the job stays queued / the manager tries the next
	// candidate). err is reserved for genuine matcher/transport failures.
	Allocate(js jobspec.Jobspec, clusterID string) (alloc Allocation, allocated bool, err error)
	// Free releases a countable allocation.
	Free(allocID string) error
}

// Membership manages the fleet at runtime.
type Membership interface {
	// AddCluster / RemoveCluster: a cluster registers with its containment
	// subsystem, or empty and has subsystems attached after.
	AddCluster(cg graph.ClusterGraph) error
	RemoveCluster(id string) error
	// AddSubsystem / RemoveSubsystem attach a named subsystem tree to an
	// existing cluster. descriptive=true means satisfy-only (never allocated).
	AddSubsystem(clusterID, name string, g *graph.JGF, descriptive bool) error
	RemoveSubsystem(clusterID, name string) error
}

// Matcher is the whole seam, which is what the manager holds.
type Matcher interface {
	Evaluator
	Allocator
	Membership
}

// Feasibility is an engine for the reachable layer.
type Feasibility interface {
	Evaluator
	Membership
}

// Placement is an engine for the owned layer.
type Placement interface {
	Allocator
	Membership
}

// Prober is an OPTIONAL Placement capability: say whether a job would fit on
// an owned cluster right now, without taking anything. Compose uses it to
// fill a candidate's FreeNow/FreeNodes from the engine that actually holds
// the allocations.
type Prober interface {
	Probe(js jobspec.Jobspec, clusterID string) (freeNow bool, freeNodes int)
}
