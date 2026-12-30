// Package hold is where submitted jobs wait until something decides they may
// go to a site. The control plane (pkg/manager) keeps the jobs and knows the
// sites; each scheduling pass it puts one question to a Hold: given these
// jobs and what these sites offer, which go now, where, and for what charge.
//
// The question and the answer are defined in proto/fluxq/hold/v1/hold.proto,
// so a Hold can be one of the rules here, called in process, or a program in
// any language reached over gRPC (Dial, Serve). The rules here:
//
//	Ordered  every job, in the order they came or by size; the policies
//	         there were before
//	Bids     jobs carry what their user will pay; where there is not room
//	         for all, the higher bid goes first
package hold

import (
	"context"
	"fmt"
	"sort"
	"strings"

	"github.com/converged-computing/fluxq/pkg/hold/holdv1"
)

// Hold decides which held jobs are released. It keeps nothing between calls.
type Hold interface {
	Name() string
	// NeedsOffers says whether Decide reads what sites offer. Working the
	// offers out costs a look at every site for every held job, so a rule
	// that only orders jobs is not given them.
	NeedsOffers() bool
	Decide(ctx context.Context, req *holdv1.DecideRequest) (*holdv1.DecideResponse, error)
}

// Ordered releases every held job to any site: the control plane then
// places each as it always has. The order is the one they came in, or, with
// Before, jobs for which Before says so go ahead of others (two it does not
// tell apart stay in the order they came). InOrder makes it strict: a job
// that cannot be placed stops the ones behind it.
type Ordered struct {
	Label   string
	InOrder bool
	Before  func(a, b *holdv1.Held) bool
}

func (o Ordered) Name() string    { return o.Label }
func (Ordered) NeedsOffers() bool { return false }

func (o Ordered) Decide(_ context.Context, req *holdv1.DecideRequest) (*holdv1.DecideResponse, error) {
	held := req.GetHeld()
	if o.Before != nil {
		held = append([]*holdv1.Held(nil), held...)
		sort.SliceStable(held, func(i, k int) bool { return o.Before(held[i], held[k]) })
	}
	resp := &holdv1.DecideResponse{InOrder: o.InOrder}
	for _, h := range held {
		resp.Releases = append(resp.Releases, &holdv1.Release{Job: h.GetJob()})
	}
	return resp, nil
}

// FCFS is strict first come, first served, and Backfill lets a job that fits
// go ahead of one that does not. Smallest and Largest are Backfill with the
// job that asks for the fewest, or the most, nodes first.
func FCFS() Hold     { return Ordered{Label: "fcfs", InOrder: true} }
func Backfill() Hold { return Ordered{Label: "backfill"} }
func Smallest() Hold {
	return Ordered{Label: "smallest", Before: func(a, b *holdv1.Held) bool { return a.GetNodes() < b.GetNodes() }}
}
func Largest() Hold {
	return Ordered{Label: "largest", Before: func(a, b *holdv1.Held) bool { return a.GetNodes() > b.GetNodes() }}
}

// Names are the holds Named knows.
const Names = "backfill, fcfs, smallest, largest, bids or grpc:HOST:PORT"

// Named is the hold a name stands for: one of the rules here, or a Hold
// served elsewhere and reached at grpc:HOST:PORT. A remote one is an
// io.Closer, for whoever stops using it.
func Named(kind string) (Hold, error) {
	switch {
	case kind == "backfill":
		return Backfill(), nil
	case kind == "fcfs":
		return FCFS(), nil
	case kind == "smallest":
		return Smallest(), nil
	case kind == "largest":
		return Largest(), nil
	case kind == "bids":
		return Bids{}, nil
	case strings.HasPrefix(kind, "grpc:") && len(kind) > len("grpc:"):
		return Dial(strings.TrimPrefix(kind, "grpc:"), nil)
	}
	return nil, fmt.Errorf("hold %q (want %s)", kind, Names)
}
