package manager

import (
	"context"
	"encoding/json"

	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/converged-computing/fluxq/pkg/hold"
	"github.com/converged-computing/fluxq/pkg/hold/holdv1"
	"github.com/converged-computing/fluxq/pkg/identity"
	"github.com/converged-computing/fluxq/pkg/matcher"
	"github.com/converged-computing/fluxq/pkg/queue"
)

// theHold is what decides which submitted jobs are let go this pass: Hold
// when one is set, otherwise the Policy, as an ordering of every job.
func (m *Manager) theHold() hold.Hold {
	h := m.holdSet()
	switch {
	case h != nil:
		return h
	case m.Policy != nil:
		return hold.Ordered{Label: m.Policy.Name(), InOrder: m.Policy.HeadOfLineBlock()}
	}
	return hold.Backfill()
}

func (m *Manager) holdSet() hold.Hold {
	m.ruleMu.RLock()
	defer m.ruleMu.RUnlock()
	return m.Hold
}

// HoldName names what decides which waiting jobs go.
func (m *Manager) HoldName() string { return m.theHold().Name() }

// SetHold changes what decides which waiting jobs are let go, while the
// control plane runs, and returns what did before (nil when none was set).
// Jobs already let go stay where they are. Like SetRule it is not written
// down: a restart goes back to what the control plane was started with.
func (m *Manager) SetHold(h hold.Hold) hold.Hold {
	m.ruleMu.Lock()
	was := m.Hold
	m.Hold = h
	m.ruleMu.Unlock()
	if m.Logger != nil {
		m.Logger.Printf("hold: now %s", h.Name())
	}
	return was
}

// decide puts this pass's question to the hold. A Policy is answered here,
// from the jobs already read: it only orders them.
func (m *Manager) decide(h hold.Hold, prov []queue.Job) (*holdv1.DecideResponse, error) {
	if m.holdSet() == nil && m.Policy != nil {
		resp := &holdv1.DecideResponse{InOrder: m.Policy.HeadOfLineBlock()}
		for _, j := range m.Policy.Order(prov) {
			resp.Releases = append(resp.Releases, &holdv1.Release{Job: j.ID})
		}
		return resp, nil
	}
	return h.Decide(context.Background(), m.holdRequest(prov, h.NeedsOffers()))
}

// JobUser is who a job is charged to: the key that signed it, or what an
// unsigned job says of itself (which nothing vouches for).
func JobUser(j queue.Job) string {
	if j.Signed != nil {
		var st identity.Statement
		if json.Unmarshal(j.Signed.Payload, &st) == nil && st.Principal != "" {
			return st.Principal
		}
	}
	return j.Spec.Account()
}

// holdRequest is the question put to the Hold: the submitted jobs, what each
// user may still spend, and (when asked for) what each site that could be
// sent a job now offers it.
func (m *Manager) holdRequest(prov []queue.Job, withOffers bool) *holdv1.DecideRequest {
	now := m.now()
	req := &holdv1.DecideRequest{Now: timestamppb.New(now)}
	users := map[string]bool{}
	for _, j := range prov {
		h := &holdv1.Held{
			Job: j.ID, User: JobUser(j), Submitted: timestamppb.New(j.SubmittedAt),
			Nodes:        int32(min(max(j.Spec.Nodes(), 1), 1<<30)),
			ExpectedRunS: int64(j.Spec.Duration().Seconds()),
			Attempts:     int32(min(j.Reschedules+j.Deferrals, 1<<30)),
		}
		if limits, weights, extras := j.Spec.HoldTerms(); limits != nil || weights != nil || extras != nil {
			h.Terms = &holdv1.Terms{Limits: limits, Weights: weights}
			for name, v := range extras {
				// What does not fit the wire form is left out, not guessed at.
				if st, err := structpb.NewStruct(v); err == nil {
					if h.Terms.Extras == nil {
						h.Terms.Extras = map[string]*structpb.Struct{}
					}
					h.Terms.Extras[name] = st
				}
			}
		}
		req.Held = append(req.Held, h)
		if m.Ledger != nil && !users[h.User] {
			users[h.User] = true
			if left, limited := m.Ledger.Remaining(h.User); limited {
				req.Accounts = append(req.Accounts, &holdv1.Account{User: h.User, Remaining: left})
			}
		}
		if !withOffers {
			continue
		}
		hours := j.Spec.Duration().Hours()
		if hours <= 0 {
			hours = 1 // as score.Cost prices it
		}
		// Only the clusters the job may be sent to now are asked about.
		for _, c := range notHadFirst(j, feasibleOnly(m.evaluateOn(j.Spec, m.where(j).open))) {
			o := &holdv1.Offer{Job: j.ID, Site: c.Cluster, FreeNow: c.FreeNow, Metrics: map[string]float64{},
				FreeNodes: int32(min(max(c.FreeNodes, 0), 1<<30)), Owned: c.Owned}
			if c.PricePerNodeHour != nil {
				o.Metrics[hold.Price] = *c.PricePerNodeHour * float64(h.Nodes) * hours
			}
			if w, known := c.WaitS(); known {
				o.Metrics[hold.WaitS] = float64(w)
			}
			req.Offers = append(req.Offers, o)
		}
	}
	return req
}

// only keeps the candidates on the sites a release named.
func only(cands []matcher.Candidate, sites []string) []matcher.Candidate {
	out := cands[:0:0]
	for _, c := range cands {
		if contains(sites, c.Cluster) {
			out = append(out, c)
		}
	}
	return out
}
