package hold

import (
	"context"
	"fmt"
	"math"
	"sort"
	"time"

	"github.com/converged-computing/fluxq/pkg/hold/holdv1"
)

// The metrics every site's offer may carry (hold.proto, Offer.metrics).
const (
	Price = "price"
	WaitS = "wait_s"
)

// Bids lets jobs go by what their users said they are worth. A job goes only
// to a site that can start it now and is within its limits and its user's
// allowance. It otherwise stays held, so who goes first is decided here and
// not by the order of a site's queue.
//
// Three things are decided, and each can be replaced:
//
//	Rank    who is considered first
//	Choose  which of the sites with room a job takes
//	Charge  what a job that took contested room pays
//
// The pass that decides also finds who is competing. Jobs are taken in Rank
// order; each takes the site Choose picks among those it may go to that
// still have room. A job that finds none, where a site it may go to had the
// room before earlier jobs took it, was outbid there: it and the jobs that
// took that room are the ones that competed. A job nobody was outbid by pays
// the site's posted price, and one that took contested room pays Charge.
//
// Room. On a site whose nodes the control plane allocates itself, room is
// its free nodes, which the jobs let go in one pass share. A site that runs
// its own queue does not say what it has free; it says how long a job sent
// now would wait. It has room when that is within what the job's user said
// they accept (their limit on wait_s), or within StartWithin when they set
// none, and it is given one job a pass, because what it said is out of date once a job has
// been sent. A site that says neither is counted by its free nodes.
//
// Limits. A job moved off the site
// it would have chosen by an earlier one, onto another, is not counted as
// outbid. Within one pass a user's allowance is held against each of their
// jobs at its price limit, so a second job may wait a pass that the final
// charges would have let go.
type Bids struct {
	// Rank reports whether a is considered before b. Jobs it does not order
	// stay as they came. Default: ByRate.
	Rank func(a, b *Bidder) bool
	// Choose picks one of the offers a job may take, all with room now (at
	// least one). Default: LeastCost.
	Choose func(b *Bidder, open []*holdv1.Offer) *holdv1.Offer
	// Charge is what a job pays for room that the jobs in outbid wanted and
	// did not get (at least one, all ranked after it). It is kept between
	// the site's posted price and the most the job may be charged. Default:
	// HighestLosingRate.
	Charge func(winner *Bidder, outbid []*Bidder) float64
	// StartWithin is how soon a site that runs its own queue must say a job
	// would start for it to count as having room, for a job whose user set
	// no limit on waiting. Default: 5 minutes.
	StartWithin time.Duration
}

func (Bids) Name() string      { return "bids" }
func (Bids) NeedsOffers() bool { return true }

// Bidder is one held job as the parts of Bids see it.
type Bidder struct {
	Held   *holdv1.Held
	Offers []*holdv1.Offer
	// NodeHours is the job's size: nodes times hours, a job with no run
	// time counted as one hour, as sites price it.
	NodeHours float64
	// Bid is the most the user will pay for the job (their limit on price),
	// and Rate is that for a node for an hour. HasBid is false, Bid +Inf and
	// Rate 0 when they gave none.
	Bid, Rate float64
	HasBid    bool

	// Set once it has been let go: the site, its posted price there, and
	// the most it may be charged (its bid, or what its user had left).
	Site   string
	Posted float64
	Limit  float64

	rank int
}

// Metric is a named number of an offer, and whether the site gave it.
func Metric(o *holdv1.Offer, name string) (float64, bool) {
	v, ok := o.GetMetrics()[name]
	return v, ok
}

// Within reports whether an offer is inside every limit the user set. A
// metric the site did not give is not held against it.
func Within(h *holdv1.Held, o *holdv1.Offer) bool {
	for name, most := range h.GetTerms().GetLimits() {
		if v, known := Metric(o, name); known && v > most {
			return false
		}
	}
	return true
}

// Cost is what an offer costs the user by their own weights: each metric
// times what they said a unit of it costs them. A user who gave no weights
// counts the price alone. A metric the site did not give counts as nothing.
func Cost(h *holdv1.Held, o *holdv1.Offer) float64 {
	weights := h.GetTerms().GetWeights()
	if len(weights) == 0 {
		return o.GetMetrics()[Price]
	}
	total := 0.0
	for name, w := range weights {
		total += w * o.GetMetrics()[name]
	}
	return total
}

// ByRate puts the higher bid for a node for an hour first, and jobs with no
// bid after every job with one.
func ByRate(a, b *Bidder) bool {
	if a.HasBid != b.HasBid {
		return a.HasBid
	}
	return a.Rate > b.Rate
}

// LeastCost takes the offer that costs the user least by their own weights
// (Cost): the cheapest for a user who weighs only price, the soonest for one
// who weighs only waiting. Equal costs go to the lower price, then the
// shorter wait, then the site's name.
func LeastCost(b *Bidder, open []*holdv1.Offer) *holdv1.Offer {
	best := open[0]
	for _, o := range open[1:] {
		co, cb := Cost(b.Held, o), Cost(b.Held, best)
		po, pb := o.GetMetrics()[Price], best.GetMetrics()[Price]
		wo, wb := o.GetMetrics()[WaitS], best.GetMetrics()[WaitS]
		switch {
		case co != cb:
			if co < cb {
				best = o
			}
		case po != pb:
			if po < pb {
				best = o
			}
		case wo != wb:
			if wo < wb {
				best = o
			}
		case o.GetSite() < best.GetSite():
			best = o
		}
	}
	return best
}

// HighestLosingRate charges the highest bid among the jobs outbid, at that
// job's rate for a node for an hour applied to the winner's size. What a
// winner pays is then set by the others' bids, not its own: for jobs of one
// size at one site it is the uniform price of the highest losing bid, under
// which bidding what the job is worth is the best a user can do. For jobs of
// different sizes that is only roughly so.
func HighestLosingRate(w *Bidder, outbid []*Bidder) float64 {
	top := 0.0
	for _, l := range outbid {
		top = math.Max(top, l.Rate)
	}
	return top * w.NodeHours
}

// PostedPrice charges a winner the site's price whoever it outbid.
func PostedPrice(w *Bidder, _ []*Bidder) float64 { return w.Posted }

func (x Bids) Decide(_ context.Context, req *holdv1.DecideRequest) (*holdv1.DecideResponse, error) {
	rank, choose, charge := x.Rank, x.Choose, x.Charge
	if rank == nil {
		rank = ByRate
	}
	if choose == nil {
		choose = LeastCost
	}
	if charge == nil {
		charge = HighestLosingRate
	}
	left := map[string]float64{}
	for _, a := range req.GetAccounts() {
		left[a.GetUser()] = a.GetRemaining()
	}
	byJob := map[string][]*holdv1.Offer{}
	room := map[string]int32{}
	for _, o := range req.GetOffers() {
		byJob[o.GetJob()] = append(byJob[o.GetJob()], o)
		if o.GetFreeNodes() > room[o.GetSite()] {
			room[o.GetSite()] = o.GetFreeNodes()
		}
	}
	had := map[string]int32{}
	for s, n := range room {
		had[s] = n
	}
	within := x.StartWithin
	if within <= 0 {
		within = 5 * time.Minute
	}
	taken := map[string]bool{} // sites with their own queue given a job this pass
	// roomAt is whether a site had room for the job when the pass began, and
	// whether it still has.
	roomAt := func(h *holdv1.Held, o *holdv1.Offer, nodes int32) (began, still bool) {
		if wait, said := Metric(o, WaitS); said && !o.GetOwned() {
			soon := within.Seconds()
			if most, set := h.GetTerms().GetLimits()[WaitS]; set {
				soon = most
			}
			began = wait <= soon
			return began, began && !taken[o.GetSite()]
		}
		began = o.GetFreeNow() && had[o.GetSite()] >= nodes
		return began, began && room[o.GetSite()] >= nodes
	}

	bidders := make([]*Bidder, 0, len(req.GetHeld()))
	for _, h := range req.GetHeld() {
		hours := float64(h.GetExpectedRunS()) / 3600
		if hours <= 0 {
			hours = 1
		}
		b := &Bidder{Held: h, Offers: byJob[h.GetJob()], Bid: math.Inf(1), NodeHours: float64(max(h.GetNodes(), 1)) * hours}
		if v, ok := h.GetTerms().GetLimits()[Price]; ok && v >= 0 && !math.IsInf(v, 0) {
			b.Bid, b.HasBid, b.Rate = v, true, v/b.NodeHours
		}
		bidders = append(bidders, b)
	}
	// As they came, then by Rank: what Rank does not order keeps its place.
	sort.SliceStable(bidders, func(i, k int) bool {
		at, bt := bidders[i].Held.GetSubmitted().AsTime(), bidders[k].Held.GetSubmitted().AsTime()
		if !at.Equal(bt) {
			return at.Before(bt)
		}
		return bidders[i].Held.GetJob() < bidders[k].Held.GetJob()
	})
	sort.SliceStable(bidders, func(i, k int) bool { return rank(bidders[i], bidders[k]) })

	resp := &holdv1.DecideResponse{}
	keep := func(b *Bidder, why string, args ...any) {
		resp.Kept = append(resp.Kept, &holdv1.Kept{Job: b.Held.GetJob(), Reason: fmt.Sprintf(why, args...)})
	}
	var winners []*Bidder
	outbid := map[string][]*Bidder{} // by site
	for i, b := range bidders {
		b.rank = i
		if len(b.Offers) == 0 {
			keep(b, "held: no site can be sent it now")
			continue
		}
		user := b.Held.GetUser()
		b.Limit = b.Bid
		remaining, limited := left[user]
		if limited && remaining < b.Limit {
			b.Limit = remaining
		}
		nodes := max(b.Held.GetNodes(), 1)
		var open []*holdv1.Offer
		var contested []string
		lowest, inLimits, afforded := math.Inf(1), 0, 0
		for _, o := range b.Offers {
			price := o.GetMetrics()[Price]
			lowest = math.Min(lowest, price)
			if !Within(b.Held, o) {
				continue
			}
			inLimits++
			if price > b.Limit {
				continue // within the bid, past what the user has left
			}
			afforded++
			switch began, still := roomAt(b.Held, o, nodes); {
			case still:
				open = append(open, o)
			case began:
				contested = append(contested, o.GetSite())
			}
		}
		switch {
		case len(open) > 0:
			o := choose(b, open)
			if o == nil {
				keep(b, "held: no site chosen")
				continue
			}
			b.Site, b.Posted = o.GetSite(), o.GetMetrics()[Price]
			if _, said := Metric(o, WaitS); said && !o.GetOwned() {
				taken[b.Site] = true
			} else {
				room[b.Site] -= nodes
			}
			if limited {
				// Held at the most this job can be charged.
				most := b.Posted
				if b.HasBid {
					most = math.Max(most, b.Bid)
				}
				left[user] -= math.Min(b.Limit, most)
			}
			winners = append(winners, b)
		case inLimits == 0 && b.HasBid && lowest > b.Bid:
			keep(b, "held: its bid of %.2f is below every price (lowest %.2f)", b.Bid, lowest)
		case inLimits == 0:
			keep(b, "held: no site is within its limits")
		case afforded == 0:
			keep(b, "held: its user has %.2f left and the lowest price is %.2f", remaining, lowest)
		case len(contested) > 0:
			sort.Strings(contested)
			for _, s := range contested {
				outbid[s] = append(outbid[s], b)
			}
			keep(b, "held: outbid for the room at %s", contested[0])
		default:
			keep(b, "held: no site it may go to has room now")
		}
	}

	for _, w := range winners {
		rel := &holdv1.Release{Job: w.Held.GetJob(), Sites: []string{w.Site}, Charge: w.Posted,
			Reason: fmt.Sprintf("room for it at %s: the posted price", w.Site)}
		var beat []*Bidder
		for _, l := range outbid[w.Site] {
			if l.rank > w.rank { // one ranked before it left room this job fitted in
				beat = append(beat, l)
				rel.ContestedWith = append(rel.ContestedWith, l.Held.GetJob())
			}
		}
		if len(beat) > 0 {
			for _, o := range winners {
				if o != w && o.Site == w.Site {
					rel.ContestedWith = append(rel.ContestedWith, o.Held.GetJob())
				}
			}
			sort.Strings(rel.ContestedWith)
			rel.Charge = math.Min(w.Limit, math.Max(w.Posted, charge(w, beat)))
			rel.Reason = fmt.Sprintf("outbid %d job(s) for the room at %s: charged %.2f (posted price %.2f)",
				len(beat), w.Site, rel.Charge, w.Posted)
		}
		resp.Releases = append(resp.Releases, rel)
	}
	return resp, nil
}
