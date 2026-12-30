package provisioner

import (
	"fmt"
	"math"
	"sort"
	"time"
)

// A provisioner with a job in hand and no fleet for it can do one of three
// things: ask its cloud for a fleet, wait and ask again later, or hand the
// job back. A Decider says which, and why, and what it expects of it. Every
// decision is written down (decisions.jsonl) beside what then happened
// (tries.jsonl), so that what a decider expected can be held against what
// came.

// Actions of a Decision.
const (
	ActAsk    = "ask"
	ActWait   = "wait"
	ActReturn = "return"
)

// Situation is what a decision is made from.
type Situation struct {
	Now time.Time
	// Cands are the fleets that could run the job and that site policy
	// allows, whether or not they were asked for before.
	Cands []Candidate
	// Tried are the requests already made for this job; Tries is every
	// request this provisioner has made, these among them, oldest first.
	Tried []Try
	Tries []Try
	// PerHour is what an hour of the job's lateness is worth, in dollars,
	// and Stated whether the user signed the job with it
	// (attributes.user.value_per_hour) or it is the provisioner's own.
	PerHour float64
	Stated  bool
	// Waited is how long this job has been made to wait already, and
	// MayWait how much longer it may be.
	Waited  time.Duration
	MayWait time.Duration
	// Planned is the fleet a wait that has just ended was for.
	Planned Fleet
	// Estimator reads the record for what to expect of each fleet. Nil is
	// Outage.
	Estimator Estimator
}

// estimated is the situation with what its estimator expects of each fleet
// now written on the fleet (Candidate.Est). One that has them already is
// returned as it is.
func (sit Situation) estimated() Situation {
	need := false
	for _, c := range sit.Cands {
		need = need || c.Est == nil
	}
	if !need {
		return sit
	}
	rows, _, _ := estimate(sit.Estimator, Query{At: []time.Time{sit.Now}, Fleets: sit.Cands, Tries: sit.Tries})
	cands := append([]Candidate(nil), sit.Cands...)
	for i := range cands {
		e := rows[0][i]
		cands[i].Est = &e
	}
	sit.Cands = cands
	return sit
}

// later is the chance each fleet comes if it is asked for after each of the
// waits, by fleet. Where the estimator gives no answer for later that can be
// used, a fleet's chance then is taken to be its chance now: numbers from
// two estimators are not set against each other.
func (sit Situation) later(waits []time.Duration) map[string][]float64 {
	at := make([]time.Time, len(waits))
	for i, w := range waits {
		at[i] = sit.Now.Add(w)
	}
	rows, _, note := estimate(sit.Estimator, Query{At: at, Fleets: sit.Cands, Tries: sit.Tries})
	out := map[string][]float64{}
	for i, c := range sit.Cands {
		p := make([]float64, len(waits))
		for k := range waits {
			p[k] = rows[k][i].Chance
			if note != "" && c.Est != nil {
				p[k] = c.Est.Chance
			}
		}
		out[c.Fleet.String()] = p
	}
	return out
}

// Option is one fleet as a decider saw it.
type Option struct {
	Fleet Fleet `json:"fleet"`
	// Chance that the fleet comes if asked for now.
	Chance float64 `json:"chance"`
	// Seconds from the request to the job's end, and Dollars billed, if it
	// comes. Cost is the two as one number: dollars, with time at PerHour.
	Seconds float64 `json:"seconds,omitempty"`
	Dollars float64 `json:"dollars,omitempty"`
	Cost    float64 `json:"cost,omitempty"`
}

// Decision is what a decider chose, with what it expected.
type Decision struct {
	At   time.Time `json:"at"`
	Work string    `json:"work"`
	By   string    `json:"by"`
	// Estimator is the estimator whose numbers the decision was made with.
	// EstimatorNote says why, when that is not the one configured.
	Estimator     string `json:"estimator,omitempty"`
	EstimatorNote string `json:"estimator_note,omitempty"`
	// Action: ask (for Fleet, now), wait (WaitS, then ask for Fleet), or
	// return (the job goes back to the control plane).
	Action string  `json:"action"`
	Fleet  Fleet   `json:"fleet,omitempty"`
	WaitS  float64 `json:"wait_s,omitempty"`
	Reason string  `json:"reason"`
	// PerHour is the value of an hour the decision was made with.
	PerHour float64 `json:"per_hour"`
	Stated  bool    `json:"stated,omitempty"`
	// Chance, Seconds and Dollars are what is expected of Fleet (Option).
	// Expected is the cost expected of the action as a whole, what is done
	// after a refusal counted in; zero where the decider has no such number.
	Chance   float64  `json:"chance,omitempty"`
	Seconds  float64  `json:"seconds,omitempty"`
	Dollars  float64  `json:"dollars,omitempty"`
	Expected float64  `json:"expected,omitempty"`
	WaitedS  float64  `json:"waited_s,omitempty"`
	Options  []Option `json:"options,omitempty"`
}

// Decider chooses what to do for a job that has no fleet.
type Decider interface {
	Name() string
	Decide(Situation) Decision
}

// Overhead is the time a fleet takes besides the run, when a decider is not
// told: nodes Ready in about 45 s, Flux up and down in about 55 (the
// control-plane runs of 2026-12-14).
const Overhead = 100 * time.Second

// The record of one instance type is read over its last window requests,
// with one more that came: a type never asked for is taken to come, so that
// it is tried. minOutage is the least a refusal is taken to last.
const (
	window    = 8
	minOutage = 5 * time.Minute
)

// Supply is the chance that an instance type comes if it is asked for at a
// time, from the record: at is now, or later for a request that waits.
//
// The record is kept by type and not by fleet. A fleet that is refused
// counts against the types the cloud named as short, or its one type; a
// fleet that ran counts for every type in it. While the type's last requests
// were refused, it is taken to be out, by an outage that has lasted L (first
// refusal to last, minOutage at least) and whose end is as far off again as
// it has lasted: the chance it is over d after the last refusal is d/(L+d).
// While its last requests came, it is taken to be there in the same way, and
// past that the chance is the share of its last requests that came.
func Supply(tries []Try, typ string, at time.Time) float64 {
	came, seen := 0, 0
	streak, counting := 0, true
	var first, last time.Time // of the run of refusals the record ends with
	// Of the run of deliveries it ends with, and the oldest request read.
	var upFrom, upTo, oldest time.Time
	up := true
	// The share that came is read over the last window requests; the run of
	// refusals the record ends with is followed back to its start, however
	// many they were. An outage cut off at the window would look the shorter
	// the more often it was asked about.
	for i := len(tries) - 1; i >= 0 && (seen < window || counting); i-- {
		t := tries[i]
		in := t.Fleet.Counts()[typ] > 0
		switch {
		case !in || t.Outcome == "cancelled":
			continue
		case t.Outcome == "delivered":
			came++
			seen++
			counting = false
			oldest = t.At
			if up {
				if upTo.IsZero() {
					upTo = t.At
				}
				upFrom = t.At
			}
		default:
			short := false
			for _, s := range t.Short {
				short = short || s == typ
			}
			if !short {
				continue // refused for another type, or not for supply at all
			}
			seen++
			up = false
			oldest = t.At
			if counting {
				if streak == 0 {
					last = t.At
				}
				first = t.At
				streak++
			}
		}
	}
	if streak > 0 {
		l := max(last.Sub(first), minOutage)
		d := max(at.Sub(last), 0)
		return float64(d) / float64(l+d)
	}
	share := float64(came+1) / float64(seen+1)
	if seen == 0 {
		return share
	}
	// It came last time. It is taken still to be there by a spell that has
	// lasted u and ends as far off again: with chance u/(u+d). If the spell
	// is over, the chance is the share that came, and that share is believed
	// less the longer ago the record is against the time w it covers. Without
	// this a type that came once after many refusals would have a low share
	// for ever: it would not be asked for, and so nothing new would be
	// learned of it.
	d := float64(max(at.Sub(upTo), 0))
	u := float64(max(upTo.Sub(upFrom), minOutage))
	w := float64(max(upTo.Sub(oldest), minOutage))
	share = (share*w + d) / (w + d)
	still := u / (u + d)
	return still + (1-still)*share
}

// chance of a fleet: that of its scarcest type.
func chance(tries []Try, f Fleet, at time.Time) float64 {
	p := 1.0
	for _, g := range f {
		p = min(p, Supply(tries, g.Type, at))
	}
	return p
}

// refusalSeconds is how long a refusal of the fleet takes to arrive: the
// median of those on record for its types, 20 s if there are none.
func refusalSeconds(tries []Try, f Fleet) float64 {
	var s []float64
	for _, t := range tries {
		if t.Outcome != "refused" && t.Outcome != "gave_up" {
			continue
		}
		for _, short := range t.Short {
			if f.Counts()[short] > 0 {
				s = append(s, t.Seconds)
				break
			}
		}
	}
	if len(s) == 0 {
		return 20
	}
	sort.Float64s(s)
	return s[len(s)/2]
}

// option is a fleet with what is expected of it, by the estimator.
func option(c Candidate, perHour float64) Option {
	e := *c.Est
	dollars := c.PricePerHour * e.BilledS / 3600
	return Option{Fleet: c.Fleet, Chance: e.Chance, Seconds: e.Seconds, Dollars: dollars, Cost: dollars + perHour*e.Seconds/3600}
}

func options(sit Situation) []Option {
	sit = sit.estimated()
	out := make([]Option, len(sit.Cands))
	for i, c := range sit.Cands {
		out[i] = option(c, sit.PerHour)
	}
	return out
}

func find(opts []Option, f Fleet) *Option {
	for i := range opts {
		if opts[i].Fleet.String() == f.String() {
			return &opts[i]
		}
	}
	return nil
}

func (d Decision) with(o *Option) Decision {
	if o != nil {
		d.Fleet, d.Chance, d.Seconds, d.Dollars = o.Fleet, o.Chance, o.Seconds, o.Dollars
	}
	return d
}

// kept is how many options a decision is written down with: the least
// costly, and the one chosen. A job that may mix types has thousands.
const kept = 8

func (d Decision) trimmed() Decision {
	if len(d.Options) <= kept {
		return d
	}
	opts := append([]Option(nil), d.Options...)
	sort.SliceStable(opts, func(i, k int) bool { return opts[i].Cost < opts[k].Cost })
	out := opts[:kept:kept]
	if d.Fleet != nil && find(out, d.Fleet) == nil {
		if o := find(opts, d.Fleet); o != nil {
			out = append(out, *o)
		}
	}
	d.Options = out
	return d
}

// valued is a strategy with the job's own value of time, where the strategy
// has one to set.
type valuer interface{ WithPerHour(float64) Strategy }

func valued(s Strategy, sit Situation) Strategy {
	if v, ok := s.(valuer); ok && sit.Stated {
		return v.WithPerHour(sit.PerHour)
	}
	return s
}

// untried are the fleets not asked for for this job, and with no type that
// has just not come for it: 3 of a type will not come where 4 did not.
func untried(sit Situation) []Candidate {
	var kept []Candidate
	for _, c := range sit.Cands {
		tried := false
		for _, t := range sit.Tried {
			tried = tried || t.Fleet.String() == c.Fleet.String()
			for _, short := range t.Short {
				tried = tried || c.Fleet.Counts()[short] > 0
			}
		}
		if !tried {
			kept = append(kept, c)
		}
	}
	return kept
}

// InOrder never waits: it asks for the first fleet in its strategy's order
// that this job has not tried, and when a fleet does not come asks for the
// next. "Always substitute."
type InOrder struct {
	Strategy Strategy // nil is Cheapest
}

func (d InOrder) strategy() Strategy {
	if d.Strategy != nil {
		return d.Strategy
	}
	return Cheapest{}
}

func (d InOrder) Name() string { return d.strategy().Name() }

func (d InOrder) Decide(sit Situation) Decision {
	sit = sit.estimated()
	s := valued(d.strategy(), sit)
	dec := Decision{By: "substitute: " + s.Name(), Options: options(sit)}
	kept := untried(sit)
	if len(kept) == 0 {
		dec.Action, dec.Reason = ActReturn, "every fleet that could run it has been tried"
		return dec
	}
	order := s.Order(kept, sit.Tries, sit.Now)
	if len(order) == 0 {
		dec.Action, dec.Reason = ActReturn, "every fleet that could run it has been tried or is being left alone"
		return dec
	}
	dec.Action = ActAsk
	dec.Reason = fmt.Sprintf("first of %d fleets not yet tried, in the order of %s", len(order), s.Name())
	return dec.with(find(dec.Options, order[0].Fleet))
}

// Patient wants the first fleet in its strategy's order and waits for it:
// when it does not come it asks again every Every, for as long as the job
// may wait, and only then goes down the order as InOrder does. "Always
// wait."
type Patient struct {
	Strategy Strategy      // nil is Cheapest
	Every    time.Duration // 0 is two minutes
}

func (d Patient) every() time.Duration {
	if d.Every > 0 {
		return d.Every
	}
	return 2 * time.Minute
}

func (d Patient) Name() string { return "wait: " + InOrder{d.Strategy}.Name() }

func (d Patient) Decide(sit Situation) Decision {
	sit = sit.estimated()
	s := valued(InOrder{d.Strategy}.strategy(), sit)
	dec := Decision{By: "wait: " + s.Name(), Options: options(sit)}
	if sit.Planned != nil {
		if o := find(dec.Options, sit.Planned); o != nil {
			dec.Action, dec.Reason = ActAsk, "asking again for the fleet waited for"
			return dec.with(o)
		}
	}
	order := s.Order(sit.Cands, nil, sit.Now) // the order with nothing held against any fleet
	if len(order) == 0 {
		dec.Action, dec.Reason = ActReturn, "no fleet could run it"
		return dec
	}
	want := find(dec.Options, order[0].Fleet)
	asked := false
	for _, t := range sit.Tried {
		asked = asked || t.Fleet.String() == want.Fleet.String()
	}
	switch {
	case !asked:
		dec.Action, dec.Reason = ActAsk, "the first fleet in the order of "+s.Name()
		return dec.with(want)
	case sit.MayWait >= d.every():
		dec.Action, dec.WaitS = ActWait, d.every().Seconds()
		dec.Reason = fmt.Sprintf("the first fleet did not come; it is waited for (%s so far, %s more allowed)",
			sit.Waited.Round(time.Second), sit.MayWait.Round(time.Second))
		return dec.with(want)
	}
	sub := InOrder{d.Strategy}.Decide(sit)
	sub.By = dec.By
	sub.Reason = "the job may wait no longer; " + sub.Reason
	return sub
}

// Expected decides by expected cost, time priced at the job's value of an
// hour, with the chance that each fleet comes read from the record (Supply).
//
// Asking now. Put the fleets in order of what each costs if it comes (its
// dollars, and its seconds at the value of time). Going up from the worst,
// V is what the job is expected to cost from that fleet on: asking for a
// fleet costs its cost if it comes, and the time its refusal takes and then
// V of the rest if it does not. A fleet is asked for only if that is no more
// than going straight to the rest. The first such fleet is the one to ask
// for now, and its V the cost of acting now.
//
// Waiting. For a fleet better than the cost of acting now, waiting T and
// then asking costs T of the job's time, and then what asking for it costs
// with the chance it has at that time.
// If the best of these is under acting now by more than a hundredth, the job
// waits; it asks for that fleet when the wait ends. A job that may wait no
// longer asks now.
//
// With time worth nothing this waits as long as it may for the cheapest
// fleet; with time dear it takes whatever is likely to come.
type Expected struct {
	// Waits are the lengths of wait considered; nil is 1, 2, 5, 10, 20 and
	// 30 minutes.
	Waits []time.Duration
	// ReturnBelow hands the job back without asking when no fleet's chance
	// of coming reaches it: this cloud is not expected to run the job in any
	// shape, and the control plane can place it elsewhere. Zero never does:
	// the likeliest fleet is asked for however unlikely.
	ReturnBelow float64
}

func (Expected) Name() string { return "decide: expected cost from the record, by type" }

// leastChance: a fleet less likely than this to come is not asked for now
// unless nothing is more likely.
const leastChance = 0.1

func (d Expected) Decide(sit Situation) Decision {
	sit = sit.estimated()
	dec := Decision{By: d.Name(), Options: options(sit)}
	if sit.Planned != nil {
		if o := find(dec.Options, sit.Planned); o != nil {
			dec.Action, dec.Reason = ActAsk, "asking again for the fleet waited for"
			return dec.with(o)
		}
	}
	// Not a fleet the cloud would not take a request for at all, for this
	// job: that is not supply, and the record does not hold it against it.
	var opts []Option
	for _, o := range dec.Options {
		barred := false
		for _, t := range sit.Tried {
			barred = barred || (t.Fleet.String() == o.Fleet.String() && t.Outcome == "refused" && len(t.Short) == 0)
		}
		if !barred {
			opts = append(opts, o)
		}
	}
	if len(opts) == 0 {
		dec.Action, dec.Reason = ActReturn, "the cloud takes a request for none of the fleets that could run it"
		return dec
	}
	sort.SliceStable(opts, func(i, k int) bool {
		if opts[i].Cost != opts[k].Cost {
			return opts[i].Cost < opts[k].Cost
		}
		return opts[i].Fleet.String() < opts[k].Fleet.String()
	})
	perSecond := sit.PerHour / 3600
	refusal := func(o Option) float64 { return perSecond * refusalSeconds(sit.Tries, o.Fleet) }
	// After the worst fleet there is only handing the job back, to come
	// again in half an hour and cost what the worst costs.
	v := opts[len(opts)-1].Cost + perSecond*1800
	pick, likeliest := -1, 0
	after := make([]float64, len(opts)) // what follows a refusal of each
	for i := len(opts) - 1; i >= 0; i-- {
		o := opts[i]
		after[i] = v
		if o.Chance > opts[likeliest].Chance || (o.Chance == opts[likeliest].Chance && i < likeliest) {
			likeliest = i
		}
		ask := o.Chance*o.Cost + (1-o.Chance)*(refusal(o)+v)
		if o.Chance >= leastChance && ask <= v {
			v, pick = ask, i
		}
	}
	if top := opts[likeliest]; d.ReturnBelow > 0 && top.Chance < d.ReturnBelow {
		dec.Action = ActReturn
		dec.Reason = fmt.Sprintf("no fleet is expected to come here: the likeliest of %d, %s, with chance %.2f, and under %.2f the job is handed back",
			len(opts), top.Fleet, top.Chance, d.ReturnBelow)
		return dec
	}
	if pick < 0 {
		pick = likeliest
		o := opts[pick]
		v = o.Chance*o.Cost + (1-o.Chance)*(refusal(o)+after[pick])
	}
	now := opts[pick]
	dec.Action, dec.Expected = ActAsk, v
	dec.Reason = fmt.Sprintf("asking now is expected to cost $%.3f: %s comes with chance %.2f and costs $%.3f (%.0f s, $%.3f billed)",
		v, now.Fleet, now.Chance, now.Cost, now.Seconds, now.Dollars)
	dec = dec.with(&now)

	waits := d.Waits
	if waits == nil {
		waits = []time.Duration{time.Minute, 2 * time.Minute, 5 * time.Minute, 10 * time.Minute, 20 * time.Minute, 30 * time.Minute}
	}
	var may []time.Duration
	for _, t := range waits {
		if t <= sit.MayWait {
			may = append(may, t)
		}
	}
	best, bestT, bestP := math.Inf(1), time.Duration(0), 0.0
	var bestO Option
	var later map[string][]float64 // asked for only if a wait is weighed at all
	for i, o := range opts {
		if o.Cost >= v || len(may) == 0 {
			break // by cost: nothing after this is better than acting now
		}
		if later == nil {
			later = sit.later(may)
		}
		for k, t := range may {
			p := later[o.Fleet.String()][k]
			w := perSecond*t.Seconds() + p*o.Cost + (1-p)*(refusal(o)+after[i])
			if w < best {
				best, bestT, bestP, bestO = w, t, p, o
			}
		}
	}
	if best < v*0.99 {
		dec.Action, dec.WaitS, dec.Expected = ActWait, bestT.Seconds(), best
		dec.Reason = fmt.Sprintf("waiting %s and asking for %s is expected to cost $%.3f (chance %.2f then, %.2f now; $%.3f if it comes), against $%.3f for asking now for %s",
			bestT, bestO.Fleet, best, bestP, bestO.Chance, bestO.Cost, v, now.Fleet)
		dec = dec.with(&bestO)
		dec.Chance = bestP
	}
	return dec
}
