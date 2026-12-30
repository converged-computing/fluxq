package provisioner

import (
	"fmt"
	"sort"
	"time"

	"github.com/converged-computing/fluxq/pkg/jobspec"
)

// Candidate is a fleet that could run a job, with what it costs for an hour.
type Candidate struct {
	Fleet        Fleet   `json:"fleet"`
	PricePerHour float64 `json:"price_per_hour"`
	// AsWritten: the fleet has the nodes and the cores a node the job
	// asked for. The others have the same cores in all, on fewer larger or
	// more smaller instances.
	AsWritten bool `json:"as_written,omitempty"`
	// Seconds is how long the job is expected to run on the fleet: its
	// slowest type's time (Offer.Seconds). Zero is not known.
	Seconds float64 `json:"seconds,omitempty"`
	// Est is what the provisioner's estimator expects of the fleet now,
	// where one has been asked (Estimator).
	Est *Estimate `json:"-"`
}

// mostMixed bounds the nodes of a job for which fleets that mix types are
// made: the number of mixes grows as the nodes to the power of the types.
const mostMixed = 16

// Fleets are the fleets that could run a job, from the types given. A job
// that asks for N nodes of C cores can run on N instances of any type with C
// cores. Where no type has exactly C, it can run on N instances of a type
// with more: the job asked for at least C on a node, and a small job (one
// core, to see that a cloud works) must not need a type made to its measure.
// A type with more is not offered beside one that fits exactly: it costs
// more for cores the job did not ask for.
//
// Two things only the user can say a program will take, and so only
// if the job is signed with them:
//
//   - attributes.user.repack: the same cores in all as a different number
//     of instances of one type;
//   - attributes.user.mix: its N nodes of C cores from more than one type
//     (every mix of the types with C cores, up to mostMixed nodes).
func Fleets(js jobspec.Jobspec, offers []Offer) []Candidate {
	nodes, cores := js.Nodes(), js.CoresPerNode()
	if nodes < 1 || cores < 1 {
		return nil
	}
	repack, mix := false, false
	if js.Attributes != nil && js.Attributes.User != nil {
		repack, _ = js.Attributes.User["repack"].(bool)
		mix, _ = js.Attributes.User["mix"].(bool)
	}
	var out, same []Candidate
	var fit []Offer // types with the cores a node the job asks for
	for _, o := range offers {
		if o.Cores < 1 || o.GPUs < js.GPUsPerNode() {
			continue
		}
		switch {
		case o.Cores == cores:
			fit = append(fit, o)
			if o.Most > 0 && nodes > o.Most {
				continue // only as part of a mix
			}
			same = append(same, Candidate{Fleet: Fleet{{o.Type, nodes}}, PricePerHour: float64(nodes) * o.PricePerHour, AsWritten: true, Seconds: o.Seconds})
		case repack && (nodes*cores)%o.Cores == 0:
			n := nodes * cores / o.Cores
			if o.Most > 0 && n > o.Most {
				continue
			}
			out = append(out, Candidate{Fleet: Fleet{{o.Type, n}}, PricePerHour: float64(n) * o.PricePerHour, Seconds: o.Seconds})
		}
	}
	if len(fit) == 0 {
		for _, o := range offers {
			if o.Cores > cores && o.GPUs >= js.GPUsPerNode() && (o.Most == 0 || nodes <= o.Most) {
				same = append(same, Candidate{Fleet: Fleet{{o.Type, nodes}}, PricePerHour: float64(nodes) * o.PricePerHour, AsWritten: true, Seconds: o.Seconds})
			}
		}
	}
	out = append(same, out...)
	if mix && len(fit) > 1 && nodes <= mostMixed {
		out = append(out, mixes(fit, nodes)...)
	}
	return out
}

// mixes are the fleets of n instances that take them from two or more of the
// offers: every way to split n among them, each once.
func mixes(offers []Offer, n int) []Candidate {
	var out []Candidate
	counts := make([]int, len(offers))
	var walk func(i, left int)
	walk = func(i, left int) {
		if i == len(offers)-1 {
			if offers[i].Most > 0 && left > offers[i].Most {
				return
			}
			counts[i] = left
			var f Fleet
			price, slowest, known := 0.0, 0.0, true
			for k, c := range counts {
				if c == 0 {
					continue
				}
				f = append(f, Group{offers[k].Type, c})
				price += float64(c) * offers[k].PricePerHour
				slowest = max(slowest, offers[k].Seconds)
				known = known && offers[k].Seconds > 0
			}
			if len(f) > 1 {
				if !known {
					slowest = 0
				}
				out = append(out, Candidate{Fleet: f, PricePerHour: price, AsWritten: true, Seconds: slowest})
			}
			return
		}
		for c := left; c >= 0; c-- {
			if offers[i].Most > 0 && c > offers[i].Most {
				continue
			}
			counts[i] = c
			walk(i+1, left-c)
		}
	}
	walk(0, n)
	return out
}

// Strategy puts the fleets that could run a job in the order to try them,
// and may leave some out for now. tries is everything this provisioner has
// asked its cloud for before, oldest first.
type Strategy interface {
	Name() string
	Order(cands []Candidate, tries []Try, now time.Time) []Candidate
}

func byPrice(c []Candidate) {
	sort.SliceStable(c, func(i, k int) bool {
		if c[i].PricePerHour != c[k].PricePerHour {
			return c[i].PricePerHour < c[k].PricePerHour
		}
		if c[i].AsWritten != c[k].AsWritten {
			return c[i].AsWritten
		}
		return c[i].Fleet.String() < c[k].Fleet.String()
	})
}

// Cheapest tries the least expensive fleet first, and knows nothing of what
// happened before.
type Cheapest struct{}

func (Cheapest) Name() string { return "cheapest" }
func (Cheapest) Order(c []Candidate, _ []Try, _ time.Time) []Candidate {
	c = append([]Candidate(nil), c...)
	byPrice(c)
	return c
}

// Weighted tries first the fleet whose run costs least once time is given a
// price: the dollars of the run (price an hour times its expected hours)
// plus PerHour for every hour it runs. PerHour is what an hour of the
// result's lateness is worth to the user. Zero orders fleets by the dollars
// of a run, not of an hour: a cheap fleet that runs long can cost more. A
// large PerHour orders them by how soon the job would finish. Fleets whose
// time is not known come after the rest, by price an hour.
type Weighted struct {
	PerHour float64
}

func (s Weighted) Name() string {
	if s.PerHour == 0 {
		return "cost-of-run"
	}
	return fmt.Sprintf("weighted, $%g an hour of time", s.PerHour)
}

// WithPerHour is the same order with another value of an hour: a job's own.
func (s Weighted) WithPerHour(v float64) Strategy { return Weighted{PerHour: v} }

// Score is a fleet's cost with time priced in, in dollars; negative is not
// known. The seconds are the job's and the Overhead a fleet is paid for and
// waited for around it: for a short job that is most of the bill, and a
// dear fleet that runs a little faster is not the cheaper one.
func (s Weighted) Score(c Candidate) float64 {
	if e := c.Est; e != nil {
		// As the estimator has it: the seconds billed at the fleet's price,
		// and the seconds to the job's end at the value of time.
		if !e.Known {
			return -1
		}
		return (c.PricePerHour*e.BilledS + s.PerHour*e.Seconds) / 3600
	}
	if c.Seconds <= 0 {
		return -1
	}
	return (c.PricePerHour + s.PerHour) * (c.Seconds + Overhead.Seconds()) / 3600
}

func (s Weighted) Order(c []Candidate, _ []Try, _ time.Time) []Candidate {
	c = append([]Candidate(nil), c...)
	byPrice(c)
	sort.SliceStable(c, func(i, k int) bool {
		a, b := s.Score(c[i]), s.Score(c[k])
		if (a < 0) != (b < 0) {
			return a >= 0
		}
		return a < b
	})
	return c
}

// MostInstances tries the fleet of the most, smallest instances first: what
// someone would ask for who knew only that the job ran fastest that way.
type MostInstances struct{}

func (MostInstances) Name() string { return "most-instances" }
func (MostInstances) Order(c []Candidate, _ []Try, _ time.Time) []Candidate {
	c = append([]Candidate(nil), c...)
	sort.SliceStable(c, func(i, k int) bool {
		if a, b := c[i].Fleet.Instances(), c[k].Fleet.Instances(); a != b {
			return a > b
		}
		return c[i].Fleet.String() < c[k].Fleet.String()
	})
	return c
}

// FewestInstances tries the fleet of the fewest, largest instances first:
// the fewest instances that must all come.
type FewestInstances struct{}

func (FewestInstances) Name() string { return "fewest-instances" }
func (FewestInstances) Order(c []Candidate, _ []Try, _ time.Time) []Candidate {
	c = append([]Candidate(nil), c...)
	byPrice(c)
	sort.SliceStable(c, func(i, k int) bool { return c[i].Fleet.Instances() < c[k].Fleet.Instances() })
	return c
}

// Fastest tries first the fleet on which the job is expected to be over
// soonest, whatever it costs: by the estimator's seconds where there is an
// estimate, and by the offers' otherwise. Fleets whose time is not known
// come after the rest, by price an hour.
type Fastest struct{}

func (Fastest) Name() string { return "fastest" }
func (Fastest) Order(c []Candidate, _ []Try, _ time.Time) []Candidate {
	c = append([]Candidate(nil), c...)
	byPrice(c)
	secs := func(x Candidate) float64 {
		switch {
		case x.Est != nil && x.Est.Known:
			return x.Est.Seconds
		case x.Est == nil && x.Seconds > 0:
			return x.Seconds
		}
		return -1
	}
	sort.SliceStable(c, func(i, k int) bool {
		a, b := secs(c[i]), secs(c[k])
		if (a < 0) != (b < 0) {
			return a >= 0
		}
		return a < b
	})
	return c
}

// ByRecord leaves alone a fleet that keeps not coming, and otherwise tries
// fleets in the order Inner would.
//
// It looks at the requests made before for exactly each fleet. A fleet whose
// last k requests all failed, k at least 2, is not asked for again until
// Rest x 2^(k-2) after the last of them. One failure is taken as luck. The
// wait doubles with every further failure and has no ceiling: a fleet that
// never comes is requested less and less often, where a fixed gap would go
// on paying for requests that are not met. A delivery ends the run.
type ByRecord struct {
	Rest  time.Duration // the first wait, after two failures running; 0 is 30 minutes
	Inner Strategy      // the order among the fleets not left alone; nil is Cheapest
}

func (s ByRecord) Name() string {
	if s.Inner != nil {
		return "by-record, " + s.Inner.Name()
	}
	return "by-record, cheapest"
}

func (s ByRecord) WithPerHour(v float64) Strategy {
	if in, ok := s.Inner.(valuer); ok {
		s.Inner = in.WithPerHour(v)
	}
	return s
}

func (s ByRecord) Order(cands []Candidate, tries []Try, now time.Time) []Candidate {
	rest, inner := s.Rest, s.Inner
	if rest <= 0 {
		rest = 30 * time.Minute
	}
	if inner == nil {
		inner = Cheapest{}
	}
	// The run of failures each fleet's record ends with, and when it last
	// was asked for.
	type run struct {
		streak int
		last   time.Time
		ended  bool
	}
	runs := map[string]*run{}
	for i := len(tries) - 1; i >= 0; i-- { // newest first
		t := tries[i]
		if t.Outcome == "cancelled" {
			continue // ours to end, and says nothing of the cloud
		}
		r := runs[t.Fleet.String()]
		if r == nil {
			r = &run{last: t.At}
			runs[t.Fleet.String()] = r
		}
		if t.Outcome == "delivered" {
			r.ended = true
		} else if !r.ended {
			r.streak++
		}
	}
	var out []Candidate
	for _, c := range inner.Order(cands, tries, now) {
		if r := runs[c.Fleet.String()]; r != nil && r.streak >= 2 && now.Sub(r.last) < rest<<(min(r.streak, 22)-2) {
			continue
		}
		out = append(out, c)
	}
	return out
}
