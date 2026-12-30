package provisioner

import (
	"encoding/csv"
	"fmt"
	"io"
	"os"
	"sort"
	"strconv"
	"sync"
	"time"

	"github.com/converged-computing/fluxq/pkg/protocol"
	"github.com/converged-computing/fluxq/pkg/siteagent"
)

// Sighting is what one recorded request said of a type's supply: there or
// not, at a time.
type Sighting struct {
	At   time.Time
	Type string
	Came bool
}

// ReadSightings reads a record of sightings: one a line, with the columns
// at (RFC 3339), type and came (1 or 0).
func ReadSightings(path string) ([]Sighting, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	r := csv.NewReader(f)
	head, err := r.Read()
	if err != nil {
		return nil, err
	}
	col := map[string]int{}
	for i, h := range head {
		col[h] = i
	}
	for _, need := range []string{"at", "type", "came"} {
		if _, ok := col[need]; !ok {
			return nil, fmt.Errorf("%s: no column %q", path, need)
		}
	}
	var out []Sighting
	for {
		row, err := r.Read()
		if err == io.EOF {
			return out, nil
		}
		if err != nil {
			return nil, err
		}
		at, err := time.Parse(time.RFC3339, row[col["at"]])
		if err != nil {
			return nil, fmt.Errorf("%s: at: %w", path, err)
		}
		came, err := strconv.Atoi(row[col["came"]])
		if err != nil {
			return nil, fmt.Errorf("%s: came: %w", path, err)
		}
		out = append(out, Sighting{At: at, Type: row[col["type"]], Came: came != 0})
	}
}

// TimelineCloud is a stand-in cloud whose supply is a real cloud's as it was
// seen over time. A type is there at a moment if the recorded request for it
// nearest that moment was met; a type with no sightings is always there. A
// fleet comes when every type in it is there as it is asked for.
//
// Unlike ReplayCloud the answer depends on when the request is made, so a
// request made later can meet a different supply: what waiting needs. It
// rests on the supply between two sightings being that of the nearer, and
// on a request's answer not depending on the other requests made. It creates
// nothing and costs nothing.
type TimelineCloud struct {
	Now func() time.Time
	// Ready is how long a fleet that comes takes to be ready; RefusedAfter
	// how long the cloud takes to say a fleet will not come; Tail how long
	// a fleet is paid for after its job ends.
	Ready, RefusedAfter, Tail time.Duration
	mu                        sync.Mutex
	offers                    []Offer
	seen                      map[string][]Sighting // by type, oldest first
	live                      map[string]*timed
	n                         int
}

type timed struct {
	fleet    Fleet
	short    []string // the types not there when it was asked for
	at       time.Time
	ranAt    time.Time
	released bool
	bill     Bill
}

// NewTimelineCloud takes the offers, with the seconds the job runs on each
// type, and what was seen. The times are the measured ones of the node-group
// cloud: Ready in 50 s, a refusal in 30 s, paid for 50 s after the job.
func NewTimelineCloud(offers []Offer, seen []Sighting) *TimelineCloud {
	c := &TimelineCloud{offers: offers, seen: map[string][]Sighting{}, live: map[string]*timed{},
		Ready: 50 * time.Second, RefusedAfter: 30 * time.Second, Tail: 50 * time.Second}
	for _, s := range seen {
		c.seen[s.Type] = append(c.seen[s.Type], s)
	}
	for _, v := range c.seen {
		sort.SliceStable(v, func(i, k int) bool { return v[i].At.Before(v[k].At) })
	}
	return c
}

func (c *TimelineCloud) now() time.Time {
	if c.Now != nil {
		return c.Now()
	}
	return time.Now()
}

func (c *TimelineCloud) Name() string    { return "timeline" }
func (c *TimelineCloud) Offers() []Offer { return append([]Offer(nil), c.offers...) }

// typeThere: the nearest sighting of the type says so; the earlier of two
// as near.
func (c *TimelineCloud) typeThere(typ string, at time.Time) bool {
	v := c.seen[typ]
	if len(v) == 0 {
		return true
	}
	i := sort.Search(len(v), func(i int) bool { return v[i].At.After(at) }) // the first after
	switch {
	case i == 0:
		return v[0].Came
	case i == len(v):
		return v[len(v)-1].Came
	case v[i].At.Sub(at) < at.Sub(v[i-1].At):
		return v[i].Came
	}
	return v[i-1].Came
}

// There says whether a fleet would come if asked for at a time.
func (c *TimelineCloud) There(f Fleet, at time.Time) bool {
	for _, g := range f {
		if !c.typeThere(g.Type, at) {
			return false
		}
	}
	return true
}

// Changes are the moments after from, up to and including to, at which the
// supply of any type in the fleet changes: half way between two sightings
// that differ.
func (c *TimelineCloud) Changes(f Fleet, from, to time.Time) []time.Time {
	var out []time.Time
	for _, g := range f {
		v := c.seen[g.Type]
		for i := 1; i < len(v); i++ {
			if v[i].Came == v[i-1].Came {
				continue
			}
			// The first moment the later sighting is the nearer.
			at := v[i-1].At.Add(v[i].At.Sub(v[i-1].At)/2 + time.Nanosecond)
			if at.After(from) && !at.After(to) {
				out = append(out, at)
			}
		}
	}
	sort.Slice(out, func(i, k int) bool { return out[i].Before(out[k]) })
	return out
}

// Span is the first and the last sighting of any of the types.
func (c *TimelineCloud) Span(types ...string) (first, last time.Time) {
	for _, t := range types {
		v := c.seen[t]
		if len(v) == 0 {
			continue
		}
		if first.IsZero() || v[0].At.Before(first) {
			first = v[0].At
		}
		if v[len(v)-1].At.After(last) {
			last = v[len(v)-1].At
		}
	}
	return first, last
}

// Seconds is how long the job runs on a fleet: its slowest type's seconds.
func (c *TimelineCloud) Seconds(f Fleet) float64 {
	s := 0.0
	for _, g := range f {
		for _, o := range c.offers {
			if o.Type == g.Type {
				s = max(s, o.Seconds)
			}
		}
	}
	return s
}

// PricePerHour is a fleet's price for an hour.
func (c *TimelineCloud) PricePerHour(f Fleet) float64 {
	p := 0.0
	for _, g := range f {
		for _, o := range c.offers {
			if o.Type == g.Type {
				p += float64(g.Count) * o.PricePerHour
			}
		}
	}
	return p
}

func (c *TimelineCloud) Request(f Fleet) (string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.n++
	id := "timeline-" + strconv.Itoa(c.n)
	r := &timed{fleet: f, at: c.now()}
	for _, g := range f {
		if !c.typeThere(g.Type, r.at) {
			r.short = append(r.short, g.Type)
		}
	}
	c.live[id] = r
	return id, nil
}

func (c *TimelineCloud) get(id string) (*timed, error) {
	r := c.live[id]
	if r == nil {
		return nil, fmt.Errorf("no request %s", id)
	}
	return r, nil
}

func (c *TimelineCloud) Delivery(id string) (Delivery, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	r, err := c.get(id)
	if err != nil {
		return Delivery{}, err
	}
	d := Delivery{Asked: r.fleet.Instances()}
	since := c.now().Sub(r.at)
	switch {
	case len(r.short) > 0 && since >= c.RefusedAfter:
		d.Refused, d.Reason, d.Short = true, "the record says it was not there", r.short
	case len(r.short) == 0 && since >= c.Ready:
		d.Supplied, d.Ready = d.Asked, true
	}
	return d, nil
}

func (c *TimelineCloud) Run(id string, _ []byte) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	r, err := c.get(id)
	if err != nil {
		return err
	}
	if len(r.short) > 0 || r.released {
		return fmt.Errorf("the fleet of %s is not there to run on", id)
	}
	r.ranAt = c.now()
	return nil
}

func (c *TimelineCloud) Job(id string) (siteagent.JobStatus, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	r, err := c.get(id)
	if err != nil {
		return siteagent.JobStatus{}, err
	}
	switch {
	case r.ranAt.IsZero():
		return siteagent.JobStatus{State: protocol.WorkPending}, nil
	case c.now().Sub(r.ranAt).Seconds() < c.Seconds(r.fleet):
		return siteagent.JobStatus{State: protocol.WorkRunning}, nil
	}
	return siteagent.JobStatus{State: protocol.WorkCompleted, Exit: &protocol.Exit{}}, nil
}

// Release: a fleet that did not come cost nothing; one that came is paid
// for from the request until Tail after it is let go.
func (c *TimelineCloud) Release(id string) (Bill, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	r, err := c.get(id)
	if err != nil {
		return Bill{}, err
	}
	if r.released {
		return r.bill, nil
	}
	r.released = true
	s := c.now().Sub(r.at).Seconds()
	if len(r.short) > 0 {
		r.bill = Bill{Seconds: s}
		return r.bill, nil
	}
	s += c.Tail.Seconds()
	r.bill = Bill{Seconds: s, Dollars: s / 3600 * c.PricePerHour(r.fleet)}
	return r.bill, nil
}

// Next is the first moment after now at which a request in hand has
// something new to say: refused, ready, or its job over. Zero is none.
func (c *TimelineCloud) Next() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.now()
	var next time.Time
	for _, r := range c.live {
		if r.released {
			continue
		}
		var at time.Time
		switch {
		case len(r.short) > 0:
			at = r.at.Add(c.RefusedAfter)
		case r.ranAt.IsZero():
			at = r.at.Add(c.Ready)
		default:
			at = r.ranAt.Add(time.Duration(c.Seconds(r.fleet) * float64(time.Second)))
		}
		if at.After(now) && (next.IsZero() || at.Before(next)) {
			next = at
		}
	}
	return next
}

// InHand is how many requests have not been released.
func (c *TimelineCloud) InHand() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for _, r := range c.live {
		if !r.released {
			n++
		}
	}
	return n
}
