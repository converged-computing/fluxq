package provisioner

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os/exec"
	"sort"
	"strings"
	"time"
)

// A strategy orders fleets and a decider chooses between asking, waiting and
// handing a job back. Both need numbers for each fleet: will it come, how
// long until the job is over, what is paid for. An Estimator gives those
// numbers from the record of requests (tries.jsonl). It is the one place
// the record is read, so the same record can be read in different ways and
// the ways compared.

// Estimate is what is expected of a fleet if it is asked for at a time.
type Estimate struct {
	// Chance that the fleet comes.
	Chance float64 `json:"chance"`
	// Seconds from the request to the job's end if the fleet comes, and
	// BilledS the seconds it is paid for.
	Seconds float64 `json:"seconds"`
	BilledS float64 `json:"billed_s"`
	// Known: the times rest on something, a time the offers state or a run
	// on record. Where they do not, they are the slowest fleet's.
	Known bool `json:"known"`
}

// Query is what an estimator is asked: the fleets that could run a job, the
// record, and the moments asked about (now, and later for a request that
// would wait).
type Query struct {
	At     []time.Time
	Fleets []Candidate
	Tries  []Try
}

// Estimator reads the record for what to expect of each fleet. It returns
// one row for each moment of the query, with one estimate for each fleet.
type Estimator interface {
	Name() string
	Estimate(Query) ([][]Estimate, error)
}

// EstimatorNames are the estimators built in.
var EstimatorNames = []string{"stated", "outage", "median", "recent"}

// NewEstimator is a built-in estimator by name. The empty name is "outage":
// what a provisioner did before estimators could be chosen.
func NewEstimator(name string) (Estimator, error) {
	switch name {
	case "", "outage":
		return Outage{}, nil
	case "stated":
		return Stated{}, nil
	case "median":
		return Median{}, nil
	case "recent":
		return Recent{}, nil
	}
	return nil, fmt.Errorf("estimate %q: one of %s, or a program (estimate_program)", name, strings.Join(EstimatorNames, ", "))
}

// stated are the times the offers give: a fleet's run is its slowest type's
// (Candidate.Seconds), and a fleet with none is taken to be as slow as the
// slowest that has one. Overhead is added for what is waited and paid for
// around the run.
func stated(fleets []Candidate) []Estimate {
	worst := 0.0
	for _, c := range fleets {
		worst = max(worst, c.Seconds)
	}
	out := make([]Estimate, len(fleets))
	for i, c := range fleets {
		run, known := c.Seconds, c.Seconds > 0
		if !known {
			run = worst
		}
		out[i] = Estimate{Chance: 1, Seconds: run + Overhead.Seconds(), BilledS: run + Overhead.Seconds(), Known: known}
	}
	return out
}

// around is what the record says a fleet takes besides its run: the seconds
// from a request to the start of the job, and the seconds billed past the
// job's end, each the median over every run on record whatever the fleet.
// ok is false while nothing has run.
func around(tries []Try) (ready, tail float64, ok bool) {
	var r, t []float64
	for _, x := range tries {
		if x.Outcome == "delivered" && x.RunS > 0 {
			r = append(r, x.ReadyS)
			t = append(t, max(x.Seconds-x.ReadyS-x.RunS, 0))
		}
	}
	if len(r) == 0 {
		return 0, 0, false
	}
	return median(r), median(t), true
}

// startup is what the record says a job takes in its run besides what the
// offers state: the median, over every run of a fleet the offers state a run
// for, of the run measured less the run stated. The offers state the time of
// the application, and a run is measured from the job's start in the cluster,
// with the start of its containers. 0 while no such fleet has run.
func startup(fleets []Candidate, tries []Try) float64 {
	said := map[string]float64{}
	for _, c := range fleets {
		if c.Seconds > 0 {
			said[c.Fleet.String()] = c.Seconds
		}
	}
	var d []float64
	for _, x := range tries {
		if s, ok := said[x.Fleet.String()]; ok && x.Outcome == "delivered" && x.RunS > 0 {
			d = append(d, x.RunS-s)
		}
	}
	if len(d) == 0 {
		return 0
	}
	return median(d)
}

// unrun are the times of fleets that have not run, for an estimator that
// learns times: the run the offers state with what runs on record took
// besides (startup), and around it what fleets that did run took to be ready
// and were billed after. A fleet that has not run is then not preferred to
// one that has only because its time is stated and the other's is measured.
func unrun(fleets []Candidate, tries []Try) []Estimate {
	out := stated(fleets)
	ready, tail, ok := around(tries)
	if !ok {
		return out
	}
	more := startup(fleets, tries)
	for i := range out {
		run := max(out[i].Seconds-Overhead.Seconds()+more, 1)
		out[i].Seconds, out[i].BilledS = ready+run, ready+run+tail
	}
	return out
}

func rows(q Query, row func(at time.Time) []Estimate) [][]Estimate {
	out := make([][]Estimate, len(q.At))
	for i, at := range q.At {
		out[i] = row(at)
	}
	return out
}

// Stated reads nothing from the record: every fleet is taken to come, in
// the time the offers state. It is what a price list says.
type Stated struct{}

func (Stated) Name() string { return "stated" }
func (Stated) Estimate(q Query) ([][]Estimate, error) {
	return rows(q, func(time.Time) []Estimate { return stated(q.Fleets) }), nil
}

// Outage reads supply from the record by instance type (Supply): a type
// that was just refused is out for about as long again as it has been, and
// one that just came is there in the same way. Times are the offers'.
type Outage struct{}

func (Outage) Name() string { return "outage" }
func (Outage) Estimate(q Query) ([][]Estimate, error) {
	return rows(q, func(at time.Time) []Estimate {
		out := stated(q.Fleets)
		for i, c := range q.Fleets {
			out[i].Chance = chance(q.Tries, c.Fleet, at)
		}
		return out
	}), nil
}

// seen is one request on record as it bears on one instance type.
type seen struct {
	at   time.Time
	came bool
}

// sightings are the requests that say something of a type's supply, oldest
// first: a fleet that ran counts for every type in it, and one that did not
// come counts against the types named as short.
func sightings(tries []Try, typ string) []seen {
	var out []seen
	for _, t := range tries {
		if t.Fleet.Counts()[typ] == 0 || t.Outcome == "cancelled" {
			continue
		}
		if t.Outcome == "delivered" {
			out = append(out, seen{t.At, true})
			continue
		}
		for _, s := range t.Short {
			if s == typ {
				out = append(out, seen{t.At, false})
				break
			}
		}
	}
	return out
}

// ran is one run of a fleet on record: request to the job's end, and the
// seconds billed.
type ran struct {
	at              time.Time
	seconds, billed float64
}

// runs are the times on record of exactly a fleet, oldest first. A record
// written before the times were kept has none.
func runs(tries []Try, f Fleet) []ran {
	var out []ran
	k := f.String()
	for _, t := range tries {
		if t.Outcome == "delivered" && t.RunS > 0 && t.Fleet.String() == k {
			out = append(out, ran{t.At, t.ReadyS + t.RunS, max(t.Seconds, t.ReadyS+t.RunS)})
		}
	}
	return out
}

func median(v []float64) float64 {
	s := append([]float64(nil), v...)
	sort.Float64s(s)
	if n := len(s); n%2 == 1 {
		return s[n/2]
	} else {
		return (s[n/2-1] + s[n/2]) / 2
	}
}

// Median reads the last Window requests on record, by count. The chance a
// type comes is the share of them that came, with one more that did: a type
// never asked for is taken to come, so that it is tried. A fleet's chance
// is its scarcest type's. Its times are the medians of its last Window
// runs. Until it has run they are the offers' run, with what the fleets
// that did run took around theirs (unrun).
//
// The age of a request counts for nothing: a type refused eight times stays
// unlikely until it is asked for again and comes.
type Median struct {
	Window int // 0 is 8
}

func (Median) Name() string { return "median" }
func (m Median) Estimate(q Query) ([][]Estimate, error) {
	w := m.Window
	if w <= 0 {
		w = window
	}
	share := map[string]float64{}
	row := unrun(q.Fleets, q.Tries)
	for i, c := range q.Fleets {
		p := 1.0
		for _, g := range c.Fleet {
			if _, ok := share[g.Type]; !ok {
				s := sightings(q.Tries, g.Type)
				s = s[max(0, len(s)-w):]
				came := 0
				for _, x := range s {
					if x.came {
						came++
					}
				}
				share[g.Type] = float64(came+1) / float64(len(s)+1)
			}
			p = min(p, share[g.Type])
		}
		row[i].Chance = p
		if r := runs(q.Tries, c.Fleet); len(r) > 0 {
			r = r[max(0, len(r)-w):]
			var secs, billed []float64
			for _, x := range r {
				secs, billed = append(secs, x.seconds), append(billed, x.billed)
			}
			row[i].Seconds, row[i].BilledS, row[i].Known = median(secs), median(billed), true
		}
	}
	return rows(q, func(time.Time) []Estimate { return append([]Estimate(nil), row...) }), nil
}

// Recent reads the whole record with each request weighted by its age: a
// request HalfLife old counts half as much as one just made. The chance a
// type comes is the weighted share that came, with one more that did, so a
// type that was refused is believed in again as its refusals age. Times are
// the weighted means of a fleet's runs, and until it has run the offers' run
// with what the fleets that did run took around theirs (unrun).
type Recent struct {
	HalfLife time.Duration // 0 is one hour
}

func (Recent) Name() string { return "recent" }
func (r Recent) Estimate(q Query) ([][]Estimate, error) {
	half := r.HalfLife
	if half <= 0 {
		half = time.Hour
	}
	weight := func(at, then time.Time) float64 {
		return math.Pow(0.5, max(at.Sub(then), 0).Seconds()/half.Seconds())
	}
	return rows(q, func(at time.Time) []Estimate {
		share := map[string]float64{}
		row := unrun(q.Fleets, q.Tries)
		for i, c := range q.Fleets {
			p := 1.0
			for _, g := range c.Fleet {
				if _, ok := share[g.Type]; !ok {
					came, all := 0.0, 0.0
					for _, x := range sightings(q.Tries, g.Type) {
						w := weight(at, x.at)
						all += w
						if x.came {
							came += w
						}
					}
					share[g.Type] = (came + 1) / (all + 1)
				}
				p = min(p, share[g.Type])
			}
			row[i].Chance = p
			secs, billed, all := 0.0, 0.0, 0.0
			for _, x := range runs(q.Tries, c.Fleet) {
				w := weight(at, x.at)
				secs, billed, all = secs+w*x.seconds, billed+w*x.billed, all+w
			}
			if all > 0 {
				row[i].Seconds, row[i].BilledS, row[i].Known = secs/all, billed/all, true
			}
		}
		return row
	}), nil
}

// Program is an estimator that is a program: a model in any language. It is
// run once for each query with the query as JSON on its standard input
// (programQuery) and writes its estimates as JSON to its standard output
// (programAnswer). It is given the whole record each time and keeps nothing
// itself, so there is no state of its own to save or to lose.
type Program struct {
	Argv    []string
	Dir     string        // where it is run; empty is here
	Timeout time.Duration // 0 is 30 s
}

// programQuery is what a program estimator reads.
type programQuery struct {
	// At are the moments asked about, the first of them now.
	At     []time.Time    `json:"at"`
	Fleets []programFleet `json:"fleets"`
	// Tries is every request this provisioner has made, oldest first.
	Tries []Try `json:"tries"`
	// OverheadS is what a fleet is taken to cost in time besides the run
	// when nothing is known of it.
	OverheadS float64 `json:"overhead_s"`
}

type programFleet struct {
	Fleet        Fleet   `json:"fleet"`
	PricePerHour float64 `json:"price_per_hour"`
	// Seconds is the run the offers state for the fleet; 0 is not known.
	Seconds   float64 `json:"seconds,omitempty"`
	AsWritten bool    `json:"as_written,omitempty"`
}

// programAnswer is what a program estimator writes: for each moment, an
// estimate for each fleet, in the order asked.
type programAnswer struct {
	Estimates [][]Estimate `json:"estimates"`
}

func (p Program) Name() string { return "program: " + strings.Join(p.Argv, " ") }

func (p Program) Estimate(q Query) ([][]Estimate, error) {
	if len(p.Argv) == 0 {
		return nil, errors.New("estimate_program names no program")
	}
	in := programQuery{At: q.At, Tries: q.Tries, OverheadS: Overhead.Seconds()}
	if in.Tries == nil {
		in.Tries = []Try{}
	}
	for _, c := range q.Fleets {
		in.Fleets = append(in.Fleets, programFleet{Fleet: c.Fleet, PricePerHour: c.PricePerHour, Seconds: c.Seconds, AsWritten: c.AsWritten})
	}
	blob, err := json.Marshal(in)
	if err != nil {
		return nil, err
	}
	limit := p.Timeout
	if limit <= 0 {
		limit = 30 * time.Second
	}
	ctx, cancel := context.WithTimeout(context.Background(), limit)
	defer cancel()
	cmd := exec.CommandContext(ctx, p.Argv[0], p.Argv[1:]...)
	cmd.Dir = p.Dir
	cmd.Stdin = bytes.NewReader(blob)
	var out, errOut bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &errOut
	// A program stopped at the limit may leave a child holding its output
	// open: it is not waited for.
	cmd.WaitDelay = time.Second
	if err := cmd.Run(); err != nil {
		if ctx.Err() != nil {
			return nil, fmt.Errorf("%s gave no answer in %s", p.Argv[0], limit)
		}
		return nil, fmt.Errorf("%s: %w: %s", p.Argv[0], err, lastLine(errOut.String()))
	}
	var a programAnswer
	if err := json.Unmarshal(out.Bytes(), &a); err != nil {
		return nil, fmt.Errorf("%s: its answer is not the JSON asked for: %w", p.Argv[0], err)
	}
	return a.Estimates, nil
}

func lastLine(s string) string {
	lines := strings.Split(strings.TrimSpace(s), "\n")
	return lines[len(lines)-1]
}

// checked is an estimator's answer if it can be used: a row for each
// moment, an estimate for each fleet, a chance between 0 and 1, and times
// that are positive numbers.
func checked(q Query, rows [][]Estimate) error {
	if len(rows) != len(q.At) {
		return fmt.Errorf("estimates for %d moments, %d asked about", len(rows), len(q.At))
	}
	for _, row := range rows {
		if len(row) != len(q.Fleets) {
			return fmt.Errorf("estimates for %d fleets, %d asked about", len(row), len(q.Fleets))
		}
		for i, e := range row {
			for _, v := range []float64{e.Chance, e.Seconds, e.BilledS} {
				if math.IsNaN(v) || math.IsInf(v, 0) {
					return fmt.Errorf("%s: an estimate that is not a number", q.Fleets[i].Fleet)
				}
			}
			if e.Chance < 0 || e.Chance > 1 || e.Seconds <= 0 || e.BilledS <= 0 {
				return fmt.Errorf("%s: chance %g, %g s, %g s billed: a chance is between 0 and 1 and a time is more than 0",
					q.Fleets[i].Fleet, e.Chance, e.Seconds, e.BilledS)
			}
		}
	}
	return nil
}

// estimate asks an estimator and falls back on Outage, which cannot fail,
// when it gives no answer that can be used. note says so; it is empty when
// the estimator's own answer is used.
func estimate(e Estimator, q Query) (rows [][]Estimate, by, note string) {
	if e == nil {
		e = Outage{}
	}
	rows, err := e.Estimate(q)
	if err == nil {
		err = checked(q, rows)
	}
	if err == nil {
		return rows, e.Name(), ""
	}
	rows, _ = Outage{}.Estimate(q)
	return rows, Outage{}.Name(), fmt.Sprintf("the estimator %q gave no estimate that can be used (%v); outage was used", e.Name(), err)
}
