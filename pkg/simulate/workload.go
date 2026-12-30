package simulate

import (
	"bufio"
	"encoding/json"
	"fmt"
	"math"
	"math/rand"
	"os"
	"strconv"
	"strings"
	"time"
)

// Arrival is one job of the work sent through the control plane.
type Arrival struct {
	At    time.Duration // after the start of the run
	Nodes int
	Cores int // per node
	Limit time.Duration
	Run   time.Duration
	// User is whose job it is, an index into the workload's users. Terms
	// says the job carries that user's terms: Bid, the most they pay for it
	// (0: no limit), WaitWeight, what a second of it waiting costs them, and
	// MaxWaitS, the longest stated wait they accept (0: no limit).
	User       int
	Terms      bool
	Bid        float64
	WaitWeight float64
	MaxWaitS   float64
}

// generator draws jobs from a LoadSpec.
type generator struct {
	spec LoadSpec
	rng  *rand.Rand
	max  int
}

func newGenerator(spec LoadSpec, rng *rand.Rand, maxNodes int) *generator {
	return &generator{spec: spec, rng: rng, max: maxNodes}
}

// gap is the time to the next arrival.
func (g *generator) gap() time.Duration {
	d := time.Duration(g.rng.ExpFloat64() * float64(g.spec.Every.D()))
	return max(d, time.Second)
}

// job draws a node count, a run time and the time limit asked for. Run times
// are exponential around the mean, kept between half a minute and ten times
// the mean; the limit is the run time multiplied up and rounded up to a
// whole minute, as people write them.
func (g *generator) job() (nodes int, run, limit time.Duration) {
	nodes = g.spec.Nodes[g.rng.Intn(len(g.spec.Nodes))]
	mean := float64(g.spec.Runtime.D())
	r := math.Min(math.Max(g.rng.ExpFloat64()*mean, float64(30*time.Second)), 10*mean)
	run = time.Duration(r).Round(time.Second)
	limit = time.Duration(float64(run) * g.spec.LimitFactor)
	limit = ((limit + time.Minute - 1) / time.Minute) * time.Minute
	return nodes, run, limit
}

// arrivals is the whole workload of a scenario, in order of arrival.
func (sc Scenario) arrivals() ([]Arrival, error) {
	out, err := sc.work()
	if err != nil || len(sc.Workload.Users) == 0 {
		return out, err
	}
	// Whose each job is comes from its own stream of random numbers, so
	// that adding users does not change the work.
	rng := rand.New(rand.NewSource(sc.Seed ^ 0x75e125))
	total := 0.0
	for _, u := range sc.Workload.Users {
		total += u.Share
	}
	for i := range out {
		a := &out[i]
		pick := rng.Float64() * total
		for k, u := range sc.Workload.Users {
			if a.User = k; pick < u.Share {
				break
			}
			pick -= u.Share
		}
		u := sc.Workload.Users[a.User]
		a.Terms, a.WaitWeight, a.MaxWaitS = true, u.WaitValuePerHour/3600, u.MaxWait.D().Seconds()
		a.Bid = u.BidPerNodeHour * float64(a.Nodes) * a.Limit.Hours()
	}
	return out, nil
}

// work is the jobs of a scenario, in order of arrival, before they are
// given to users.
func (sc Scenario) work() ([]Arrival, error) {
	w := sc.Workload
	if w.SWF != "" {
		return readSWF(w.SWF, w.SWFCoresPerNode, w.CoresPerNode, sc.Duration.D(), w.Count)
	}
	// Its own stream of random numbers, so changing a site does not change
	// the work.
	g := newGenerator(w.LoadSpec, rand.New(rand.NewSource(sc.Seed)), 0)
	var out []Arrival
	for at := g.gap(); at < sc.Duration.D(); at += g.gap() {
		if w.Count > 0 && len(out) >= w.Count {
			break
		}
		nodes, run, limit := g.job()
		out = append(out, Arrival{At: at, Nodes: nodes, Cores: w.CoresPerNode, Limit: limit, Run: run})
	}
	return out, nil
}

// readSWF reads a trace in the Standard Workload Format (Feitelson's Parallel
// Workloads Archive): one job per line, whitespace-separated fields, ";" for
// comments. The fields used are 2 (submit time, seconds), 4 (run time), 5
// and 8 (processors allocated and requested) and 9 (requested time). A job
// with no run time or no processors (cancelled before it started) is left
// out. Submit times are taken relative to the first job kept.
func readSWF(path string, coresPerNode, cores int, until time.Duration, count int) ([]Arrival, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var out []Arrival
	first := -1.0
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1<<20), 1<<20)
	for line := 1; sc.Scan(); line++ {
		text := strings.TrimSpace(sc.Text())
		if text == "" || strings.HasPrefix(text, ";") {
			continue
		}
		fields := strings.Fields(text)
		if len(fields) < 9 {
			return nil, fmt.Errorf("%s line %d: %d fields, a Standard Workload Format line has 18", path, line, len(fields))
		}
		num := func(i int) float64 {
			v, err := strconv.ParseFloat(fields[i-1], 64)
			if err != nil {
				return -1
			}
			return v
		}
		submit, run, procs, limit := num(2), num(4), num(8), num(9)
		if procs <= 0 {
			procs = num(5)
		}
		if submit < 0 || run <= 0 || procs <= 0 {
			continue
		}
		if limit < run {
			limit = run // no limit recorded, or the job ran over it
		}
		if first < 0 {
			first = submit
		}
		at := seconds(submit - first)
		if at >= until || (count > 0 && len(out) >= count) {
			break
		}
		out = append(out, Arrival{At: at, Nodes: int(math.Ceil(procs / float64(coresPerNode))), Cores: cores,
			Limit: seconds(math.Ceil(limit)), Run: seconds(math.Ceil(run))})
	}
	if err := sc.Err(); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return out, nil
}

// jobspec is the Flux jobspec for one arrival: whole nodes, each with one
// slot of its cores, the limit as the duration, and how long it really runs
// where a simulated site will find it.
func (a Arrival) jobspec(name string) []byte {
	type res = map[string]any
	doc := res{
		"version": 1,
		"resources": []res{{"type": "node", "count": a.Nodes, "with": []res{{
			"type": "slot", "count": 1, "label": "default",
			"with": []res{{"type": "core", "count": a.Cores}}}}}},
		"tasks": []res{{"command": []string{"simulated"}, "slot": "default", "count": res{"per_slot": 1}}},
		"attributes": res{
			"system": res{"duration": int(a.Limit / time.Second), "job": res{"name": name}},
			"user":   res{RuntimeAttr: int(a.Run / time.Second)},
		},
	}
	if a.Terms {
		terms := res{"weights": res{"price": 1}}
		if a.WaitWeight > 0 {
			terms["weights"].(res)["wait_s"] = a.WaitWeight
		}
		limits := res{}
		if a.Bid > 0 {
			limits["price"] = a.Bid
		}
		if a.MaxWaitS > 0 {
			limits["wait_s"] = a.MaxWaitS
		}
		if len(limits) > 0 {
			terms["limits"] = limits
		}
		doc["attributes"].(res)["user"].(res)["hold"] = terms
	}
	blob, _ := json.Marshal(doc)
	return blob
}
