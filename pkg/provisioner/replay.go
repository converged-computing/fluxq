package provisioner

import (
	"encoding/csv"
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/converged-computing/fluxq/pkg/protocol"
	"github.com/converged-computing/fluxq/pkg/siteagent"
)

// ReplayCloud is a stand-in cloud whose answers are a real cloud's, read
// from a record of requests that were made of it. A request for a fleet is
// given the outcome of the next recorded request for that same fleet: how
// many instances came, whether the job could be run, and what it cost.
//
// So failures happen where they really happened, and the truth of each is
// known. It rests on one assumption, the same as agentlink.Replay: what a
// request met did not depend on when it was made or on which other requests
// were. It creates nothing and costs nothing.
type ReplayCloud struct {
	// Now is the clock. StartUp is how long a fleet that comes takes to be
	// ready, and RunFor how long a job runs on it.
	Now     func() time.Time
	StartUp time.Duration
	RunFor  time.Duration

	mu     sync.Mutex
	offers []Offer
	rows   map[string][]Attempt // by fleet, in the order they were made
	used   map[string]int
	live   map[string]*replayed
	n      int
}

// Attempt is one recorded request.
type Attempt struct {
	Type     string
	Asked    int
	Supplied int
	Outcome  string // "completed", "no_capacity", "run_failed"
	BilledS  float64
	Dollars  float64
}

type replayed struct {
	a        Attempt
	at       time.Time
	ranAt    time.Time
	released bool
}

// ErrExhausted is a request for a fleet with no recorded request left.
var ErrExhausted = errors.New("the record has no more requests for this fleet")

func NewReplayCloud(offers []Offer, attempts []Attempt) *ReplayCloud {
	c := &ReplayCloud{offers: offers, rows: map[string][]Attempt{}, used: map[string]int{}, live: map[string]*replayed{},
		StartUp: 2 * time.Minute, RunFor: 5 * time.Minute}
	for _, a := range attempts {
		k := Fleet{{a.Type, a.Asked}}.String()
		c.rows[k] = append(c.rows[k], a)
	}
	return c
}

// ReadAttempts reads the record the packing study keeps
// (heuretes-experiments, provisioning/packing/results/aws-hpc7a-attempts.csv): one request a line,
// with the columns requested_utc, results, study, shape, asked, supplied,
// outcome, billed_s, dollars. With studyOnly, the set-up and diagnostic
// requests (study = 0) are left out.
func ReadAttempts(path string, studyOnly bool) ([]Attempt, error) {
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
	for _, need := range []string{"study", "shape", "asked", "supplied", "outcome", "billed_s", "dollars"} {
		if _, ok := col[need]; !ok {
			return nil, fmt.Errorf("%s: no column %q", path, need)
		}
	}
	var out []Attempt
	for {
		row, err := r.Read()
		if err == io.EOF {
			return out, nil
		}
		if err != nil {
			return nil, err
		}
		if studyOnly && row[col["study"]] != "1" {
			continue
		}
		a := Attempt{Outcome: row[col["outcome"]]}
		// The record writes hpc7a.24xlarge as hpc7a-24xlarge.
		if i := strings.IndexByte(row[col["shape"]], '-'); i > 0 {
			a.Type = row[col["shape"]][:i] + "." + row[col["shape"]][i+1:]
		} else {
			a.Type = row[col["shape"]]
		}
		if a.Asked, err = strconv.Atoi(row[col["asked"]]); err != nil {
			return nil, fmt.Errorf("%s: asked: %w", path, err)
		}
		if a.Supplied, err = strconv.Atoi(row[col["supplied"]]); err != nil {
			return nil, fmt.Errorf("%s: supplied: %w", path, err)
		}
		a.BilledS, _ = strconv.ParseFloat(row[col["billed_s"]], 64)
		a.Dollars, _ = strconv.ParseFloat(row[col["dollars"]], 64)
		out = append(out, a)
	}
}

func (c *ReplayCloud) now() time.Time {
	if c.Now != nil {
		return c.Now()
	}
	return time.Now()
}

func (c *ReplayCloud) Name() string    { return "replay" }
func (c *ReplayCloud) Offers() []Offer { return append([]Offer(nil), c.offers...) }

// Left is how many recorded requests for a fleet have not been used.
func (c *ReplayCloud) Left(f Fleet) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.rows[f.String()]) - c.used[f.String()]
}

func (c *ReplayCloud) Request(f Fleet) (string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	k := f.String()
	if c.used[k] >= len(c.rows[k]) {
		return "", fmt.Errorf("%s: %w", k, ErrExhausted)
	}
	a := c.rows[k][c.used[k]]
	c.used[k]++
	c.n++
	id := "replay-" + strconv.Itoa(c.n)
	c.live[id] = &replayed{a: a, at: c.now()}
	return id, nil
}

func (c *ReplayCloud) get(id string) (*replayed, error) {
	r := c.live[id]
	if r == nil {
		return nil, fmt.Errorf("no request %s", id)
	}
	return r, nil
}

// Delivery: a request that was met is ready after StartUp. One that was not
// shows the instances that did come and never says more, as the real cloud
// did: it accepted every request and refused none outright.
func (c *ReplayCloud) Delivery(id string) (Delivery, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	r, err := c.get(id)
	if err != nil {
		return Delivery{}, err
	}
	d := Delivery{Asked: r.a.Asked}
	if r.a.Outcome == "no_capacity" {
		d.Supplied = r.a.Supplied
		return d, nil
	}
	if c.now().Sub(r.at) >= c.StartUp {
		d.Supplied, d.Ready = r.a.Asked, true
	}
	return d, nil
}

func (c *ReplayCloud) Run(id string, _ []byte) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	r, err := c.get(id)
	if err != nil {
		return err
	}
	if r.a.Outcome == "no_capacity" || r.released {
		return errors.New("the fleet is not there to run on")
	}
	r.ranAt = c.now()
	return nil
}

func (c *ReplayCloud) Job(id string) (siteagent.JobStatus, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	r, err := c.get(id)
	if err != nil {
		return siteagent.JobStatus{}, err
	}
	switch {
	case r.ranAt.IsZero():
		return siteagent.JobStatus{State: protocol.WorkPending}, nil
	case c.now().Sub(r.ranAt) < c.RunFor:
		return siteagent.JobStatus{State: protocol.WorkRunning}, nil
	case r.a.Outcome == "run_failed":
		return siteagent.JobStatus{State: protocol.WorkFailed, Cause: siteagent.CauseNode, Detail: "the recorded run failed under the job"}, nil
	}
	return siteagent.JobStatus{State: protocol.WorkCompleted, Exit: &protocol.Exit{}}, nil
}

// Release answers with what the recorded request was billed.
func (c *ReplayCloud) Release(id string) (Bill, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	r, err := c.get(id)
	if err != nil {
		return Bill{}, err
	}
	r.released = true
	return Bill{Seconds: r.a.BilledS, Dollars: r.a.Dollars}, nil
}

// HPC7a are the four sizes of the packing study's EFA arm. Every size is
// sold at the same price an hour, whatever its cores (us-east-2, as read
// for the study).
func HPC7a() []Offer {
	return []Offer{
		{Type: "hpc7a.96xlarge", Cores: 192, PricePerHour: 7.20},
		{Type: "hpc7a.48xlarge", Cores: 96, PricePerHour: 7.20},
		{Type: "hpc7a.24xlarge", Cores: 48, PricePerHour: 7.20},
		{Type: "hpc7a.12xlarge", Cores: 24, PricePerHour: 7.20},
	}
}
