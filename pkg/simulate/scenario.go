// Package simulate runs the real control plane against sites that are made
// up, on a clock that is moved by hand.
//
// What is real: the manager and its queue, the match engine, the scorer, the
// agent link, the wire protocol's messages, and a real site agent per site
// with its key, its policy file, its signature checks, its wait estimator
// and its decisions. A job is signed, submitted, matched, offered, checked,
// accepted, reported on and finished by the same code that runs in
// production.
//
// What is made up: the sites behind the agents (how long jobs wait and run
// there, whether a cloud has capacity), and the work (when jobs arrive and
// how long they take). Agents and the control plane exchange batches by
// function call instead of over HTTPS, so the transport and its request
// signatures are not exercised here; the test suites do that against real
// schedulers.
//
// This is an instrument for experiments, not a test. Nothing in it stands in
// for a scheduler in the test suites, which use real ones.
package simulate

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"time"

	"sigs.k8s.io/yaml"
)

// Duration is a time.Duration written as text ("90s", "4h") in a scenario.
type Duration time.Duration

func (d Duration) D() time.Duration { return time.Duration(d) }

func (d *Duration) UnmarshalJSON(b []byte) error {
	var text string
	if err := json.Unmarshal(b, &text); err != nil {
		return fmt.Errorf("a duration is written as text such as \"30m\" (got %s)", b)
	}
	v, err := time.ParseDuration(text)
	if err != nil {
		return fmt.Errorf("%q is not a duration such as 30m", text)
	}
	if v < 0 {
		return fmt.Errorf("duration %q is negative", text)
	}
	*d = Duration(v)
	return nil
}

func (d Duration) MarshalJSON() ([]byte, error) { return json.Marshal(time.Duration(d).String()) }

// Scenario is one simulation: the sites, the work, and for how long.
type Scenario struct {
	// Seed makes a run repeatable: the same scenario and seed give the same
	// result, to the byte.
	Seed int64 `json:"seed"`
	// Duration is how long work keeps arriving, in simulated time.
	Duration Duration `json:"duration"`
	// Drain is how much longer the run may go on, after the last arrival,
	// for the jobs already in to finish. Default: 7 days.
	Drain Duration `json:"drain,omitempty"`
	// Tick is the agents' heartbeat interval, and the step of the clock.
	// Default: 30s.
	Tick Duration `json:"tick,omitempty"`
	// Scorer is how the control plane chooses between the sites a job could
	// run on, as `fluxq serve --scorer`: "default", or "cost" with
	// WaitValuePerHour as its --wait-value.
	Scorer           string  `json:"scorer,omitempty"`
	WaitValuePerHour float64 `json:"wait_value_per_hour,omitempty"`
	// Trust is whether the control plane keeps a record of what each site
	// did with the work it took and ranks on it: on (the default) or off.
	// TrustHalfLife is how fast that record fades, as `fluxq serve
	// --trust-half-life` (default 30m), and TrustWindow how many of a site's
	// last jobs it holds, as `--trust-window` (default 12).
	Trust         *bool    `json:"trust,omitempty"`
	TrustHalfLife Duration `json:"trust_half_life,omitempty"`
	TrustWindow   int      `json:"trust_window,omitempty"`
	// TrustFloor: a site where a job is less likely than this to start is
	// held and sent nothing but an occasional try, as `--trust-floor`
	// (default 0.25; -1 never holds a site).
	TrustFloor float64 `json:"trust_floor,omitempty"`

	Sites    []SiteSpec   `json:"sites"`
	Workload WorkloadSpec `json:"workload"`
}

// Site kinds.
const (
	KindQueue    = "queue"
	KindOnDemand = "on-demand"
)

// SiteSpec is one simulated site and the options of the agent in front of it.
type SiteSpec struct {
	Name         string `json:"name"`
	Kind         string `json:"kind"`
	Nodes        int    `json:"nodes"` // a queue site's size; an on-demand site's quota
	CoresPerNode int    `json:"cores_per_node"`
	// PricePerNodeHour is what our work is charged here. It adds up the
	// cost in the report, and when it is not 0 the site's agent tells it to
	// the control plane, as the agent option of the same name does.
	PricePerNodeHour float64 `json:"price_per_node_hour,omitempty"`

	// The agent's options, as in agent.yaml.
	Wait            string   `json:"wait,omitempty"`
	DeclineOverWait Duration `json:"decline_over_wait,omitempty"`
	ReturnAfter     Duration `json:"return_after,omitempty"`

	// For a queue site: its scheduler ("easy", the default, or "fcfs") and
	// the other users' jobs.
	Scheduler  string    `json:"scheduler,omitempty"`
	Background *LoadSpec `json:"background,omitempty"`

	// For an on-demand site. Startup is how long instances usually take to
	// come up. Capacity is the chance that a request for instances is met at
	// all (default 1). A request that is not met is given up on after
	// GiveUpAfter (default 10m) and the job handed back, with RetryAfter as
	// the site's suggestion of when to ask again (default: the control
	// plane's own). During an outage no request is met.
	Startup     Duration `json:"startup,omitempty"`
	Capacity    *float64 `json:"capacity,omitempty"`
	GiveUpAfter Duration `json:"give_up_after,omitempty"`
	RetryAfter  Duration `json:"retry_after,omitempty"`
	Outages     []Window `json:"outages,omitempty"`

	epoch time.Time // when the run began, to place the outages
}

// Window is a stretch of the run, measured from its start.
type Window struct {
	From Duration `json:"from"`
	To   Duration `json:"to"`
}

func (s SiteSpec) manager() string { return "sim-" + s.Kind }

func (s SiteSpec) capacity() float64 {
	if s.Capacity == nil {
		return 1
	}
	return *s.Capacity
}

// LoadSpec describes a stream of jobs drawn at random: arrivals are a
// Poisson process, node counts are picked evenly from a list, run times are
// exponential, and each job asks for a time limit that is its run time
// multiplied up (people over-ask).
type LoadSpec struct {
	Every       Duration `json:"every"`                  // mean time between arrivals
	Nodes       []int    `json:"nodes"`                  // node counts to pick from
	Runtime     Duration `json:"runtime"`                // mean run time
	LimitFactor float64  `json:"limit_factor,omitempty"` // time limit = run time x this (default 2)
}

// WorkloadSpec is the work sent through the control plane. It is either
// drawn at random (the LoadSpec fields) or read from a trace in the Standard
// Workload Format of the Parallel Workloads Archive (SWF), which carries
// real arrival times, run times and requested limits.
type WorkloadSpec struct {
	LoadSpec
	// Count stops after this many jobs. 0: as many as arrive in Duration.
	Count int `json:"count,omitempty"`
	// CoresPerNode is what each job asks for on each node (default 1).
	CoresPerNode int `json:"cores_per_node,omitempty"`
	// MaxAttempts is how many times one signature may start a job at one
	// site (default: fluxq's own default).
	MaxAttempts int `json:"max_attempts,omitempty"`

	// SWF names a trace file, relative to the scenario. Its processor
	// counts become nodes by SWFCoresPerNode (default: one processor is one
	// node). Jobs arriving after Duration are left out.
	SWF             string `json:"swf,omitempty"`
	SWFCoresPerNode int    `json:"swf_cores_per_node,omitempty"`
}

var siteName = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,30}$`)

// Load reads a scenario file. A key it does not know is an error.
func Load(path string) (Scenario, error) {
	var sc Scenario
	blob, err := os.ReadFile(path)
	if err != nil {
		return sc, err
	}
	if err := yaml.UnmarshalStrict(blob, &sc); err != nil {
		return sc, fmt.Errorf("%s: %w", path, err)
	}
	if sc.Workload.SWF != "" && !filepath.IsAbs(sc.Workload.SWF) {
		sc.Workload.SWF = filepath.Join(filepath.Dir(path), sc.Workload.SWF)
	}
	if err := sc.check(); err != nil {
		return sc, fmt.Errorf("%s: %w", path, err)
	}
	return sc, nil
}

// check fills in the defaults and refuses a scenario that cannot be run.
func (sc *Scenario) check() error {
	if sc.Duration <= 0 {
		return errors.New("duration must be set (how long work keeps arriving)")
	}
	if sc.Tick == 0 {
		sc.Tick = Duration(30 * time.Second)
	}
	if sc.Tick.D() < time.Second || sc.Tick.D() > time.Hour {
		return errors.New("tick must be between 1s and 1h (it is the agents' heartbeat interval)")
	}
	if sc.Drain == 0 {
		sc.Drain = Duration(7 * 24 * time.Hour)
	}
	switch sc.Scorer {
	case "":
		sc.Scorer = "default"
		fallthrough
	case "default":
		if sc.WaitValuePerHour != 0 {
			return errors.New("wait_value_per_hour is for scorer: cost")
		}
	case "cost":
		if sc.WaitValuePerHour < 0 {
			return errors.New("wait_value_per_hour cannot be negative")
		}
	default:
		return fmt.Errorf("scorer %q (want default or cost)", sc.Scorer)
	}
	if sc.Trust == nil {
		on := true
		sc.Trust = &on
	}
	if sc.TrustHalfLife < 0 || sc.TrustWindow < 0 || (!*sc.Trust && (sc.TrustHalfLife != 0 || sc.TrustWindow != 0)) {
		return errors.New("trust_half_life and trust_window must be positive, and are for trust: on")
	}
	if len(sc.Sites) == 0 {
		return errors.New("no sites")
	}
	seen := map[string]bool{}
	for i := range sc.Sites {
		s := &sc.Sites[i]
		if !siteName.MatchString(s.Name) {
			return fmt.Errorf("site %d: name %q must be lowercase letters, digits, '_' or '-'", i+1, s.Name)
		}
		if seen[s.Name] {
			return fmt.Errorf("two sites are named %q", s.Name)
		}
		seen[s.Name] = true
		where := "site " + s.Name + ": "
		if s.Nodes <= 0 || s.Nodes > 100000 {
			return errors.New(where + "nodes must be between 1 and 100000")
		}
		if s.CoresPerNode <= 0 {
			s.CoresPerNode = 1
		}
		if s.PricePerNodeHour < 0 {
			return errors.New(where + "price_per_node_hour cannot be negative")
		}
		switch s.Wait {
		case "":
			s.Wait = "fcfs"
		case "fcfs", "windowed":
		default:
			return fmt.Errorf("%swait %q (want fcfs or windowed)", where, s.Wait)
		}
		switch s.Kind {
		case KindQueue:
			switch s.Scheduler {
			case "":
				s.Scheduler = "easy"
			case "easy", "fcfs":
			default:
				return fmt.Errorf("%sscheduler %q (want easy or fcfs)", where, s.Scheduler)
			}
			if s.Startup != 0 || s.Capacity != nil || s.GiveUpAfter != 0 || s.RetryAfter != 0 || len(s.Outages) > 0 {
				return errors.New(where + "startup, capacity, give_up_after, retry_after and outages are for an on-demand site")
			}
			if b := s.Background; b != nil {
				if err := b.check(s.Nodes); err != nil {
					return fmt.Errorf("%sbackground: %w", where, err)
				}
			}
		case KindOnDemand:
			if s.Scheduler != "" || s.Background != nil {
				return errors.New(where + "scheduler and background are for a queue site")
			}
			if c := s.capacity(); c < 0 || c > 1 {
				return errors.New(where + "capacity is a probability, between 0 and 1")
			}
			if s.GiveUpAfter == 0 {
				s.GiveUpAfter = Duration(10 * time.Minute)
			}
			for _, w := range s.Outages {
				if w.To <= w.From {
					return errors.New(where + "an outage must end after it begins")
				}
			}
		default:
			return fmt.Errorf("%skind %q (want %s or %s)", where, s.Kind, KindQueue, KindOnDemand)
		}
	}
	w := &sc.Workload
	if w.CoresPerNode <= 0 {
		w.CoresPerNode = 1
	}
	if w.Count < 0 || w.MaxAttempts < 0 {
		return errors.New("workload: count and max_attempts cannot be negative")
	}
	if w.SWF != "" {
		if w.Every != 0 || len(w.Nodes) > 0 || w.Runtime != 0 || w.LimitFactor != 0 {
			return errors.New("workload: give a trace (swf) or a random load (every, nodes, runtime), not both")
		}
		if w.SWFCoresPerNode <= 0 {
			w.SWFCoresPerNode = 1
		}
		return nil
	}
	if w.SWFCoresPerNode != 0 {
		return errors.New("workload: swf_cores_per_node needs swf")
	}
	largest := 0
	for _, s := range sc.Sites {
		largest = max(largest, s.Nodes)
	}
	if err := w.LoadSpec.check(largest); err != nil {
		return fmt.Errorf("workload: %w", err)
	}
	return nil
}

func (l *LoadSpec) check(siteNodes int) error {
	if l.Every <= 0 {
		return errors.New("every must be set (the mean time between arrivals)")
	}
	if l.Runtime <= 0 {
		return errors.New("runtime must be set (the mean run time)")
	}
	if len(l.Nodes) == 0 {
		return errors.New("nodes must list at least one node count")
	}
	for _, n := range l.Nodes {
		if n <= 0 || n > siteNodes {
			return fmt.Errorf("a job of %d nodes cannot run anywhere it is meant for (largest: %d)", n, siteNodes)
		}
	}
	if l.LimitFactor == 0 {
		l.LimitFactor = 2
	}
	if l.LimitFactor < 1 {
		return errors.New("limit_factor must be at least 1 (a job cannot run past its limit)")
	}
	return nil
}
