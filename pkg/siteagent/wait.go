package siteagent

import (
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"

	"github.com/converged-computing/fluxq/pkg/protocol"
)

// How long would a new job wait here? Only the site can say: it is the one
// place that sees everybody's jobs. The agent works out an estimate on each
// pull and reports it; the control plane uses it to choose between sites and
// never tries to manage the queue itself.
//
// The estimate is deliberately simple and conservative. It plays the queue
// forward first come, first served, on whole nodes, using each job's time
// limit as how long it will run. A real scheduler usually does better (jobs
// end before their limit, and small jobs are backfilled), so a job will
// rarely wait longer than this says. It needs nothing from the scheduler but
// its list of jobs, so it is the same for any scheduler.

// Queuer is a Backend that can say what is running and waiting at the site.
type Queuer interface {
	Queue() (QueueState, error)
}

// QueueState is the site's queue at one moment, for every user.
type QueueState struct {
	Nodes int // nodes that are up
	Free  int // of those, nodes the scheduler lists as free
	// Jobs are the running jobs and then the pending ones, the pending in
	// the order the scheduler will consider them.
	Jobs []QueueJob
}

type QueueJob struct {
	Running bool
	Nodes   int
	// Seconds is how long the job has left (running) or may run (pending),
	// by its time limit. Zero is a job with no limit.
	Seconds float64
}

const (
	// unlimitedS stands in for the run time of a job that has no time limit.
	// Nothing better is known about it; an hour keeps one such job from
	// making a site look either empty or closed.
	unlimitedS = 3600
	// maxQueueJobs bounds how much of a very deep queue is read and played
	// forward. Past this depth the answer is "a long time" either way.
	maxQueueJobs = 4096
	// maxWaitS caps a reported wait (30 days).
	maxWaitS = 30 * 24 * 3600
)

type ending struct {
	at    float64 // seconds from now
	nodes int
}

// waitSim is the queue being played forward.
type waitSim struct {
	t       float64  // seconds from now
	free    int      // nodes free at t
	running []ending // sorted, earliest first
}

// until advances time to when n nodes are free. It reports false when that
// can never happen (n is more than the site has).
func (s *waitSim) until(n int) bool {
	for s.free < n {
		if len(s.running) == 0 {
			return false
		}
		e := s.running[0]
		s.running = s.running[1:]
		if e.at > s.t {
			s.t = e.at
		}
		s.free += e.nodes
	}
	return true
}

func (s *waitSim) start(nodes int, seconds float64) {
	s.free -= nodes
	e := ending{at: s.t + seconds, nodes: nodes}
	i := sort.Search(len(s.running), func(i int) bool { return s.running[i].at > e.at })
	s.running = append(s.running, ending{})
	copy(s.running[i+1:], s.running[i:])
	s.running[i] = e
}

func runFor(seconds float64) float64 {
	if seconds <= 0 {
		return unlimitedS
	}
	return seconds
}

// EstimateWait is how many seconds a job submitted now would wait for each of
// the given node counts. A count the site can never provide gets -1.
func EstimateWait(q QueueState, shapes []int) []int {
	s := waitSim{free: q.Free}
	for _, j := range q.Jobs {
		if j.Running {
			s.running = append(s.running, ending{at: runFor(j.Seconds), nodes: max(j.Nodes, 1)})
		}
	}
	sort.Slice(s.running, func(i, k int) bool { return s.running[i].at < s.running[k].at })
	for _, j := range q.Jobs {
		if j.Running {
			continue
		}
		n := max(j.Nodes, 1)
		if n > q.Nodes {
			continue // the scheduler can never start it; it holds nobody up
		}
		if !s.until(n) {
			continue
		}
		s.start(n, runFor(j.Seconds))
	}
	out := make([]int, len(shapes))
	for i, n := range shapes {
		if n > q.Nodes || n < 1 {
			out[i] = -1
			continue
		}
		probe := waitSim{t: s.t, free: s.free, running: append([]ending(nil), s.running...)}
		if !probe.until(n) {
			out[i] = -1
			continue
		}
		out[i] = int(math.Min(math.Ceil(probe.t), maxWaitS))
	}
	return out
}

// waitShapes are the node counts a wait is reported for: 1, 2, 4, ... and the
// whole site. The control plane reads the estimate for the smallest one that
// is at least as large as the job.
func waitShapes(nodes int) []int {
	var shapes []int
	for n := 1; n < nodes; n *= 2 {
		shapes = append(shapes, n)
	}
	if nodes > 0 {
		shapes = append(shapes, nodes)
	}
	return shapes
}

// WaitBuckets is the queue's first-come-first-served estimate in the form a
// heartbeat carries.
func WaitBuckets(q QueueState) []protocol.ETABucket {
	return waitBuckets(q, FCFS{}, nil)
}

func waitBuckets(q QueueState, est WaitEstimator, seen []WaitObservation) []protocol.ETABucket {
	shapes := waitShapes(q.Nodes)
	waits := est.Estimate(q, shapes, seen)
	out := make([]protocol.ETABucket, 0, len(shapes))
	for i, n := range shapes {
		if i < len(waits) && waits[i] >= 0 {
			out = append(out, protocol.ETABucket{Nodes: n, EstWaitS: min(waits[i], maxWaitS)})
		}
	}
	return out
}

// waitFor reads an estimate for a job of the given size: the one for the
// smallest size listed that is at least as large.
func waitFor(buckets []protocol.ETABucket, nodes int) (seconds int, known bool) {
	best := -1
	for i, b := range buckets {
		if b.Nodes >= nodes && (best < 0 || b.Nodes < buckets[best].Nodes) {
			best = i
		}
	}
	if best < 0 {
		return 0, false
	}
	return buckets[best].EstWaitS, true
}

// Queue reads the instance's resources and every user's active jobs.
func (f Flux) Queue() (QueueState, error) {
	var q QueueState
	count := func(state string) (nodes, cores int, err error) {
		out, err := f.run(nil, "resource", "list", "-n", "-s", state, "-o", "{nnodes} {ncores}")
		if err != nil {
			return 0, 0, err
		}
		// One line per group of like nodes.
		for _, line := range strings.Split(strings.TrimSpace(string(out)), "\n") {
			var n, c int
			if _, err := fmt.Sscan(line, &n, &c); err != nil {
				continue
			}
			nodes, cores = nodes+n, cores+c
		}
		return nodes, cores, nil
	}
	nodes, cores, err := count("up")
	if err != nil {
		return q, err
	}
	free, _, err := count("free")
	if err != nil {
		return q, err
	}
	q.Nodes, q.Free = nodes, free
	perNode := 1
	if nodes > 0 && cores >= nodes {
		perNode = cores / nodes
	}
	out, err := f.run(nil, "jobs", "-A", "--filter=pending,running", "--no-header",
		"-c", strconv.Itoa(maxQueueJobs), "-o", "{state}|{nnodes}|{ncores}|{duration}|{t_remaining}")
	if err != nil {
		return q, err
	}
	var pending []QueueJob
	for _, line := range strings.Split(strings.TrimSpace(string(out)), "\n") {
		f := strings.Split(strings.TrimSpace(line), "|")
		if len(f) != 5 {
			continue
		}
		j := QueueJob{Running: f[0] == "RUN" || f[0] == "CLEANUP"}
		// A job that asked for cores and not nodes has no node count until
		// it runs; it will take at least this many.
		if n, err := strconv.Atoi(f[1]); err == nil && n > 0 {
			j.Nodes = n
		} else if c, err := strconv.Atoi(f[2]); err == nil && c > 0 {
			j.Nodes = (c + perNode - 1) / perNode
		} else {
			j.Nodes = 1
		}
		limit, _ := strconv.ParseFloat(f[3], 64)
		if j.Running {
			if limit > 0 {
				left, _ := strconv.ParseFloat(f[4], 64)
				j.Seconds = math.Max(left, 1)
			}
			q.Jobs = append(q.Jobs, j)
		} else {
			j.Seconds = limit
			pending = append(pending, j)
		}
	}
	q.Jobs = append(q.Jobs, pending...)
	return q, nil
}
