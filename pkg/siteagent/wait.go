package siteagent

import (
	"math"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/converged-computing/fluxq/pkg/protocol"
)

// How long would a new job wait here? Only the site can say: it is the one
// place that sees everybody's jobs. The agent works out an estimate on each
// pull and reports it; the control plane uses it to choose between sites and
// never tries to manage the queue itself.
//
// The estimate plays the queue forward the way a backfilling scheduler does,
// on whole nodes: each waiting job, in the order the scheduler will consider
// it, gets the earliest time at which the nodes it needs are free for as long
// as its time limit, without moving any job ahead of it (conservative
// backfill). The new job is then placed the same way, so a short small job
// is seen to start in a gap that the jobs ahead of it leave open. Each queue
// is played on its own nodes. What it does not know is that jobs end before
// their time limit, so a job will rarely wait longer than this says; the
// windowed estimator (decide.go) corrects for that from what it sees. It
// needs nothing from the scheduler but its list of jobs.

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
	// ProbeS is the time limit of the new job the estimate is for. Zero is
	// a job with no limit, which fits no gap and so goes behind everything.
	ProbeS int
	// ByQueue is the nodes of each of the site's queues, where it has
	// queues that divide its nodes (Nodes and Free are then the totals), and
	// Default the queue a job that names none is put in.
	ByQueue map[string]QueueNodes
	Default string
}

// QueueNodes is the nodes of one queue.
type QueueNodes struct{ Nodes, Free int }

// only is the state of one queue alone.
func (q QueueState) only(name string) QueueState {
	out := QueueState{Nodes: q.ByQueue[name].Nodes, Free: q.ByQueue[name].Free, ProbeS: q.ProbeS}
	for _, j := range q.Jobs {
		if j.Queue == name {
			out.Jobs = append(out.Jobs, j)
		}
	}
	return out
}

type QueueJob struct {
	Running bool
	Nodes   int
	Queue   string // the queue it is in, where the site has queues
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
	// forward. (A production site was seen with more than 4096 waiting.)
	maxQueueJobs = 20000
	// maxWaitS caps a reported wait (30 days).
	maxWaitS = 30 * 24 * 3600
)

// profile is how many nodes are free from now on: free[i] from at[i] until
// at[i+1], and the last for ever. at[0] is 0.
type profile struct {
	at   []float64
	free []int
}

// cut makes t a point of the profile and returns its index.
func (p *profile) cut(t float64) int {
	i := sort.SearchFloat64s(p.at, t)
	if i < len(p.at) && p.at[i] == t {
		return i
	}
	p.at = append(p.at, 0)
	copy(p.at[i+1:], p.at[i:])
	p.at[i] = t
	p.free = append(p.free, 0)
	copy(p.free[i+1:], p.free[i:])
	p.free[i] = p.free[i-1]
	return i
}

// earliest is the first time n nodes are free for seconds (for ever, when
// seconds is not positive). It reports false when that never happens.
func (p *profile) earliest(n int, seconds float64) (float64, bool) {
	for i := 0; i < len(p.at); i++ {
		ok := true
		for j := i; j < len(p.at); j++ {
			if seconds > 0 && p.at[j] >= p.at[i]+seconds {
				break
			}
			if p.free[j] < n {
				i, ok = j, false // no start before the end of this dip can work
				break
			}
		}
		if ok {
			return p.at[i], true
		}
	}
	return 0, false
}

// take removes n nodes from start for seconds.
func (p *profile) take(start float64, n int, seconds float64) {
	i := p.cut(start)
	j := p.cut(start + seconds)
	for k := i; k < j; k++ {
		p.free[k] -= n
	}
}

func runFor(seconds float64) float64 {
	if seconds <= 0 {
		return unlimitedS
	}
	return seconds
}

// EstimateWait is how many seconds a job submitted now, with a time limit of
// q.ProbeS, would wait for each of the given node counts. A count the site
// can never provide gets -1.
func EstimateWait(q QueueState, shapes []int) []int {
	return placed(q).waits(q, shapes)
}

// placed is the site's free nodes over time once every waiting job has been
// given its place. It does not depend on the job the estimate is for, so it
// is worked out once and asked about many times.
func placed(q QueueState) *profile {
	// Nodes come free as running jobs end.
	ends := map[float64]int{}
	for _, j := range q.Jobs {
		if j.Running {
			ends[runFor(j.Seconds)] += max(j.Nodes, 1)
		}
	}
	p := profile{at: []float64{0}, free: []int{q.Free}}
	times := make([]float64, 0, len(ends))
	for t := range ends {
		times = append(times, t)
	}
	sort.Float64s(times)
	free := q.Free
	for _, t := range times {
		free += ends[t]
		if t <= 0 {
			p.free[0] = free
			continue
		}
		p.at, p.free = append(p.at, t), append(p.free, free)
	}
	// Each waiting job, in order, takes the earliest place it fits.
	for _, j := range q.Jobs {
		if j.Running {
			continue
		}
		n := max(j.Nodes, 1)
		if n > q.Nodes {
			continue // the scheduler can never start it; it holds nobody up
		}
		if at, ok := p.earliest(n, runFor(j.Seconds)); ok {
			p.take(at, n, runFor(j.Seconds))
		}
	}
	return &p
}

// waits is how long a new job with q's time limit would wait, for each size.
func (p *profile) waits(q QueueState, shapes []int) []int {
	out := make([]int, len(shapes))
	for i, n := range shapes {
		out[i] = -1
		if n > q.Nodes || n < 1 {
			continue
		}
		if at, ok := p.earliest(n, float64(q.ProbeS)); ok {
			out[i] = int(math.Min(math.Ceil(at), maxWaitS))
		}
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

// waitLimits are the time limits a wait is reported for, in seconds, and
// then for a job with no limit. A short job fits gaps a long one cannot.
var waitLimits = []int{15 * 60, 3600, 4 * 3600, 12 * 3600, 0}

// WaitBuckets is the estimate from the queue alone, in the form a heartbeat
// carries.
func WaitBuckets(q QueueState) []protocol.ETABucket {
	return waitBuckets(q, FCFS{}, nil)
}

// waitBuckets estimates for each job size and time limit, in each queue. The
// buckets with no partition named are for a job that names no queue.
func waitBuckets(q QueueState, est WaitEstimator, seen []WaitObservation) []protocol.ETABucket {
	var out []protocol.ETABucket
	_, plain := est.(FCFS)
	one := func(partition string, q QueueState) {
		shapes := waitShapes(q.Nodes)
		var p *profile
		if plain {
			p = placed(q) // once for every time limit
		}
		for _, limit := range waitLimits {
			q.ProbeS = limit
			var waits []int
			if plain {
				waits = p.waits(q, shapes)
			} else {
				waits = est.Estimate(q, shapes, seen)
			}
			for i, n := range shapes {
				if i < len(waits) && waits[i] >= 0 {
					out = append(out, protocol.ETABucket{Partition: partition, Nodes: n, WalltimeS: limit, EstWaitS: min(waits[i], maxWaitS)})
				}
			}
		}
	}
	if len(q.ByQueue) == 0 {
		one("", q)
		return out
	}
	names := make([]string, 0, len(q.ByQueue))
	for name := range q.ByQueue {
		names = append(names, name)
	}
	sort.Strings(names)
	if _, ok := q.ByQueue[q.Default]; ok {
		one("", q.only(q.Default))
	}
	// The queues did not account for the site (its jobs name queues its
	// resources do not, say): a job that names none is estimated on the
	// whole site, as if it had no queues, which is better than nothing.
	if len(out) == 0 {
		whole := q
		whole.ByQueue = nil
		one("", whole)
	}
	for _, name := range names {
		one(name, q.only(name))
	}
	return out
}

// waitFor reads an estimate for a job: among those for its queue (or, where
// none names it, those for no queue), the one for the smallest size at least
// as large, and for the shortest time limit at least as long.
func waitFor(buckets []protocol.ETABucket, nodes int, queue string, limitS int) (seconds int, known bool) {
	return protocol.WaitFor(buckets, nodes, queue, limitS)
}

// Queue reads the instance's resources and every user's active jobs.
func (f Flux) Queue() (QueueState, error) {
	q, cores, err := f.queueNodes()
	if err != nil {
		return q, err
	}
	return f.queueJobs(q, cores)
}

// queueNodes reads the site's nodes: how many are up and free, in all and
// in each queue, and which queue a job that names none is put in.
func (f Flux) queueNodes() (q QueueState, cores int, err error) {
	by := map[string]QueueNodes{}
	count := func(state string, free bool) (nodes, cores int, err error) {
		out, err := f.run(nil, "resource", "list", "-n", "-s", state, "-o", "{nnodes} {ncores} {queue}")
		if err != nil {
			// A Flux that cannot list queues with resources: without them.
			if out, err = f.run(nil, "resource", "list", "-n", "-s", state, "-o", "{nnodes} {ncores}"); err != nil {
				return 0, 0, err
			}
		}
		// One line per group of like nodes, with the queues they are in.
		for _, line := range strings.Split(strings.TrimSpace(string(out)), "\n") {
			fields := strings.Fields(line)
			if len(fields) < 2 {
				continue
			}
			n, err1 := strconv.Atoi(fields[0])
			c, err2 := strconv.Atoi(fields[1])
			if err1 != nil || err2 != nil {
				continue
			}
			nodes, cores = nodes+n, cores+c
			if len(fields) > 2 {
				for _, name := range strings.Split(fields[2], ",") {
					if name = strings.TrimSpace(name); name == "" {
						continue
					}
					qn := by[name]
					if free {
						qn.Free += n
					} else {
						qn.Nodes += n
					}
					by[name] = qn
				}
			}
		}
		return nodes, cores, nil
	}
	nodes, cores, err := count("up", false)
	if err != nil {
		return q, 0, err
	}
	free, _, err := count("free", true)
	if err != nil {
		return q, 0, err
	}
	q.Nodes, q.Free = nodes, free
	if len(by) > 0 {
		q.ByQueue = by
		// The queue of a job that names none. Where the site sets no
		// default, the largest stands in for it.
		if out, err := f.run(nil, "config", "get", "--default=", "policy.jobspec.defaults.system.queue"); err == nil {
			q.Default = strings.Trim(strings.TrimSpace(string(out)), `"`)
		}
		if _, ok := by[q.Default]; !ok {
			q.Default = ""
			for name, qn := range by {
				if q.Default == "" || qn.Nodes > by[q.Default].Nodes || (qn.Nodes == by[q.Default].Nodes && name < q.Default) {
					q.Default = name
				}
			}
		}
	}
	return q, cores, nil
}

// queueJobs reads every user's running and waiting jobs into q.
func (f Flux) queueJobs(q QueueState, cores int) (QueueState, error) {
	perNode := 1
	if q.Nodes > 0 && cores >= q.Nodes {
		perNode = cores / q.Nodes
	}
	// Running and waiting jobs are read apart, so that a deep queue cannot
	// crowd the running jobs out of what is read: they are what frees nodes.
	const format = "{state}|{nnodes}|{ncores}|{duration}|{t_remaining}|{priority}|{queue}"
	running, err := f.run(nil, "jobs", "-A", "--filter=running", "--no-header", "-c", strconv.Itoa(4*maxQueueJobs), "-o", format)
	if err != nil {
		return q, err
	}
	waiting, err := f.run(nil, "jobs", "-A", "--filter=pending", "--no-header", "-c", strconv.Itoa(maxQueueJobs), "-o", format)
	if err != nil {
		return q, err
	}
	var pending []QueueJob
	for _, line := range strings.Split(strings.TrimSpace(string(running))+"\n"+strings.TrimSpace(string(waiting)), "\n") {
		f := strings.Split(strings.TrimSpace(line), "|")
		if len(f) != 7 {
			continue
		}
		// A pending job the scheduler is not trying to place holds nobody
		// up: one waiting on a dependency or a limit (DEPEND, PRIORITY), or
		// held by its owner (priority 0). On a production system these are
		// many, and counting them makes the wait look like weeks.
		if f[0] == "DEPEND" || f[0] == "PRIORITY" || (f[0] == "SCHED" && strings.TrimSpace(f[5]) == "0") {
			continue
		}
		j := QueueJob{Running: f[0] == "RUN" || f[0] == "CLEANUP", Queue: strings.TrimSpace(f[6])}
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

// PlannedStart is one waiting job the site's scheduler has planned a start
// time for.
type PlannedStart struct {
	Queue string
	Nodes int
	At    time.Time
}

// Planner is a Backend whose scheduler says when it plans to start jobs that
// are waiting, for every user's jobs.
type Planner interface {
	// PlannedStarts returns those plans, how many jobs are waiting in all,
	// and the site's nodes by queue (as Queue reports them, without jobs).
	PlannedStarts() (plans []PlannedStart, waiting int, site QueueState, err error)
}

// PlannedStarts reads the start time Flux's scheduler has planned for each
// waiting job it has planned one for (annotations.sched.t_estimate). How
// many jobs it plans for is the site's configuration.
func (f Flux) PlannedStarts() ([]PlannedStart, int, QueueState, error) {
	site, _, err := f.queueNodes()
	if err != nil {
		return nil, 0, site, err
	}
	out, err := f.run(nil, "jobs", "-A", "--filter=pending", "--no-header", "-c", strconv.Itoa(maxQueueJobs),
		"-o", "{nnodes}|{queue}|{annotations.sched.t_estimate}")
	if err != nil {
		return nil, 0, site, err
	}
	var plans []PlannedStart
	waiting := 0
	for _, line := range strings.Split(strings.TrimSpace(string(out)), "\n") {
		f := strings.Split(strings.TrimSpace(line), "|")
		if len(f) != 3 {
			continue
		}
		waiting++
		sec, err := strconv.ParseFloat(strings.TrimSpace(f[2]), 64)
		if err != nil || sec <= 0 {
			continue
		}
		n, _ := strconv.Atoi(strings.TrimSpace(f[0]))
		plans = append(plans, PlannedStart{Queue: strings.TrimSpace(f[1]), Nodes: max(n, 1), At: time.Unix(int64(sec), 0).UTC()})
	}
	return plans, waiting, site, nil
}

// minPlanned is how many planned starts a figure is made from at least. With
// fewer for jobs of one size, the figure for the whole queue is used.
const minPlanned = 5

// plannedBuckets turns the scheduler's planned starts into what a heartbeat
// carries: for each queue and job size, the median of how long the scheduler
// plans to make the waiting jobs of that size wait from now. Nothing is
// modelled: with no plans in a queue, nothing is said about it. A new job
// joins behind these, so the figure is nearer "at least" than "about".
func plannedBuckets(plans []PlannedStart, site QueueState, now time.Time) []protocol.ETABucket {
	waits := map[string][]PlannedStart{}
	for _, p := range plans {
		waits[p.Queue] = append(waits[p.Queue], p)
	}
	median := func(ps []PlannedStart) int {
		w := make([]int, len(ps))
		for i, p := range ps {
			w[i] = max(int(p.At.Sub(now)/time.Second), 0)
		}
		sort.Ints(w)
		return min(w[len(w)/2], maxWaitS)
	}
	var out []protocol.ETABucket
	one := func(partition, queue string, nodes int) {
		all := waits[queue]
		if len(all) == 0 {
			return
		}
		prev := 0
		for _, n := range waitShapes(nodes) {
			var like []PlannedStart
			for _, p := range all {
				if p.Nodes > prev && p.Nodes <= n {
					like = append(like, p)
				}
			}
			prev = n
			if len(like) < minPlanned {
				like = all
			}
			out = append(out, protocol.ETABucket{Partition: partition, Nodes: n, EstWaitS: median(like)})
		}
	}
	if len(site.ByQueue) == 0 {
		one("", "", site.Nodes)
		return out
	}
	names := make([]string, 0, len(site.ByQueue))
	for name := range site.ByQueue {
		names = append(names, name)
	}
	sort.Strings(names)
	one("", site.Default, site.ByQueue[site.Default].Nodes)
	for _, name := range names {
		one(name, name, site.ByQueue[name].Nodes)
	}
	return out
}
