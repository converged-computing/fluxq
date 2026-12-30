package simulate

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"sort"
	"strconv"
	"time"

	"github.com/converged-computing/fluxq/pkg/graph"
	"github.com/converged-computing/fluxq/pkg/jobspec"
	"github.com/converged-computing/fluxq/pkg/protocol"
	"github.com/converged-computing/fluxq/pkg/siteagent"
)

// The simulated sites. Each is a siteagent.Backend, so the agent in front of
// it is the real one and cannot tell: it renders, submits, asks for status
// and reads the queue exactly as it does with Flux or Slurm. What is made up
// is only what happens behind that interface: how long jobs wait and run.
//
// A site keeps its own time and is moved forward lazily, to the simulation's
// clock, whenever the agent calls it. Between calls it replays what would
// have happened (jobs ending, other users' jobs arriving, instances turning
// up) event by event, so its answers do not depend on how often it is asked.

// RuntimeAttr is where a simulated job says how long it really runs, in
// seconds, under attributes.user. A real site finds that out by running the
// job; a simulated one has to be told. The duration in the jobspec is the
// time limit the user asked for, as always.
const RuntimeAttr = "sim_runtime_s"

// simJob is one job at a simulated site: one of ours, or another user's.
type simJob struct {
	id      string
	work    string // empty: another user's job
	attempt int
	nodes   int
	limit   time.Duration // what was asked for
	run     time.Duration // how long it really runs
	state   string        // protocol.Work*
	submit  time.Time
	start   time.Time
	end     time.Time // when it ended, or will

	// on demand
	asked   bool      // the instances have been requested
	arrives time.Time // when they are all up
	never   bool      // they are not coming
	giveUp  time.Time // when the site stops waiting for them
}

func (j *simJob) over() bool {
	switch j.state {
	case protocol.WorkCompleted, protocol.WorkFailed, protocol.WorkCancelled, protocol.WorkReturned:
		return true
	}
	return false
}

// native is what a simulated site's Render produces and its Submit takes.
type native struct {
	Work    string  `json:"work"`
	Attempt int     `json:"attempt"`
	Nodes   int     `json:"nodes"`
	LimitS  float64 `json:"limit_s"`
	RunS    float64 `json:"run_s"`
}

// site is what the two kinds share.
type site struct {
	spec  SiteSpec
	clock func() time.Time
	rng   *rand.Rand
	g     *graph.JGF
	t     time.Time // how far it has been played forward
	seq   int
	jobs  map[string]*simJob
	ours  []*simJob // every attempt of our work, in submit order, for the report

	nodeSeconds float64 // node time used by our work
	cost        float64 // what our work cost here
	background  int     // other users' jobs that arrived
}

func newSite(spec SiteSpec, clock func() time.Time, seed int64) site {
	return site{spec: spec, clock: clock, rng: rand.New(rand.NewSource(seed)), t: clock(), jobs: map[string]*simJob{}}
}

func (s *site) Resources(cluster string) (*graph.JGF, error) {
	if s.g == nil {
		s.g = graph.BuildContainment(cluster, graph.ManagerType(s.spec.manager()), "sim://"+cluster,
			[]graph.NodeSpec{{Count: s.spec.Nodes, Cores: s.spec.CoresPerNode}}, nil)
	}
	return s.g, nil
}

// Render reads the signed jobspec for the three things a simulated site
// needs: how many nodes, the time limit, and how long it will really run.
func (s *site) Render(signed []byte, work string, attempt int) ([]byte, error) {
	var js jobspec.Jobspec
	if err := json.Unmarshal(signed, &js); err != nil {
		return nil, err
	}
	n := native{Work: work, Attempt: attempt, Nodes: js.Nodes(), LimitS: js.Duration().Seconds()}
	if n.Nodes <= 0 {
		return nil, errors.New("the job asks for no nodes")
	}
	if n.Nodes > s.spec.Nodes {
		return nil, fmt.Errorf("the job asks for %d nodes; this site has %d", n.Nodes, s.spec.Nodes)
	}
	if n.LimitS <= 0 {
		return nil, errors.New("the job sets no duration")
	}
	n.RunS = n.LimitS
	if js.Attributes != nil {
		switch v := js.Attributes.User[RuntimeAttr].(type) {
		case float64:
			if v > 0 {
				n.RunS = math.Min(v, n.LimitS) // a job is killed at its limit
			}
		}
	}
	return json.Marshal(n)
}

func (s *site) take(raw []byte) (*simJob, error) {
	var n native
	if err := json.Unmarshal(raw, &n); err != nil {
		return nil, err
	}
	s.seq++
	j := &simJob{id: s.spec.Name + "-" + strconv.Itoa(s.seq), work: n.Work, attempt: n.Attempt, nodes: n.Nodes,
		limit: seconds(n.LimitS), run: seconds(n.RunS), state: protocol.WorkPending, submit: s.t}
	s.jobs[j.id] = j
	s.ours = append(s.ours, j)
	return j, nil
}

func seconds(s float64) time.Duration { return time.Duration(s * float64(time.Second)) }

func (s *site) status(id string) (siteagent.JobStatus, *simJob, error) {
	j := s.jobs[id]
	if j == nil {
		return siteagent.JobStatus{}, nil, fmt.Errorf("no job %q here", id)
	}
	st := siteagent.JobStatus{State: j.state}
	if j.state == protocol.WorkCompleted {
		st.Exit = &protocol.Exit{}
	}
	return st, j, nil
}

// used charges our work for the nodes it held from start until end.
func (s *site) used(j *simJob) {
	if j.work == "" || j.start.IsZero() {
		return
	}
	sec := j.end.Sub(j.start).Seconds() * float64(j.nodes)
	s.nodeSeconds += sec
	s.cost += sec / 3600 * s.spec.PricePerNodeHour
}

// ---- a site with a queue ----

// QueueSite is a cluster with a batch queue that other people use too. Their
// jobs arrive on their own (SiteSpec.Background) and ours wait behind and
// among them. Its scheduler is first come, first served, with EASY backfill
// unless the scenario says "fcfs": a later job may start early when that does
// not delay the job at the head of the queue, judged by time limits.
type QueueSite struct {
	site
	free    int
	pending []*simJob
	running []*simJob
	nextBG  time.Time
	bg      *generator

	othersStarted int           // other users' jobs that have started
	othersWaited  time.Duration // and how long they waited in all
}

// Times are when one of our jobs was submitted here, started and ended (or
// will end: a job's end is known to the simulation once it has started). A
// job that has not started has no start.
func (q *QueueSite) Times(id string) (submit, start, end time.Time, ok bool) {
	q.advance()
	j := q.jobs[id]
	if j == nil {
		return submit, start, end, false
	}
	if j.start.IsZero() {
		return j.submit, start, end, true
	}
	return j.submit, j.start, j.end, true
}

// Others is how many of the other users' jobs have started here and how
// long they waited in all: what our jobs cost the people already there.
func (q *QueueSite) Others() (started int, waited time.Duration) {
	q.advance()
	return q.othersStarted, q.othersWaited
}

func NewQueueSite(spec SiteSpec, clock func() time.Time, seed int64) *QueueSite {
	q := &QueueSite{site: newSite(spec, clock, seed), free: spec.Nodes}
	if b := spec.Background; b != nil {
		q.bg = newGenerator(*b, q.rng, spec.Nodes)
		q.nextBG = q.t.Add(q.bg.gap())
	}
	return q
}

func (q *QueueSite) Name() string { return q.spec.manager() }

// advance plays the site forward to the simulation's clock.
func (q *QueueSite) advance() {
	now := q.clock()
	for {
		next, any := time.Time{}, false
		for _, j := range q.running {
			if !any || j.end.Before(next) {
				next, any = j.end, true
			}
		}
		if q.bg != nil && (!any || q.nextBG.Before(next)) {
			next, any = q.nextBG, true
		}
		if !any || next.After(now) {
			break
		}
		q.t = next
		kept := q.running[:0]
		for _, j := range q.running {
			if j.end.After(q.t) {
				kept = append(kept, j)
				continue
			}
			j.state = protocol.WorkCompleted
			q.free += j.nodes
			q.used(j)
		}
		q.running = kept
		for q.bg != nil && !q.nextBG.After(q.t) {
			nodes, run, limit := q.bg.job()
			q.seq++
			j := &simJob{id: q.spec.Name + "-bg" + strconv.Itoa(q.seq), nodes: nodes, run: run, limit: limit,
				state: protocol.WorkPending, submit: q.nextBG}
			q.pending = append(q.pending, j)
			q.background++
			q.nextBG = q.nextBG.Add(q.bg.gap())
		}
		q.schedule()
	}
	if now.After(q.t) {
		q.t = now
	}
	q.schedule()
}

func (q *QueueSite) startJob(j *simJob) {
	j.state, j.start, j.end = protocol.WorkRunning, q.t, q.t.Add(j.run)
	if j.work == "" {
		q.othersStarted++
		q.othersWaited += j.start.Sub(j.submit)
	}
	q.free -= j.nodes
	q.running = append(q.running, j)
}

// schedule starts what can start at the site's present time.
func (q *QueueSite) schedule() {
	for len(q.pending) > 0 && q.pending[0].nodes <= q.free {
		q.startJob(q.pending[0])
		q.pending = q.pending[1:]
	}
	if len(q.pending) < 2 || q.spec.Scheduler == "fcfs" {
		return
	}
	// EASY backfill. The head of the queue is promised the earliest time
	// enough nodes come free, going by the running jobs' time limits. A job
	// behind it may start now if it fits in what is free and either ends (by
	// its own limit) before that time or uses only nodes the head will not
	// need then.
	head := q.pending[0]
	byLimit := append([]*simJob(nil), q.running...)
	sort.SliceStable(byLimit, func(i, k int) bool {
		return byLimit[i].start.Add(byLimit[i].limit).Before(byLimit[k].start.Add(byLimit[k].limit))
	})
	free, shadow := q.free, q.t
	for _, r := range byLimit {
		if free >= head.nodes {
			break
		}
		free += r.nodes
		shadow = r.start.Add(r.limit)
	}
	if free < head.nodes {
		return // the head can never start; nothing to protect
	}
	spare := free - head.nodes
	kept := q.pending[:1]
	for _, j := range q.pending[1:] {
		switch {
		case j.nodes > q.free:
			kept = append(kept, j)
		case !q.t.Add(j.limit).After(shadow):
			q.startJob(j)
		case j.nodes <= spare:
			spare -= j.nodes
			q.startJob(j)
		default:
			kept = append(kept, j)
		}
	}
	q.pending = kept
}

func (q *QueueSite) Submit(raw []byte) (string, error) {
	q.advance()
	j, err := q.take(raw)
	if err != nil {
		return "", err
	}
	q.pending = append(q.pending, j)
	q.schedule()
	return j.id, nil
}

func (q *QueueSite) Status(id string) (siteagent.JobStatus, error) {
	q.advance()
	st, _, err := q.status(id)
	return st, err
}

func (q *QueueSite) Cancel(id string) error {
	q.advance()
	j := q.jobs[id]
	if j == nil || j.over() {
		return nil
	}
	if j.state == protocol.WorkRunning {
		q.running = without(q.running, j)
		q.free += j.nodes
		j.end = q.t
		q.used(j)
	} else {
		q.pending = without(q.pending, j)
	}
	j.state = protocol.WorkCancelled
	q.schedule()
	return nil
}

// Queue is what the site's scheduler would list: everybody's jobs.
func (q *QueueSite) Queue() (siteagent.QueueState, error) {
	q.advance()
	st := siteagent.QueueState{Nodes: q.spec.Nodes, Free: q.free}
	for _, j := range q.running {
		st.Jobs = append(st.Jobs, siteagent.QueueJob{Running: true, Nodes: j.nodes,
			Seconds: math.Max(j.start.Add(j.limit).Sub(q.t).Seconds(), 1)})
	}
	for _, j := range q.pending {
		st.Jobs = append(st.Jobs, siteagent.QueueJob{Nodes: j.nodes, Seconds: j.limit.Seconds()})
	}
	return st, nil
}

func without(list []*simJob, j *simJob) []*simJob {
	out := list[:0]
	for _, x := range list {
		if x != j {
			out = append(out, x)
		}
	}
	return out
}

// ---- a site whose nodes are made on demand ----

// OnDemandSite is capacity that does not exist until a job asks for it: a
// cloud. Nobody else's jobs are in the way. A job asks for its instances
// when it is submitted (or when the account's quota, SiteSpec.Nodes, has
// room). They come up together after a start-up delay, and are billed from
// then until the job ends. Or they do not come: with probability
// 1 - Capacity, and always during an outage, the request is never met. The
// site waits GiveUpAfter, then cleans up and hands the job back
// (protocol.WorkReturned), having cost nothing.
type OnDemandSite struct {
	site
	inUse   int       // nodes requested or up
	waiting []*simJob // held back by the quota
	active  []*simJob // requested, or running
}

func NewOnDemandSite(spec SiteSpec, clock func() time.Time, seed int64) *OnDemandSite {
	return &OnDemandSite{site: newSite(spec, clock, seed)}
}

func (o *OnDemandSite) Name() string { return o.spec.manager() }

// capacity is the chance a request made at the site's present time is met.
func (o *OnDemandSite) capacity() float64 {
	since := o.t.Sub(o.spec.epoch)
	for _, w := range o.spec.Outages {
		if since >= w.From.D() && since < w.To.D() {
			return 0
		}
	}
	return o.spec.capacity()
}

// ask requests a job's instances and decides, now, whether they will come.
func (o *OnDemandSite) ask(j *simJob) {
	j.asked = true
	o.inUse += j.nodes
	o.active = append(o.active, j)
	if o.rng.Float64() >= o.capacity() {
		j.never, j.giveUp = true, o.t.Add(o.spec.GiveUpAfter.D())
		return
	}
	// Start-up takes between three quarters and one and a half times the
	// usual: instances do not all boot in the same time.
	j.arrives = o.t.Add(time.Duration(float64(o.spec.Startup.D()) * (0.75 + 0.75*o.rng.Float64())))
}

func (o *OnDemandSite) admit() {
	for len(o.waiting) > 0 && o.inUse+o.waiting[0].nodes <= o.spec.Nodes {
		o.ask(o.waiting[0])
		o.waiting = o.waiting[1:]
	}
}

// next is the time of a job's next event.
func (j *simJob) next() time.Time {
	switch {
	case j.state == protocol.WorkRunning:
		return j.end
	case j.never:
		return j.giveUp
	}
	return j.arrives
}

func (o *OnDemandSite) advance() {
	now := o.clock()
	for {
		var first *simJob
		for _, j := range o.active {
			if first == nil || j.next().Before(first.next()) {
				first = j
			}
		}
		if first == nil || first.next().After(now) {
			break
		}
		j := first
		o.t = j.next()
		switch {
		case j.state == protocol.WorkRunning:
			j.state = protocol.WorkCompleted
			o.release(j)
			o.site.used(j)
		case j.never:
			j.state, j.end = protocol.WorkReturned, o.t
			o.release(j)
		default:
			j.state, j.start, j.end = protocol.WorkRunning, o.t, o.t.Add(j.run)
		}
		o.admit()
	}
	if now.After(o.t) {
		o.t = now
	}
	o.admit()
}

func (o *OnDemandSite) release(j *simJob) {
	o.active = without(o.active, j)
	o.inUse -= j.nodes
}

func (o *OnDemandSite) Submit(raw []byte) (string, error) {
	o.advance()
	j, err := o.take(raw)
	if err != nil {
		return "", err
	}
	o.waiting = append(o.waiting, j)
	o.admit()
	return j.id, nil
}

func (o *OnDemandSite) Status(id string) (siteagent.JobStatus, error) {
	o.advance()
	st, j, err := o.status(id)
	if err == nil && j.state == protocol.WorkReturned {
		st.Detail = fmt.Sprintf("no capacity: %d instance(s) did not arrive within %s", j.nodes, o.spec.GiveUpAfter.D())
		st.RetryAfterS = int(o.spec.RetryAfter.D() / time.Second)
	}
	return st, err
}

func (o *OnDemandSite) Cancel(id string) error {
	o.advance()
	j := o.jobs[id]
	if j == nil || j.over() {
		return nil
	}
	if j.asked {
		o.release(j)
	} else {
		o.waiting = without(o.waiting, j)
	}
	if j.state == protocol.WorkRunning {
		j.end = o.t
		o.site.used(j)
	}
	j.state = protocol.WorkCancelled
	o.admit()
	return nil
}

// Queue lets the agent estimate a wait here as it does anywhere: the quota is
// the site's size, and what has been asked for holds its share until the job
// would end. The start-up delay is not in it. That is the site's floor, which
// the windowed estimator learns from the agent's own jobs.
func (o *OnDemandSite) Queue() (siteagent.QueueState, error) {
	o.advance()
	st := siteagent.QueueState{Nodes: o.spec.Nodes, Free: o.spec.Nodes - o.inUse}
	for _, j := range o.active {
		left := j.limit
		if j.state == protocol.WorkRunning {
			left = j.start.Add(j.limit).Sub(o.t)
		}
		st.Jobs = append(st.Jobs, siteagent.QueueJob{Running: true, Nodes: j.nodes, Seconds: math.Max(left.Seconds(), 1)})
	}
	for _, j := range o.waiting {
		st.Jobs = append(st.Jobs, siteagent.QueueJob{Nodes: j.nodes, Seconds: j.limit.Seconds()})
	}
	return st, nil
}
