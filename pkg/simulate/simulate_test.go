package simulate

// These test the simulator itself: that its made-up sites behave as their
// descriptions say, and that a run through the real control plane and agents
// comes out the way the scenario implies. They are not tests of fluxq against
// a scheduler; those use real ones (pkg/siteagent).

import (
	"encoding/json"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/converged-computing/fluxq/pkg/protocol"
	"github.com/converged-computing/fluxq/pkg/siteagent"
)

type hand struct{ t time.Time }

func (h *hand) now() time.Time          { return h.t }
func (h *hand) forward(d time.Duration) { h.t = h.t.Add(d) }

func job(t *testing.T, be siteagent.Backend, work string, nodes int, limit, run time.Duration) string {
	t.Helper()
	raw, err := be.Render(Arrival{Nodes: nodes, Cores: 1, Limit: limit, Run: run}.jobspec(work), work, 1)
	if err != nil {
		t.Fatal(err)
	}
	id, err := be.Submit(raw)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func state(t *testing.T, be siteagent.Backend, id string) string {
	t.Helper()
	st, err := be.Status(id)
	if err != nil {
		t.Fatal(err)
	}
	return st.State
}

func TestQueueSiteRunsFirstComeFirstServedAndBackfills(t *testing.T) {
	for _, sched := range []string{"fcfs", "easy"} {
		c := &hand{Epoch}
		q := NewQueueSite(SiteSpec{Name: "hpc", Kind: KindQueue, Nodes: 4, CoresPerNode: 1, Scheduler: sched}, c.now, 1)
		a := job(t, q, "a", 3, time.Hour, 30*time.Minute) // runs now, on 3 of 4
		b := job(t, q, "b", 4, time.Hour, 10*time.Minute) // must wait for a
		short := job(t, q, "c", 1, 20*time.Minute, 5*time.Minute)
		long := job(t, q, "d", 1, 2*time.Hour, 5*time.Minute)
		if state(t, q, a) != protocol.WorkRunning || state(t, q, b) != protocol.WorkPending {
			t.Fatalf("%s: a=%s b=%s", sched, state(t, q, a), state(t, q, b))
		}
		// The head (b) is promised the nodes when a's LIMIT ends, in an hour.
		// A job that will be done by then may go ahead on the free node; one
		// that would not must wait. Plain first come, first served lets
		// neither pass.
		wantShort := map[string]string{"fcfs": protocol.WorkPending, "easy": protocol.WorkRunning}[sched]
		if got := state(t, q, short); got != wantShort {
			t.Errorf("%s: the short job behind the head is %s, want %s", sched, got, wantShort)
		}
		if got := state(t, q, long); got != protocol.WorkPending {
			t.Errorf("%s: the long job behind the head is %s; it would delay the head", sched, got)
		}
		qs, _ := q.Queue()
		wantFree := map[string]int{"fcfs": 1, "easy": 0}[sched]
		if qs.Nodes != 4 || qs.Free != wantFree || len(qs.Jobs) != 4 {
			t.Errorf("%s: queue as listed: %+v", sched, qs)
		}
		// a really ends after 30 minutes, not its hour: b starts then.
		c.forward(31 * time.Minute)
		if state(t, q, a) != protocol.WorkCompleted || state(t, q, b) != protocol.WorkRunning {
			t.Errorf("%s: after a ended: a=%s b=%s", sched, state(t, q, a), state(t, q, b))
		}
		// However rarely it is asked, the answer is the same: everything is over.
		c.forward(24 * time.Hour)
		for _, id := range []string{a, b, short, long} {
			if got := state(t, q, id); got != protocol.WorkCompleted {
				t.Errorf("%s: %s ended %s", sched, id, got)
			}
		}
		// 3 nodes x 30m + 4 x 10m + 1 x 5m + 1 x 5m
		if got := q.record().nodeSeconds; got != 3*1800+4*600+300+300 {
			t.Errorf("%s: node-seconds used: %v", sched, got)
		}
	}
}

func TestQueueSiteCancelAndOtherUsers(t *testing.T) {
	c := &hand{Epoch}
	q := NewQueueSite(SiteSpec{Name: "hpc", Kind: KindQueue, Nodes: 2, CoresPerNode: 1}, c.now, 1)
	a := job(t, q, "a", 2, time.Hour, time.Hour)
	b := job(t, q, "b", 2, time.Hour, time.Hour)
	if err := q.Cancel(b); err != nil || state(t, q, b) != protocol.WorkCancelled {
		t.Fatalf("cancelling a queued job: %v %s", err, state(t, q, b))
	}
	c.forward(10 * time.Minute)
	if err := q.Cancel(a); err != nil || state(t, q, a) != protocol.WorkCancelled {
		t.Fatalf("cancelling a running job: %v %s", err, state(t, q, a))
	}
	if qs, _ := q.Queue(); qs.Free != 2 || len(qs.Jobs) != 0 {
		t.Errorf("after both were cancelled: %+v", qs)
	}
	if _, err := q.Render(Arrival{Nodes: 3, Cores: 1, Limit: time.Hour, Run: time.Hour}.jobspec("big"), "big", 1); err == nil {
		t.Error("a job larger than the site was rendered")
	}

	// Other users' jobs arrive on their own and take the nodes.
	spec := SiteSpec{Name: "busy", Kind: KindQueue, Nodes: 8, CoresPerNode: 1,
		Background: &LoadSpec{Every: Duration(time.Minute), Nodes: []int{4, 8}, Runtime: Duration(time.Hour), LimitFactor: 2}}
	busy := NewQueueSite(spec, c.now, 7)
	c.forward(6 * time.Hour)
	qs, _ := busy.Queue()
	if busy.record().background < 200 || qs.Free == 8 || len(qs.Jobs) < 100 {
		t.Errorf("six hours of other users: %d arrived, %d free, %d listed", busy.record().background, qs.Free, len(qs.Jobs))
	}
	mine := job(t, busy, "mine", 1, time.Hour, time.Minute)
	if state(t, busy, mine) != protocol.WorkPending {
		t.Errorf("a job submitted behind a deep queue is %s", state(t, busy, mine))
	}
}

func TestOnDemandSite(t *testing.T) {
	one, none := 1.0, 0.0
	c := &hand{Epoch}
	spec := SiteSpec{Name: "cloud", Kind: KindOnDemand, Nodes: 4, CoresPerNode: 1, PricePerNodeHour: 2,
		Startup: Duration(2 * time.Minute), Capacity: &one, GiveUpAfter: Duration(10 * time.Minute), epoch: Epoch,
		RetryAfter: Duration(20 * time.Minute), Outages: []Window{{From: Duration(2 * time.Hour), To: Duration(3 * time.Hour)}}}
	o := NewOnDemandSite(spec, c.now, 1)

	// Instances are asked for at once and take the start-up time to come.
	a := job(t, o, "a", 3, time.Hour, 30*time.Minute)
	b := job(t, o, "b", 2, time.Hour, 30*time.Minute) // over the quota of 4 while a holds 3
	if state(t, o, a) != protocol.WorkPending {
		t.Fatalf("a job whose instances are starting is %s", state(t, o, a))
	}
	if qs, _ := o.Queue(); qs.Nodes != 4 || qs.Free != 1 || len(qs.Jobs) != 2 {
		t.Errorf("the quota as a queue: %+v", qs)
	}
	c.forward(3*time.Minute + time.Second) // at most 1.5 x 2m
	if state(t, o, a) != protocol.WorkRunning || state(t, o, b) != protocol.WorkPending {
		t.Fatalf("after start-up: a=%s b=%s", state(t, o, a), state(t, o, b))
	}
	// b's instances are asked for when a ends and gives back its share.
	c.forward(32 * time.Minute)
	if state(t, o, a) != protocol.WorkCompleted || state(t, o, b) == protocol.WorkCompleted {
		t.Fatalf("when a has ended: a=%s b=%s", state(t, o, a), state(t, o, b))
	}
	c.forward(35 * time.Minute)
	if state(t, o, b) != protocol.WorkCompleted {
		t.Fatalf("b, 35 minutes after a ended: %s", state(t, o, b))
	}
	// Billed from when the instances were up until the job ended: 3 nodes
	// and 2 nodes for half an hour each, at 2 a node-hour.
	if got := o.record().cost; got != 5 {
		t.Errorf("cost %v, want 5", got)
	}

	// In an outage nothing comes. The site waits its ten minutes, then
	// hands the job back, says why, and charges nothing.
	c.t = Epoch.Add(2*time.Hour + time.Minute)
	x := job(t, o, "x", 1, time.Hour, time.Minute)
	c.forward(9 * time.Minute)
	if state(t, o, x) != protocol.WorkPending {
		t.Fatalf("before giving up: %s", state(t, o, x))
	}
	c.forward(2 * time.Minute)
	st, _ := o.Status(x)
	if st.State != protocol.WorkReturned || !strings.Contains(st.Detail, "no capacity") || st.RetryAfterS != 1200 || !st.Over() {
		t.Fatalf("a request that was never met: %+v", st)
	}
	if qs, _ := o.Queue(); qs.Free != 4 {
		t.Errorf("the quota was not given back: %+v", qs)
	}
	if got := o.record().cost; got != 5 {
		t.Errorf("a returned job cost something: %v", got)
	}

	// With no capacity at all, the same, outage or not.
	never := NewOnDemandSite(SiteSpec{Name: "dry", Kind: KindOnDemand, Nodes: 4, Capacity: &none, GiveUpAfter: Duration(time.Minute), epoch: Epoch}, c.now, 1)
	y := job(t, never, "y", 1, time.Hour, time.Minute)
	c.forward(2 * time.Minute)
	if state(t, never, y) != protocol.WorkReturned {
		t.Errorf("with no capacity: %s", state(t, never, y))
	}
}

func scenario(t *testing.T, body string) Scenario {
	t.Helper()
	path := filepath.Join(t.TempDir(), "s.yaml")
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	sc, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	return sc
}

// A cloud with nothing to give, beside a cluster with room. Neither has a
// wait, and the scorer prefers the tighter fit, which here is the cloud's
// smaller quota: so every job is first sent to the cloud, handed back when
// its instances do not come, and then runs on the cluster. Nothing fails and nothing is
// charged. This is the whole path at once: the real manager, link, agents,
// signatures and policy, with "returned" and "not now" between them.
//
// The control plane keeps no record of the sites here (trust: off), so that
// every job takes the path. What the record changes is the next test.
func TestWorkReturnsFromACloudWithNoCapacity(t *testing.T) {
	sc := scenario(t, `
seed: 3
trust: off
duration: 2h
tick: 30s
sites:
  - {name: hpc, kind: queue, nodes: 64, cores_per_node: 4}
  - {name: cloud, kind: on-demand, nodes: 16, cores_per_node: 4, price_per_node_hour: 1,
     startup: 1m, capacity: 0, give_up_after: 5m, retry_after: 4h}
workload: {every: 6m, nodes: [1, 2], cores_per_node: 4, runtime: 10m}
`)
	res, err := Run(sc, Options{})
	if err != nil {
		t.Fatal(err)
	}
	s := res.Summary
	if s.Jobs < 10 || s.Completed != s.Jobs || s.Failed != 0 || s.Unfinished != 0 || s.Cost != 0 {
		t.Fatalf("summary: %+v\n%s", s, res.Text())
	}
	for _, j := range res.Jobs {
		if j.Site != "hpc" || j.NotNow != 1 || len(j.Tried) != 2 ||
			j.Tried[0].Site != "cloud" || j.Tried[0].Outcome != "returned" || j.Tried[0].HeldS != 300 ||
			j.Tried[1].Site != "hpc" || j.Tried[1].Outcome != "ran" || *j.WaitS < 300 || *j.WaitS > 300+4*30 {
			t.Errorf("%s: want the cloud for five minutes, handed back, then run at hpc within a few pulls: %+v", j.ID, j)
		}
	}
	if s.Returned != s.Jobs || s.NotNow != s.Jobs || s.Sites[1].Took != s.Jobs || s.Sites[1].Ran != 0 || s.Sites[0].Ran != s.Jobs {
		t.Errorf("summary: %+v", s)
	}
}

// A cloud that starts nothing beside a cluster with a queue, with the control
// plane keeping its record of what each site did with the work it took. The
// first jobs find out that the cloud starts nothing; after that the cloud is
// tried only now and then, less often the longer it has delivered nothing,
// and the rest of the work goes straight to the cluster. (It is tried at all
// because the cluster has a wait: with no wait anywhere else there would be
// nothing to gain by finding out.)
func TestACloudThatStartsNothingStopsBeingSentWork(t *testing.T) {
	body := `
seed: 3
duration: 8h
tick: 30s
scorer: cost
wait_value_per_hour: 100
sites:
  - name: hpc
    kind: queue
    nodes: 16
    cores_per_node: 4
    background: {every: 5m, nodes: [2, 4], runtime: 24m, limit_factor: 2}
  - {name: cloud, kind: on-demand, nodes: 64, cores_per_node: 4, price_per_node_hour: 1,
     startup: 1m, capacity: 0, give_up_after: 5m}
workload: {every: 4m, nodes: [1, 2], cores_per_node: 4, runtime: 10m}
`
	without, err := Run(scenario(t, "trust: off"+body), Options{})
	if err != nil {
		t.Fatal(err)
	}
	with, err := Run(scenario(t, body), Options{})
	if err != nil {
		t.Fatal(err)
	}
	a, b := without.Summary, with.Summary
	if a.Jobs != b.Jobs || b.Completed != b.Jobs || a.Returned < a.Jobs*3/4 {
		t.Fatalf("without: %+v\nwith: %+v", a, b)
	}
	// Still tried (that is how a recovery would be found), but a small
	// share of the work, and later tries are further apart than early ones.
	if b.Returned < 3 || b.Returned*2 > a.Returned {
		t.Errorf("handed back %d of %d jobs with the record, %d without; want a few, and under half", b.Returned, b.Jobs, a.Returned)
	}
	if b.Wait.Mean > a.Wait.Mean {
		t.Errorf("mean wait %.0fs with the record, %.0fs without", b.Wait.Mean, a.Wait.Mean)
	}
	var tries []float64
	for _, j := range with.Jobs {
		for _, try := range j.Tried {
			if try.Site == "cloud" {
				tries = append(tries, try.AtS)
			}
		}
	}
	sort.Float64s(tries)
	if n := len(tries); n < 4 || tries[n-1]-tries[n-2] <= tries[2]-tries[1] {
		t.Errorf("the cloud was tried at %v; want the gaps to grow", tries)
	}
	st := b.Sites[1].Standing
	if st == nil || st.Trust >= 1 || st.Kept != 0 || st.FailedInARow < 3 {
		t.Errorf("the cloud's standing at the end: %+v", st)
	}
	if hpc := b.Sites[0].Standing; hpc == nil || hpc.Trust != 1 || hpc.Broken != 0 {
		t.Errorf("the cluster's standing at the end: %+v", hpc)
	}
}

// A cloud that works, stops for two hours, and works again. With the record
// the outage costs a few jobs their time instead of every job that arrives
// during it, and when it is over the cloud is found again and used.
func TestAnOutageIsNoticedAndSoIsItsEnd(t *testing.T) {
	body := `
seed: 5
duration: 8h
tick: 30s
scorer: cost
wait_value_per_hour: 100
sites:
  - name: hpc
    kind: queue
    nodes: 16
    cores_per_node: 4
    background: {every: 5m, nodes: [2, 4], runtime: 24m, limit_factor: 2}
  - {name: cloud, kind: on-demand, nodes: 64, cores_per_node: 4, price_per_node_hour: 1,
     startup: 1m, give_up_after: 10m, outages: [{from: 3h, to: 5h}]}
workload: {every: 4m, nodes: [1, 2], cores_per_node: 4, runtime: 10m}
`
	without, err := Run(scenario(t, "trust: off"+body), Options{})
	if err != nil {
		t.Fatal(err)
	}
	with, err := Run(scenario(t, body), Options{})
	if err != nil {
		t.Fatal(err)
	}
	a, b := without.Summary, with.Summary
	if b.Completed != b.Jobs || a.Completed != a.Jobs {
		t.Fatalf("without: %+v\nwith: %+v", a, b)
	}
	if a.Returned < 15 || b.Returned < 2 || b.Returned*2 > a.Returned {
		t.Errorf("handed back %d jobs with the record, %d without; want a few, and under half", b.Returned, a.Returned)
	}
	// After the outage the cloud is back in use: most of the jobs that
	// arrive in the last two hours run there.
	late, cloud := 0, 0
	for _, j := range with.Jobs {
		if j.SubmitS > 6*3600 {
			late++
			if j.Site == "cloud" {
				cloud++
			}
		}
	}
	if late < 10 || cloud*4 < late*3 {
		t.Errorf("after the outage %d of %d jobs ran on the cloud; want most", cloud, late)
	}
	if b.Wait.Mean > a.Wait.Mean*1.1 {
		t.Errorf("mean wait %.0fs with the record, %.0fs without", b.Wait.Mean, a.Wait.Mean)
	}
}

// With nowhere else to go a job waits for the cloud and is offered to it
// again when the time it asked for is up; once the outage is over it runs.
//
// This is each job's own retry, so the control plane keeps no record of the
// site here (trust: off). With the record the site is held instead and four
// jobs are handed back in place of every try by every job.
func TestJobsWaitOutAnOutage(t *testing.T) {
	sc := scenario(t, `
seed: 5
trust: off
duration: 1h
tick: 30s
sites:
  - {name: cloud, kind: on-demand, nodes: 64, price_per_node_hour: 3, startup: 1m,
     give_up_after: 5m, retry_after: 10m, outages: [{from: 0s, to: 2h}]}
workload: {every: 10m, nodes: [1], runtime: 30m, limit_factor: 1, max_attempts: 16}
`)
	res, err := Run(sc, Options{})
	if err != nil {
		t.Fatal(err)
	}
	s := res.Summary
	if s.Jobs < 3 || s.Completed != s.Jobs || s.Returned < s.Jobs*5 || s.Returned != s.NotNow {
		t.Fatalf("summary: %+v\n%s", s, res.Text())
	}
	for _, j := range res.Jobs {
		if *j.WaitS+j.SubmitS < 7200 || *j.WaitS+j.SubmitS > 7200+16*60 {
			t.Errorf("%s started %v s into the run; the outage ends at 7200 and it is asked again within 15m", j.ID, *j.WaitS+j.SubmitS)
		}
		for i := 1; i < len(j.Tried); i++ {
			if gap := j.Tried[i].AtS - j.Tried[i-1].AtS; gap < 15*60 {
				t.Errorf("%s was sent back to the cloud %v s after the last time; it asked for 5m + 10m", j.ID, gap)
			}
		}
	}
	// Charged for the time each ran, one node at 3 an hour, and nothing
	// for the times its instances did not come.
	want := 0.0
	for _, j := range res.Jobs {
		want += j.RunS / 3600 * 3
	}
	if d := s.Cost - want; d > 0.01 || d < -0.01 {
		t.Errorf("cost %v, want %v", s.Cost, want)
	}
}

func TestARunRepeatsExactly(t *testing.T) {
	sc, err := Load(filepath.Join("..", "..", "examples", "simulate", "hpc-and-cloud.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	sc.Duration = Duration(3 * time.Hour)
	var first []byte
	for i := 0; i < 2; i++ {
		res, err := Run(sc, Options{})
		if err != nil {
			t.Fatal(err)
		}
		blob, _ := json.Marshal(res)
		if i == 0 {
			first = blob
			if res.Summary.Jobs == 0 || res.Summary.Completed != res.Summary.Jobs {
				t.Fatalf("the example: %+v", res.Summary)
			}
		} else if string(blob) != string(first) {
			t.Fatal("the same scenario and seed gave a different result")
		}
	}
	sc.Seed++
	res, err := Run(sc, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if blob, _ := json.Marshal(res); string(blob) == string(first) {
		t.Error("a different seed gave the same result")
	}
}

func TestScenariosAreReadStrictly(t *testing.T) {
	ok := "duration: 1h\nsites: [{name: a, kind: queue, nodes: 4}]\nworkload: {every: 1m, nodes: [1], runtime: 1m}\n"
	sc := scenario(t, ok)
	if sc.Tick.D() != 30*time.Second || sc.Sites[0].Scheduler != "easy" || sc.Sites[0].Wait != "fcfs" ||
		sc.Workload.LimitFactor != 2 || sc.Workload.CoresPerNode != 1 || sc.Drain.D() != 7*24*time.Hour {
		t.Errorf("defaults: %+v", sc)
	}
	for name, body := range map[string]string{
		"a key it does not know":      ok + "sede: 4\n",
		"no duration":                 "sites: [{name: a, kind: queue, nodes: 4}]\nworkload: {every: 1m, nodes: [1], runtime: 1m}\n",
		"a duration that is a number": "duration: 60\nsites: [{name: a, kind: queue, nodes: 4}]\nworkload: {every: 1m, nodes: [1], runtime: 1m}\n",
		"no sites":                    "duration: 1h\nworkload: {every: 1m, nodes: [1], runtime: 1m}\n",
		"an unknown kind":             "duration: 1h\nsites: [{name: a, kind: cloud, nodes: 4}]\nworkload: {every: 1m, nodes: [1], runtime: 1m}\n",
		"two sites with one name":     "duration: 1h\nsites: [{name: a, kind: queue, nodes: 4}, {name: a, kind: queue, nodes: 4}]\nworkload: {every: 1m, nodes: [1], runtime: 1m}\n",
		"a cloud option on a queue":   "duration: 1h\nsites: [{name: a, kind: queue, nodes: 4, startup: 1m}]\nworkload: {every: 1m, nodes: [1], runtime: 1m}\n",
		"a queue option on a cloud":   "duration: 1h\nsites: [{name: a, kind: on-demand, nodes: 4, scheduler: fcfs}]\nworkload: {every: 1m, nodes: [1], runtime: 1m}\n",
		"a capacity over one":         "duration: 1h\nsites: [{name: a, kind: on-demand, nodes: 4, capacity: 1.5}]\nworkload: {every: 1m, nodes: [1], runtime: 1m}\n",
		"a job no site could hold":    "duration: 1h\nsites: [{name: a, kind: queue, nodes: 4}]\nworkload: {every: 1m, nodes: [8], runtime: 1m}\n",
		"a limit under the run time":  "duration: 1h\nsites: [{name: a, kind: queue, nodes: 4}]\nworkload: {every: 1m, nodes: [1], runtime: 1m, limit_factor: 0.5}\n",
		"a trace and a random load":   "duration: 1h\nsites: [{name: a, kind: queue, nodes: 4}]\nworkload: {swf: t.swf, every: 1m}\n",
		"an unknown wait estimate":    "duration: 1h\nsites: [{name: a, kind: queue, nodes: 4, wait: magic}]\nworkload: {every: 1m, nodes: [1], runtime: 1m}\n",
	} {
		path := filepath.Join(t.TempDir(), "s.yaml")
		_ = os.WriteFile(path, []byte(body), 0o644)
		if _, err := Load(path); err == nil {
			t.Errorf("%s: the scenario must be refused", name)
		}
	}
}

// A trace in the Standard Workload Format gives arrivals, run times and
// limits as they were. The lines here are in that format; the numbers are
// made up for the test.
func TestWorkloadFromATrace(t *testing.T) {
	dir := t.TempDir()
	trace := `; Version: 2.2
; Computer: made up for a test
    1   1000    5   600   64  -1 -1   64  1200 -1 1 1 1 -1 1 -1 -1 -1
    2   1060   -1    -1   -1  -1 -1   32   600 -1 5 1 1 -1 1 -1 -1 -1
    3   1300    0   120   -1  -1 -1   33    -1 -1 1 1 1 -1 1 -1 -1 -1
    4   9000    0   100   16  -1 -1   16   200 -1 1 1 1 -1 1 -1 -1 -1
`
	if err := os.WriteFile(filepath.Join(dir, "t.swf"), []byte(trace), 0o644); err != nil {
		t.Fatal(err)
	}
	body := "duration: 1h\nsites: [{name: a, kind: queue, nodes: 4, cores_per_node: 32}]\n" +
		"workload: {swf: t.swf, swf_cores_per_node: 32, cores_per_node: 32}\n"
	if err := os.WriteFile(filepath.Join(dir, "s.yaml"), []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	sc, err := Load(filepath.Join(dir, "s.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	got, err := sc.arrivals()
	if err != nil {
		t.Fatal(err)
	}
	// Job 2 never ran and is left out; job 4 arrives after the hour.
	want := []Arrival{
		{At: 0, Nodes: 2, Cores: 32, Limit: 20 * time.Minute, Run: 10 * time.Minute},
		{At: 5 * time.Minute, Nodes: 2, Cores: 32, Limit: 2 * time.Minute, Run: 2 * time.Minute}, // 33 processors; no limit recorded
	}
	if len(got) != len(want) {
		t.Fatalf("arrivals: %+v", got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("arrival %d: %+v, want %+v", i+1, got[i], want[i])
		}
	}
	res, err := Run(sc, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if res.Summary.Completed != 2 || res.Jobs[0].RunS != 600 || *res.Jobs[0].EndS-*res.Jobs[0].WaitS != 600 {
		t.Errorf("the trace, run: %+v %+v", res.Summary, res.Jobs)
	}
}

// The guide shows a scenario with every key. It must load, and say what the
// guide says the defaults are.
func TestTheScenarioInTheGuideLoads(t *testing.T) {
	guide, err := os.ReadFile(filepath.Join("..", "..", "docs", "simulate.md"))
	if err != nil {
		t.Fatal(err)
	}
	_, rest, found := strings.Cut(string(guide), "```yaml\nseed:")
	body, _, closed := strings.Cut(rest, "```")
	if !found || !closed {
		t.Fatal("docs/simulate.md has no scenario block starting with seed:")
	}
	body = "seed:" + body
	sc := scenario(t, body)
	if len(sc.Sites) != 2 || sc.Sites[1].capacity() != 0.75 || sc.Sites[0].Background == nil || sc.Drain.D() != 7*24*time.Hour {
		t.Errorf("the guide's scenario: %+v", sc)
	}
	// Every key a scenario can have is in it.
	for _, key := range []string{"seed", "duration", "drain", "tick", "sites", "workload", "name", "kind", "nodes", "cores_per_node",
		"price_per_node_hour", "wait", "decline_over_wait", "return_after", "scheduler", "background", "startup", "capacity",
		"give_up_after", "retry_after", "outages", "from", "to", "every", "runtime", "limit_factor", "count", "max_attempts",
		"scorer", "wait_value_per_hour"} {
		if !strings.Contains(body, key+":") {
			t.Errorf("the guide's scenario has no %s", key)
		}
	}
	if !strings.Contains(string(guide), "swf:") || !strings.Contains(string(guide), "swf_cores_per_node:") {
		t.Error("the guide does not show a trace")
	}
}

// The one knob of the cost scorer, through the whole system: a free cluster
// with a queue beside a cloud that is priced and has none. When waiting is
// worth nothing every job takes the free cluster; when an hour is worth far
// more than the cloud charges, the jobs that would have waited go to the
// cloud instead, wait less, and cost more.
func TestTheValueOfWaitingMovesWorkToTheCloud(t *testing.T) {
	run := func(value string) Summary {
		t.Helper()
		sc := scenario(t, `
seed: 11
duration: 6h
scorer: cost
wait_value_per_hour: `+value+`
sites:
  - name: hpc
    kind: queue
    nodes: 16
    background: {every: 4m, nodes: [2, 4, 8], runtime: 40m, limit_factor: 2}
  - {name: cloud, kind: on-demand, nodes: 256, price_per_node_hour: 2, startup: 1m}
workload: {every: 5m, nodes: [1, 2], runtime: 15m}
`)
		res, err := Run(sc, Options{})
		if err != nil {
			t.Fatal(err)
		}
		if res.Summary.Completed != res.Summary.Jobs || res.Summary.Jobs < 40 {
			t.Fatalf("value %s: %+v", value, res.Summary)
		}
		return res.Summary
	}
	patient, hurried := run("0"), run("1000")
	if patient.Sites[1].Ran != 0 || patient.Cost != 0 {
		t.Errorf("waiting worth nothing: %d jobs ran on the cloud, cost %v", patient.Sites[1].Ran, patient.Cost)
	}
	if hurried.Sites[1].Ran < hurried.Jobs/2 || hurried.Cost <= 0 {
		t.Errorf("waiting worth a great deal: only %d of %d jobs ran on the cloud (cost %v)", hurried.Sites[1].Ran, hurried.Jobs, hurried.Cost)
	}
	if hurried.Wait.Mean >= patient.Wait.Mean/4 {
		t.Errorf("mean wait: %v s when hurried, %v s when patient", hurried.Wait.Mean, patient.Wait.Mean)
	}
	t.Logf("patient: wait %.0fs cost %.0f; hurried: wait %.0fs cost %.0f", patient.Wait.Mean, patient.Cost, hurried.Wait.Mean, hurried.Cost)
}
