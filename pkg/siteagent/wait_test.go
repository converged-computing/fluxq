package siteagent

import (
	"fmt"
	"os"
	"reflect"
	"testing"
	"time"

	"github.com/converged-computing/fluxq/pkg/protocol"
)

// The estimate plays the queue forward first come, first served. These are
// the cases worked by hand.
func TestEstimateWait(t *testing.T) {
	run := func(nodes int, left float64) QueueJob { return QueueJob{Running: true, Nodes: nodes, Seconds: left} }
	pend := func(nodes int, limit float64) QueueJob { return QueueJob{Nodes: nodes, Seconds: limit} }
	for _, tc := range []struct {
		name   string
		q      QueueState
		shapes []int
		want   []int
	}{
		{"an idle site starts anything it can hold at once",
			QueueState{Nodes: 4, Free: 4}, []int{1, 4, 5}, []int{0, 0, -1}},
		{"a job waits for the running jobs that hold the nodes it needs",
			// 1 node free; two more come free at 100s, the last at 300s.
			QueueState{Nodes: 4, Free: 1, Jobs: []QueueJob{run(1, 300), run(2, 100)}},
			[]int{1, 2, 3, 4}, []int{0, 100, 100, 300}},
		{"a new job goes behind everything already waiting",
			// The site is full for 60s; then two 4-node jobs of 100s each.
			QueueState{Nodes: 4, Jobs: []QueueJob{run(4, 60), pend(4, 100), pend(4, 100)}},
			[]int{1, 4}, []int{260, 260}},
		{"nodes left over beside the last waiting job are free to a small one",
			// At 60s the pending 2-node job starts and 2 nodes stay free.
			QueueState{Nodes: 4, Jobs: []QueueJob{run(4, 60), pend(2, 500)}},
			[]int{1, 2, 4}, []int{60, 60, 560}},
		{"a job with no time limit is taken to run for an hour",
			QueueState{Nodes: 2, Jobs: []QueueJob{run(2, 0)}}, []int{1}, []int{unlimitedS}},
		{"a waiting job the site can never run holds nobody up",
			QueueState{Nodes: 2, Free: 2, Jobs: []QueueJob{pend(8, 100)}}, []int{2}, []int{0}},
		{"a wait is capped",
			QueueState{Nodes: 1, Jobs: []QueueJob{run(1, 1e12)}}, []int{1}, []int{maxWaitS}},
	} {
		if got := EstimateWait(tc.q, tc.shapes); !reflect.DeepEqual(got, tc.want) {
			t.Errorf("%s: got %v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestWaitBucketsCoverEveryJobSize(t *testing.T) {
	var got []int
	for _, b := range WaitBuckets(QueueState{Nodes: 6, Free: 6}) {
		if b.WalltimeS == 0 { // each size is reported once for each time limit
			got = append(got, b.Nodes)
		}
		if b.EstWaitS != 0 {
			t.Errorf("an idle site reported a wait of %ds for %d nodes", b.EstWaitS, b.Nodes)
		}
	}
	if want := []int{1, 2, 4, 6}; !reflect.DeepEqual(got, want) {
		t.Errorf("job sizes reported for a 6-node site: %v, want %v", got, want)
	}
	if b := WaitBuckets(QueueState{}); len(b) != 0 {
		t.Errorf("a site with no nodes up has nothing to estimate: %v", b)
	}
}

// A short job starts in a gap the jobs ahead of it leave open; a long one, or
// one with no time limit, does not.
func TestEstimateWaitBackfills(t *testing.T) {
	run := func(nodes int, left float64) QueueJob { return QueueJob{Running: true, Nodes: nodes, Seconds: left} }
	pend := func(nodes int, limit float64) QueueJob { return QueueJob{Nodes: nodes, Seconds: limit} }
	// 4 nodes: 2 busy for 1000s, 2 free. A 4-node job waits for all four, so
	// it starts at 1000s and runs to 2000s. The two free nodes are a gap of
	// 1000s until then.
	q := QueueState{Nodes: 4, Free: 2, Jobs: []QueueJob{run(2, 1000), pend(4, 1000)}}
	for _, tc := range []struct {
		limit int
		want  []int // for 1, 2, 3 and 4 nodes
	}{
		{600, []int{0, 0, 2000, 2000}},        // fits the gap
		{1000, []int{0, 0, 2000, 2000}},       // exactly fits
		{1001, []int{2000, 2000, 2000, 2000}}, // would delay the job ahead
		{0, []int{2000, 2000, 2000, 2000}},    // no limit: behind everything
	} {
		q.ProbeS = tc.limit
		if got := EstimateWait(q, []int{1, 2, 3, 4}); !reflect.DeepEqual(got, tc.want) {
			t.Errorf("a job limited to %ds: got %v, want %v", tc.limit, got, tc.want)
		}
	}
	// Waiting jobs backfill each other too: the 1-node job behind the
	// 4-node one runs in the gap, and is gone before a new job is placed.
	q = QueueState{Nodes: 4, Free: 2, ProbeS: 500, Jobs: []QueueJob{run(2, 1000), pend(4, 1000), pend(2, 400)}}
	if got := EstimateWait(q, []int{1, 2}); !reflect.DeepEqual(got, []int{400, 400}) {
		t.Errorf("behind a backfilled job: got %v, want [400 400]", got)
	}
}

// Each queue is played on its own nodes, and a job that names no queue is
// estimated in the default one.
func TestWaitBucketsByQueue(t *testing.T) {
	q := QueueState{Nodes: 6, Free: 2, Default: "batch",
		ByQueue: map[string]QueueNodes{"batch": {Nodes: 4}, "debug": {Nodes: 2, Free: 2}},
		Jobs: []QueueJob{
			{Running: true, Nodes: 4, Seconds: 5000, Queue: "batch"},
			{Nodes: 4, Seconds: 5000, Queue: "batch"},
		}}
	b := WaitBuckets(q)
	for _, tc := range []struct {
		queue string
		nodes int
		limit int
		want  int
		known bool
	}{
		{"debug", 1, 600, 0, true}, // debug is idle whatever batch is doing
		{"debug", 2, 0, 0, true},
		{"debug", 3, 600, 0, false},    // debug has two nodes
		{"batch", 1, 600, 10000, true}, // batch is full, and then full again
		{"", 1, 600, 10000, true},      // no queue named: the default, batch
		{"nosuch", 1, 600, 0, false},   // a queue the site said nothing for: nothing is known
	} {
		got, known := waitFor(b, tc.nodes, tc.queue, tc.limit)
		if known != tc.known || (known && got != tc.want) {
			t.Errorf("%d node(s) for %ds in queue %q: got %d (known %v), want %d (known %v)", tc.nodes, tc.limit, tc.queue, got, known, tc.want, tc.known)
		}
	}
	// The estimate read is for the shortest time limit that covers the job's.
	b = WaitBuckets(QueueState{Nodes: 4, Free: 2, Jobs: []QueueJob{{Running: true, Nodes: 2, Seconds: 2000}, {Nodes: 4, Seconds: 1000}}})
	if got, _ := waitFor(b, 1, "", 600); got != 0 {
		t.Errorf("a 10-minute job: got %d, want 0 (the 15-minute estimate)", got)
	}
	if got, _ := waitFor(b, 1, "", 3000); got != 3000 {
		t.Errorf("a 50-minute job: got %d, want 3000 (the one-hour estimate does not fit the gap)", got)
	}
	if got, _ := waitFor(b, 1, "", 0); got != 3000 {
		t.Errorf("a job with no limit: got %d, want 3000", got)
	}
}

// The wait reported for a Flux site is made only of the start times its
// scheduler has planned for waiting jobs. These are the first twenty a
// production site gave (2026-12-18), of 273 planned among 8740 waiting.
func TestPlannedBucketsUseOnlyTheSchedulersPlans(t *testing.T) {
	now := time.Unix(1797554117, 0)
	var plans []PlannedStart
	for _, p := range [][2]int{{6, 1797554930}, {8, 1797556642}, {16, 1797557483}, {16, 1797557483}, {2, 1797557581},
		{2, 1797557582}, {3, 1797557590}, {4, 1797557701}, {2, 1797557788}, {3, 1797557965}, {4, 1797558173}, {4, 1797558326},
		{3, 1797558514}, {4, 1797558798}, {5, 1797558867}, {5, 1797562361}, {5, 1797562361}, {5, 1797564043}, {6, 1797564057}, {7, 1797564057}} {
		plans = append(plans, PlannedStart{Queue: "pbatch", Nodes: p[0], At: time.Unix(int64(p[1]), 0)})
	}
	site := QueueState{Nodes: 1199, Default: "pbatch", ByQueue: map[string]QueueNodes{"pbatch": {Nodes: 1081}, "pdebug": {Nodes: 52}}}
	b := plannedBuckets(plans, site, now)
	for _, tc := range []struct {
		queue string
		nodes int
		want  int
		known bool
	}{
		{"", 4, 4056, true},       // 3 and 4 nodes: seven planned, the median due in 1h7m
		{"pbatch", 4, 4056, true}, // the default queue by name is the same
		{"", 8, 8244, true},       // 5 to 8 nodes: eight planned
		{"", 1, 4056, true},       // none of one node planned: the median of all twenty
		{"", 64, 4056, true},      // nor of 33 to 64
		{"pdebug", 1, 0, false},   // nothing planned in pdebug: nothing said
	} {
		got, known := waitFor(b, tc.nodes, tc.queue, 60)
		if known != tc.known || got != tc.want {
			t.Errorf("%d node(s) in %q: got %d (known %v), want %d (known %v)", tc.nodes, tc.queue, got, known, tc.want, tc.known)
		}
	}
	if got := plannedBuckets(nil, site, now); len(got) != 0 {
		t.Errorf("with nothing planned nothing is said: %v", got)
	}
}

func TestWhoCancelledIsReadFromTheScheduler(t *testing.T) {
	me := os.Getuid()
	log := fmt.Sprintf(`{"timestamp":1.0,"name":"submit","context":{"userid":%d}}
{"timestamp":2.0,"name":"exception","context":{"type":"cancel","severity":0,"note":"","userid":%d}}
{"timestamp":3.0,"name":"clean"}`, me, me)
	if uid, ok := fluxCancelUser([]byte(log)); !ok || uid != me {
		t.Fatalf("the user that raised the cancel: %d %v", uid, ok)
	}
	if _, ok := fluxCancelUser([]byte(`{"name":"exception","context":{"type":"exec","userid":0}}`)); ok {
		t.Error("an exception that is not a cancel names nobody")
	}
	if by, _ := cancelledBy(me); by != protocol.ByOwner {
		t.Errorf("the agent's own user is the job's owner: %q", by)
	}
	if by, detail := cancelledBy(me + 1); by != protocol.ByOther || detail == "" {
		t.Errorf("another user: %q %q", by, detail)
	}
	if by, _ := slurmCancelledBy(fmt.Sprintf("CANCELLED by %d", me)); by != protocol.ByOwner {
		t.Errorf("sacct's CANCELLED by <own uid>: %q", by)
	}
	if st, err := slurmStatus(fmt.Sprintf("CANCELLED by %d", me+1), "0:0", ""); err != nil || st.State != protocol.WorkCancelled || st.CancelledBy != protocol.ByOther {
		t.Errorf("sacct's CANCELLED by <another uid>: %+v %v", st, err)
	}
	if st, _ := slurmStatus("CANCELLED", "0:0", ""); st.CancelledBy != "" {
		t.Errorf("scontrol's bare CANCELLED says nothing of whom: %q", st.CancelledBy)
	}
}
