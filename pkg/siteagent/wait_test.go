package siteagent

import (
	"reflect"
	"testing"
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
		got = append(got, b.Nodes)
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
