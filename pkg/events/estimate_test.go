package events

import (
	"testing"
	"time"

	"github.com/converged-computing/fluxq/pkg/estimate"
)

// story appends what happens to jobs sent to a site that starts them after
// waited, as the control plane writes it.
func story(l *Log, clock *time.Time, site string, jobs []string, waited time.Duration, said *int) {
	for _, job := range jobs {
		_, _ = l.Append(Event{Kind: "site.offer", Job: job, Cluster: site, Attempt: 1, Nodes: 4, SaidWaitS: said})
		_, _ = l.Append(Event{Kind: "job.offered", Job: job, Cluster: site, Attempt: 1})
		*clock = clock.Add(waited)
		_, _ = l.Append(Event{Kind: "job.running", Job: job, Cluster: site, Attempt: 1})
		*clock = clock.Add(time.Minute)
		_, _ = l.Append(Event{Kind: "job.completed", Job: job, Cluster: site, Attempt: 1})
	}
}

func TestTheEstimateIsLearnedFromTheLogAlone(t *testing.T) {
	clock := time.Date(2026, 12, 27, 0, 0, 0, 0, time.UTC)
	l := New(NewMemory(0))
	l.Now = func() time.Time { return clock }
	live, _ := estimate.Named(estimate.NameMixed)
	if n, err := l.Feed(live); err != nil || n != 0 {
		t.Fatalf("feeding from an empty log: %d %v", n, err)
	}
	said := 200000
	story(l, &clock, "dane", []string{"a", "b", "c"}, 30*time.Second, &said)
	mark := l.Head()
	story(l, &clock, "aws", []string{"d", "e"}, 110*time.Second, nil)
	// One sent to a site that does not start it, and taken back.
	_, _ = l.Append(Event{Kind: "site.offer", Job: "f", Cluster: "tuo", Attempt: 1, Nodes: 4})
	clock = clock.Add(20 * time.Minute)
	_, _ = l.Append(Event{Kind: "job.requeued", Job: "f", Cluster: "tuo", Attempt: 1})
	// A job sent into an allocation of ours waits in no queue.
	_, _ = l.Append(Event{Kind: "site.offer", Job: "g", Cluster: "dane", Attempt: 1})

	ask := estimate.Ask{Nodes: 4, SaidS: &said}
	got, ok := live.Predict("dane", ask, clock)
	if !ok || got.WaitS > 120 {
		t.Fatalf("dane, live: %v %v", got, ok)
	}
	if stuck, _ := live.Predict("tuo", estimate.Ask{Nodes: 4}, clock); stuck.WaitS < 300 {
		t.Fatalf("a site that held a job twenty minutes unstarted: %d s", stuck.WaitS)
	}

	// A second estimator given the same log is where the first is: this is
	// a restart.
	again, _ := estimate.Named(estimate.NameMixed)
	l2 := New(l.store)
	l2.Now = l.Now
	if n, err := l2.Feed(again); err != nil || n == 0 {
		t.Fatalf("feeding from the log: %d %v", n, err)
	}
	for _, site := range []string{"dane", "aws", "tuo", "corona"} {
		x, okx := live.Predict(site, ask, clock)
		y, oky := again.Predict(site, ask, clock)
		if okx != oky || x.WaitS != y.WaitS {
			t.Fatalf("%s: live %v %v, from the log %v %v", site, x, okx, y, oky)
		}
	}

	// One stretch of the log, hours later, is as fresh as it was: the
	// same to every rule that starts from it.
	first, _ := estimate.Named(estimate.NameMixed)
	later := clock.Add(9 * time.Hour)
	if n, err := l.Relearn(first, 1, mark, later); err != nil || n != 9 {
		t.Fatalf("relearning from the first stretch: %d events, %v", n, err)
	}
	if _, ok := first.Predict("aws", estimate.Ask{Nodes: 4}, later); !ok {
		t.Fatal("after the stretch something is known of every site (they are taken to be like dane)")
	}
	d, _ := first.Predict("dane", ask, later.Add(time.Minute))
	if d.WaitS > 120 {
		t.Fatalf("dane from the first stretch, nine hours on: %d s", d.WaitS)
	}
	// And nothing is nothing.
	if _, err := l.Relearn(first, 1, 0, time.Time{}); err != nil {
		t.Fatal(err)
	}
	first.Reset()
	if _, ok := first.Predict("dane", estimate.Ask{Nodes: 4}, later); ok {
		t.Fatal("an estimate after forgetting")
	}
}
