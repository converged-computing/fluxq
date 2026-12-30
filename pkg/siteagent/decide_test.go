package siteagent

import (
	"reflect"
	"testing"

	"github.com/converged-computing/fluxq/pkg/protocol"
)

func obs(predicted, actual int) WaitObservation {
	return WaitObservation{Nodes: 1, PredictedS: predicted, ActualS: actual}
}

func TestWindowedLearnsHowWrongTheSimpleEstimateHasBeen(t *testing.T) {
	// A full four-node site: the job on it has 1000s left by its limit.
	full := QueueState{Nodes: 4, Jobs: []QueueJob{{Running: true, Nodes: 4, Seconds: 1000}}}
	idle := QueueState{Nodes: 4, Free: 4}
	shapes := []int{1, 4, 8}
	w := Windowed{}

	// Nothing seen, or too little: the simple estimate, unchanged.
	for _, seen := range [][]WaitObservation{nil, {obs(600, 60), obs(600, 60), obs(600, 60), obs(600, 60)}} {
		if got := w.Estimate(full, shapes, seen); !reflect.DeepEqual(got, []int{1000, 1000, -1}) {
			t.Errorf("with %d observations: %v, want the first-come-first-served estimate", len(seen), got)
		}
	}
	// Jobs here have been starting in a quarter of the predicted time
	// (they end long before their limits). One wild observation does not
	// move the median.
	quarter := []WaitObservation{obs(400, 100), obs(800, 200), obs(1200, 300), obs(400, 100), obs(2000, 500), obs(100, 9000)}
	if got := w.Estimate(full, shapes, quarter); !reflect.DeepEqual(got, []int{250, 250, -1}) {
		t.Errorf("after jobs waited a quarter of what was predicted: %v, want [250 250 -1]", got)
	}
	// That says nothing about jobs predicted to start at once.
	if got := w.Estimate(idle, shapes, quarter); !reflect.DeepEqual(got, []int{0, 0, -1}) {
		t.Errorf("an idle site, with nothing seen of jobs that start at once: %v", got)
	}
	// Jobs predicted to start at once have really taken about 20s: the
	// site's floor. It replaces "no wait" and leaves a real wait alone.
	floor := []WaitObservation{obs(0, 18), obs(0, 20), obs(5, 22), obs(0, 20), obs(0, 300)}
	if got := w.Estimate(idle, shapes, floor); !reflect.DeepEqual(got, []int{20, 20, -1}) {
		t.Errorf("after jobs that should start at once took 20s: %v", got)
	}
	if got := w.Estimate(full, shapes, floor); !reflect.DeepEqual(got, []int{1000, 1000, -1}) {
		t.Errorf("the floor must not change a predicted wait: %v", got)
	}
	// It forgets: only the window counts. Old observations said a quarter;
	// the last five say the estimate has been right.
	seen := append(append([]WaitObservation(nil), quarter...), obs(500, 500), obs(500, 500), obs(500, 500), obs(500, 500), obs(500, 500))
	if got := (Windowed{Window: 5}).Estimate(full, shapes, seen); !reflect.DeepEqual(got, []int{1000, 1000, -1}) {
		t.Errorf("with a window of the last five: %v", got)
	}
	// However strange the window, the correction stays within bounds.
	never := []WaitObservation{obs(1000, 0), obs(1000, 0), obs(1000, 0), obs(1000, 0), obs(1000, 0)}
	if got := w.Estimate(full, shapes, never)[0]; got != 50 {
		t.Errorf("jobs that never waited: %d, want the lower bound of 5%% of 1000", got)
	}
	forever := []WaitObservation{obs(100, 99999), obs(100, 99999), obs(100, 99999), obs(100, 99999), obs(100, 99999)}
	if got := w.Estimate(full, shapes, forever)[0]; got != 3000 {
		t.Errorf("jobs that waited far longer: %d, want the upper bound of 3x", got)
	}
	bad := []WaitObservation{obs(-1, 5), obs(5, -1), obs(-1, -1), obs(-9, 5), obs(5, -9)}
	if got := w.Estimate(full, shapes, bad); !reflect.DeepEqual(got, []int{1000, 1000, -1}) {
		t.Errorf("observations that make no sense must be ignored: %v", got)
	}
}

func TestWaitEstimatorsByName(t *testing.T) {
	for name, want := range map[string]string{"": "scheduler", "scheduler": "scheduler", "fcfs": "fcfs", "windowed": "windowed"} {
		e, err := WaitEstimatorFor(name)
		if err != nil || e.Name() != want {
			t.Errorf("WaitEstimatorFor(%q): %v %v", name, e, err)
		}
	}
	if _, err := WaitEstimatorFor("oracle"); err == nil {
		t.Error("an unknown estimator must be refused")
	}
	q := QueueState{Nodes: 2, Jobs: []QueueJob{{Running: true, Nodes: 2, Seconds: 90}}}
	if got := (FCFS{}).Estimate(q, []int{1}, []WaitObservation{obs(90, 1), obs(90, 1), obs(90, 1), obs(90, 1), obs(90, 1)}); got[0] != 90 {
		t.Errorf("FCFS must ignore what was seen: %v", got)
	}
}

func TestDeclineOverWait(t *testing.T) {
	d := DeclineOverWait{MaxWaitS: 600}
	shared := OfferFacts{Target: protocol.TargetShared, Nodes: 1, WaitKnown: true}
	for _, tc := range []struct {
		name   string
		f      OfferFacts
		accept bool
	}{
		{"a job that would start soon enough", with(shared, 600), true},
		{"a job that would wait too long", with(shared, 601), false},
		{"a job when nothing is known of the wait", OfferFacts{Target: protocol.TargetShared, EstWaitS: 9999}, true},
		{"a job for an allocation, which has no queue of others", OfferFacts{Target: "a1", EstWaitS: 9999, WaitKnown: true}, true},
	} {
		got := d.Offer(tc.f)
		if got.Accept != tc.accept {
			t.Errorf("%s: accept=%v, want %v", tc.name, got.Accept, tc.accept)
		}
		if !got.Accept && (got.Detail == "" || got.RetryAfterS < 60 || got.RetryAfterS > 3600) {
			t.Errorf("%s: a refusal must say why and suggest when: %+v", tc.name, got)
		}
	}
	if !(AcceptAll{}).Offer(with(shared, 1<<30)).Accept {
		t.Error("AcceptAll takes everything")
	}
}

func with(f OfferFacts, wait int) OfferFacts { f.EstWaitS = wait; return f }
