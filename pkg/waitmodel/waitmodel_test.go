package waitmodel

import (
	"math"
	"math/rand"
	"testing"
	"time"
)

var t0 = time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)

func within(got int, want, factor float64) bool {
	return float64(got)+1 >= (want+1)/factor && float64(got)+1 <= (want+1)*factor
}

func TestNothingIsKnownOfASiteNoJobStartedAt(t *testing.T) {
	var m Model
	if _, ok := m.Predict(Ask{Nodes: 1}, t0, 0); ok {
		t.Fatal("a site no job has started at has an estimate")
	}
}

func TestTheFirstJobSetsTheEstimate(t *testing.T) {
	var m Model
	m.Observe(Ask{Nodes: 2}, 10*time.Minute, t0, 0)
	e, ok := m.Predict(Ask{Nodes: 2}, t0, 0)
	if !ok || !within(e.WaitS, 600, 1.1) {
		t.Fatalf("after one job that waited 600 s: %+v", e)
	}
	if e.Seen != 1 {
		t.Errorf("seen %d", e.Seen)
	}
}

// Waits drawn around a site's own level are learned, and a site that makes
// later jobs wait longer is learned to.
func TestItLearnsThatJobsBehindOurOwnWaitLonger(t *testing.T) {
	r := rand.New(rand.NewSource(1))
	var m Model
	now := t0
	for i := 0; i < 60; i++ {
		ahead := i % 8
		// 60 s alone, and each job ahead adds its like: 60 * (1 + ahead).
		wait := 60 * float64(1+ahead) * math.Exp(0.2*r.NormFloat64())
		now = now.Add(time.Minute)
		m.Observe(Ask{Nodes: 1, Ahead: ahead}, time.Duration(wait*float64(time.Second)), now, 0)
	}
	alone, _ := m.Predict(Ask{Nodes: 1}, now, 0)
	behind, _ := m.Predict(Ask{Nodes: 1, Ahead: 7}, now, 0)
	if !within(alone.WaitS, 60, 1.5) {
		t.Errorf("alone: %d s, about 60 was to be learned", alone.WaitS)
	}
	if !within(behind.WaitS, 480, 1.5) {
		t.Errorf("behind seven: %d s, about 480 was to be learned", behind.WaitS)
	}
	if alone.Spread > 0.6 {
		t.Errorf("its errors were about 0.2 in the logarithm; it says %.2f", alone.Spread)
	}
}

func TestWhatItKnowsGrowsOld(t *testing.T) {
	var m Model
	now := t0
	for i := 0; i < 10; i++ {
		now = now.Add(time.Minute)
		m.Observe(Ask{Nodes: 1}, time.Hour, now, time.Hour)
	}
	fresh, _ := m.Predict(Ask{Nodes: 1}, now, time.Hour)
	stale, _ := m.Predict(Ask{Nodes: 1}, now.Add(6*time.Hour), time.Hour)
	if stale.Spread <= fresh.Spread {
		t.Errorf("six half-lives on it is as sure as it was: %.2f then, %.2f now", fresh.Spread, stale.Spread)
	}
	if stale.WaitS != fresh.WaitS {
		t.Errorf("growing old changes how sure it is, not what it expects: %d, %d", fresh.WaitS, stale.WaitS)
	}
	// And the site has changed: three jobs are enough to follow it there.
	later := now.Add(6 * time.Hour)
	for i := 0; i < 3; i++ {
		later = later.Add(time.Minute)
		m.Observe(Ask{Nodes: 1}, time.Minute, later, time.Hour)
	}
	if e, _ := m.Predict(Ask{Nodes: 1}, later, time.Hour); !within(e.WaitS, 60, 2) {
		t.Errorf("after three jobs that waited a minute, six hours after ten that waited an hour: %d s", e.WaitS)
	}
}

func TestAnUnknownSiteIsTakenToBeLikeTheKnownOnes(t *testing.T) {
	if _, ok := Pool(nil); ok {
		t.Fatal("no site is known, and there is an estimate")
	}
	e, ok := Pool([]Estimate{{WaitS: 60, Spread: 0.3}, {WaitS: 6000, Spread: 0.3}})
	if !ok || !within(e.WaitS, 600, 1.05) {
		t.Fatalf("between a minute and a hundred minutes, in the logarithm, is ten: %+v", e)
	}
	if e.Spread < 3 {
		t.Errorf("the two differ a hundredfold, and it is this sure of a third: %.2f", e.Spread)
	}
	// Optimism: a wait the job may well beat is much shorter where little is known.
	if e.At(-1) >= e.WaitS/10 {
		t.Errorf("one deviation below %d is %d", e.WaitS, e.At(-1))
	}
}
