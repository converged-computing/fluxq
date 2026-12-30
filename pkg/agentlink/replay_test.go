package agentlink

import (
	"testing"
	"time"
)

func TestReplaySendsToASiteThatDeliversAndHoldsOneThatDoesNot(t *testing.T) {
	t0 := time.Date(2026, 12, 10, 0, 0, 0, 0, time.UTC)
	seq := func(kept bool) []Attempt {
		var as []Attempt
		for i := 0; i < 20; i++ {
			at := t0.Add(time.Duration(i) * 17 * time.Minute)
			as = append(as, Attempt{Sent: at, Known: at.Add(15 * time.Minute), Kept: kept})
		}
		return as
	}
	count := func(sent []bool) (n int) {
		for _, s := range sent {
			if s {
				n++
			}
		}
		return n
	}
	if n := count(Replay(seq(true), Config{})); n != 20 {
		t.Errorf("a site that always delivers was sent %d of 20 requests", n)
	}
	sent := Replay(seq(false), Config{})
	if n := count(sent); n >= 15 || n < 3 {
		t.Errorf("a site that never delivers was sent %d of 20 requests; want some held and some probes", n)
	}
	if !sent[0] || !sent[1] {
		t.Error("the first requests go before anything is known against the site")
	}
}
