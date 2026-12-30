package provisioner

import (
	"testing"
	"time"
)

// A type is there when the sighting nearest in time says so, a fleet when
// all its types are, and a type never seen always is.
func TestTheTimelineCloudAnswersByTheNearestSighting(t *testing.T) {
	t0 := time.Date(2026, 12, 14, 0, 0, 0, 0, time.UTC)
	now := t0
	c := NewTimelineCloud([]Offer{{Type: "scarce", Cores: 16, PricePerHour: 1, Seconds: 60}, {Type: "sure", Cores: 16, PricePerHour: 3, Seconds: 60}},
		[]Sighting{{t0, "scarce", true}, {t0.Add(time.Hour), "scarce", false}, {t0.Add(2 * time.Hour), "scarce", true}})
	c.Now = func() time.Time { return now }
	scarce, both := Fleet{{"scarce", 4}}, Fleet{{"scarce", 2}, {"sure", 2}}
	for _, x := range []struct {
		min  int
		want bool
	}{{-30, true}, {29, true}, {31, false}, {89, false}, {91, true}, {500, true}} {
		if got := c.There(scarce, t0.Add(time.Duration(x.min)*time.Minute)); got != x.want {
			t.Fatalf("at %d min: there %v", x.min, got)
		}
	}
	if !c.There(Fleet{{"sure", 4}}, t0.Add(time.Hour)) || c.There(both, t0.Add(time.Hour)) {
		t.Fatal("a type never seen is there; a fleet with a type that is not is not")
	}
	ch := c.Changes(scarce, t0, t0.Add(3*time.Hour))
	if len(ch) != 2 || c.There(scarce, ch[0]) || !c.There(scarce, ch[1]) || !c.There(scarce, ch[0].Add(-time.Second)) {
		t.Fatalf("changes %v", ch)
	}

	// Refused after 30 s, at no cost, with the type named.
	now = t0.Add(time.Hour)
	id, _ := c.Request(both)
	now = now.Add(30 * time.Second)
	if d, _ := c.Delivery(id); !d.Refused || len(d.Short) != 1 || d.Short[0] != "scarce" {
		t.Fatalf("%+v", d)
	}
	if b, _ := c.Release(id); b.Dollars != 0 || b.Seconds != 30 {
		t.Fatalf("%+v", b)
	}
	// Ready after 50 s, runs its seconds, and is paid for 50 s more.
	now = t0.Add(2 * time.Hour)
	id, _ = c.Request(scarce)
	if next := c.Next(); !next.Equal(now.Add(50 * time.Second)) {
		t.Fatalf("next %v", next)
	}
	now = now.Add(50 * time.Second)
	if d, _ := c.Delivery(id); !d.Ready {
		t.Fatalf("%+v", d)
	}
	_ = c.Run(id, nil)
	now = now.Add(59 * time.Second)
	if st, _ := c.Job(id); st.Over() {
		t.Fatal("over a second early")
	}
	now = now.Add(time.Second)
	if st, _ := c.Job(id); !st.Over() {
		t.Fatal("not over")
	}
	if b, _ := c.Release(id); b.Seconds != 160 || b.Dollars != 160.0/3600*4 {
		t.Fatalf("%+v", b)
	}
	if c.InHand() != 0 || !c.Next().IsZero() {
		t.Fatal("nothing is in hand")
	}
}
