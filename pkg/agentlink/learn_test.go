package agentlink

import (
	"testing"
	"time"

	"github.com/converged-computing/fluxq/pkg/protocol"
)

// site is one agent in a test, with the next sequence number it speaks with.
type site struct {
	t     *testing.T
	l     *Link
	id    string
	name  string
	seq   uint64
	clock *clock
}

func newSite(t *testing.T, l *Link, c *clock, name string) *site {
	t.Helper()
	s := &site{t: t, l: l, name: name, clock: c, id: join(t, l, name)}
	report(t, l, c, s.id, name, 8)
	return s
}

func (s *site) say(typ protocol.Type, body any) {
	s.t.Helper()
	s.seq++
	if _, err := s.l.Sync(s.id, protocol.Batch{Messages: []protocol.Envelope{msg(s.t, typ, s.id, s.seq, body)}}, 0); err != nil {
		s.t.Fatal(err)
	}
}

// take offers the site a one-node job and has it accept.
func (s *site) take(work string) {
	s.t.Helper()
	if _, err := s.l.OfferSized(s.name, work, 1, signedJob(s.t), 1); err != nil {
		s.t.Fatal(err)
	}
	s.say(protocol.TypeAccept, protocol.Accept{Work: work, Attempt: 1, Native: "f"})
}

func (s *site) learned() Learned {
	s.t.Helper()
	v, ok := s.l.Learned(s.name, Ask{Nodes: 1})
	if !ok {
		s.t.Fatalf("no view of %s, which has an agent", s.name)
	}
	return v
}

func near(got int, want time.Duration) bool {
	w := want.Seconds()
	return float64(got) >= w*0.8 && float64(got) <= w*1.25
}

// The control plane learns how long a site makes a job wait from the jobs it
// sent there, and says so for a site that states nothing.
func TestTheWaitAtASiteIsLearnedFromTheJobsSentThere(t *testing.T) {
	c := &clock{time.Now()}
	l := New(NewMemory(), Config{})
	l.Now = c.now
	hooked(l)
	slow, quick, fresh := newSite(t, l, c, "slow"), newSite(t, l, c, "quick"), newSite(t, l, c, "fresh")

	// Nothing has started anywhere: nothing is known, and it is not made up.
	if v := slow.learned(); v.Known || v.Out != 0 {
		t.Fatalf("before any job: %+v", v)
	}

	// A job is out at the slow site and has not started: that much is known
	// of it at once, without any model.
	slow.take("s0")
	c.t = c.t.Add(10 * time.Minute)
	if v := slow.learned(); v.Known || v.Out != 1 || v.OutNodes != 1 || v.OpenS < 590 {
		t.Fatalf("one job there for ten minutes, not started: %+v", v)
	}
	slow.say(protocol.TypeUpdate, protocol.Update{Work: "s0", Attempt: 1, State: protocol.WorkRunning})
	if v := slow.learned(); !v.Known || v.Seen != 1 || v.Out != 0 || !near(v.WaitS, 10*time.Minute) {
		t.Fatalf("after one job that waited ten minutes: %+v", v)
	}

	// A quick site's jobs are over before anyone sees them run. The site's
	// scheduler recorded the wait, and that is learned from; our own clock
	// saw the whole job, which is all it can vouch for.
	for _, work := range []string{"q1", "q2", "q3"} {
		quick.take(work)
		c.t = c.t.Add(30 * time.Second)
		waited := 5.0
		quick.say(protocol.TypeUpdate, protocol.Update{Work: work, Attempt: 1, State: protocol.WorkCompleted, WaitedS: &waited})
	}
	if v := quick.learned(); !v.Known || v.Seen != 3 || v.WaitS < 3 || v.WaitS > 8 {
		t.Fatalf("three jobs the scheduler says waited five seconds: %+v", v)
	}
	// A site cannot say a job waited longer than we saw it there at all,
	// and a wait that makes no sense is not taken.
	quick.take("q4")
	c.t = c.t.Add(10 * time.Second)
	long := 86400.0
	quick.say(protocol.TypeUpdate, protocol.Update{Work: "q4", Attempt: 1, State: protocol.WorkCompleted, WaitedS: &long})
	if v := quick.learned(); v.WaitS > 12 {
		t.Errorf("a job that was there ten seconds was learned to have waited a day: %+v", v)
	}
	quick.take("q5")
	bad := -4.0
	quick.say(protocol.TypeUpdate, protocol.Update{Work: "q5", Attempt: 1, State: protocol.WorkCompleted, WaitedS: &bad})
	if v := quick.learned(); v.Seen != 4 {
		t.Errorf("a negative wait was learned from: %+v", v)
	}
	// A job that ended with no word on its wait, and was never seen
	// running, teaches nothing.
	quick.take("q6")
	quick.say(protocol.TypeUpdate, protocol.Update{Work: "q6", Attempt: 1, State: protocol.WorkCompleted})
	if v := quick.learned(); v.Seen != 4 {
		t.Errorf("a job whose wait nobody saw was learned from: %+v", v)
	}

	// A site nothing has started at is taken to be like the ones that are
	// known, between them, and far less surely than either.
	v := fresh.learned()
	if !v.Known || v.Seen != 0 || v.WaitS <= quick.learned().WaitS || v.WaitS >= slow.learned().WaitS {
		t.Fatalf("an unknown site, between a site of seconds and one of ten minutes: %+v", v)
	}
	if v.Spread <= slow.learned().Spread {
		t.Errorf("an unknown site is held as surely as a known one: %.2f against %.2f", v.Spread, slow.learned().Spread)
	}

	// What was expected when a job was sent is kept with it.
	slow.take("s1")
	w, _ := l.Store.GetWork("s1", 1)
	if w.LearnedS == nil || !near(*w.LearnedS, 10*time.Minute) || w.Nodes != 1 {
		t.Errorf("the job does not carry what was expected of it: %+v", w)
	}
}

// What is learned survives a restart of the control plane: it is kept with
// the agent.
func TestWhatIsLearnedIsKept(t *testing.T) {
	c := &clock{time.Now()}
	store := NewMemory()
	l := New(store, Config{})
	l.Now = c.now
	hooked(l)
	s := newSite(t, l, c, "hazel")
	s.take("a")
	c.t = c.t.Add(time.Minute)
	s.say(protocol.TypeUpdate, protocol.Update{Work: "a", Attempt: 1, State: protocol.WorkRunning})

	again := New(store, Config{})
	again.Now = c.now
	hooked(again)
	if err := again.Restore(); err != nil {
		t.Fatal(err)
	}
	v, ok := again.Learned("hazel", Ask{Nodes: 1})
	if !ok || !v.Known || !near(v.WaitS, time.Minute) {
		t.Fatalf("after a restart: %+v %v", v, ok)
	}
}
