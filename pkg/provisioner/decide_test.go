package provisioner

import (
	"encoding/json"
	"fmt"
	"math"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/converged-computing/fluxq/pkg/protocol"
	"github.com/converged-computing/fluxq/pkg/siteagent"
)

// market is a cloud with two types of 16 cores: "fast", which is there only
// when in says so, and "slow", which always is. A request for a type that is
// not there is refused 20 s after it is made; a fleet is ready after 45 s
// and its job runs for its slowest type's seconds.
type market struct {
	now  func() time.Time
	in   func(time.Time) bool
	reqs map[string]*marketReq
	n    int
}

type marketReq struct {
	fleet       Fleet
	at, started time.Time
	ok          bool
}

func (m *market) Name() string { return "the market" }
func (m *market) Offers() []Offer {
	return []Offer{{Type: "fast", Cores: 16, PricePerHour: 1, Seconds: 60}, {Type: "slow", Cores: 16, PricePerHour: 2, Seconds: 120}}
}
func (m *market) Request(f Fleet) (string, error) {
	m.n++
	id := fmt.Sprint("r", m.n)
	if m.reqs == nil {
		m.reqs = map[string]*marketReq{}
	}
	m.reqs[id] = &marketReq{fleet: f, at: m.now(), ok: f.Counts()["fast"] == 0 || m.in(m.now())}
	return id, nil
}
func (m *market) Delivery(id string) (Delivery, error) {
	r := m.reqs[id]
	d := Delivery{Asked: r.fleet.Instances()}
	switch since := m.now().Sub(r.at); {
	case !r.ok && since >= 20*time.Second:
		d.Refused, d.Reason, d.Short = true, "no capacity", []string{"fast"}
	case r.ok && since >= 45*time.Second:
		d.Supplied, d.Ready = d.Asked, true
	}
	return d, nil
}
func (m *market) Run(id string, _ []byte) error { m.reqs[id].started = m.now(); return nil }
func (m *market) Job(id string) (siteagent.JobStatus, error) {
	r := m.reqs[id]
	secs := 60.0
	if r.fleet.Counts()["slow"] > 0 {
		secs = 120
	}
	if m.now().Sub(r.started).Seconds() >= secs {
		return siteagent.JobStatus{State: protocol.WorkCompleted, Exit: &protocol.Exit{}}, nil
	}
	return siteagent.JobStatus{State: protocol.WorkRunning}, nil
}
func (m *market) Release(id string) (Bill, error) {
	r := m.reqs[id]
	if !r.ok {
		return Bill{Seconds: 20}, nil
	}
	s := m.now().Sub(r.at).Seconds()
	return Bill{Seconds: s, Dollars: s / 3600 * 4}, nil
}

// valueJob is four nodes of 16 cores, signed with what an hour is worth when
// perHour is not negative.
func valueJob(perHour float64) []byte {
	user := `{}`
	if perHour >= 0 {
		user = fmt.Sprintf(`{"value_per_hour":%g}`, perHour)
	}
	return []byte(`{"version":1,
	 "resources":[{"type":"node","count":4,"with":[{"type":"slot","count":16,"label":"default","with":[{"type":"core","count":1}]}]}],
	 "tasks":[{"command":["lmp"],"slot":"default","count":{"per_slot":1}}],
	 "attributes":{"system":{"duration":600},"user":` + user + `}}`)
}

func bazaar(t *testing.T, d Decider, in func(time.Time) bool) (*Backend, *market, *clock) {
	t.Helper()
	c := &clock{time.Date(2026, 12, 15, 0, 0, 0, 0, time.UTC)}
	m := &market{now: c.now, in: in}
	pol := &siteagent.ProvisionPolicy{Types: []string{"fast", "slow"}, MaxInstances: 4, MaxPricePerHour: 60, MaxSpendPerJob: 100}
	return &Backend{Cloud: m, Dir: t.TempDir(), Policy: pol, Decider: d, Now: c.now, MaxTries: 20}, m, c
}

// drive is run, a second at a time.
func drive(t *testing.T, b *Backend, c *clock, work string, js []byte) (siteagent.JobStatus, time.Duration) {
	t.Helper()
	native, err := b.Render(js, work, 1)
	if err != nil {
		t.Fatal(err)
	}
	start := c.now()
	id, err := b.Submit(native)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 4*3600; i++ {
		st, err := b.Status(id)
		if err != nil {
			t.Fatal(err)
		}
		if st.Over() {
			return st, c.now().Sub(start)
		}
		c.advance(time.Second)
	}
	t.Fatalf("%s was not over after four hours", work)
	return siteagent.JobStatus{}, 0
}

func decisions(t *testing.T, b *Backend) []Decision {
	t.Helper()
	blob, err := os.ReadFile(b.decisionsPath())
	if err != nil {
		t.Fatal(err)
	}
	var out []Decision
	for _, line := range strings.Split(strings.TrimSpace(string(blob)), "\n") {
		var d Decision
		if err := json.Unmarshal([]byte(line), &d); err != nil {
			t.Fatal(err)
		}
		out = append(out, d)
	}
	return out
}

func acts(ds []Decision) string {
	var out []string
	for _, d := range ds {
		s := d.Action
		if d.Fleet != nil {
			s += " " + d.Fleet.String()
		}
		out = append(out, s)
	}
	return strings.Join(out, "; ")
}

func near(a, b float64) bool { return math.Abs(a-b) < 1e-9 }

func TestSupplyIsReadByTypeAndAnOutageEndsAsFarOffAsItHasLasted(t *testing.T) {
	t0 := time.Date(2026, 12, 15, 0, 0, 0, 0, time.UTC)
	fast, mixed := Fleet{{"fast", 4}}, Fleet{{"slow", 1}, {"fast", 3}}
	if p := Supply(nil, "fast", t0); p != 1 {
		t.Errorf("a type never asked for: %v", p)
	}
	// One refusal: out, for five minutes at least.
	tries := []Try{{At: t0, Fleet: fast, Outcome: "refused", Short: []string{"fast"}}}
	if p := Supply(tries, "fast", t0); p != 0 {
		t.Errorf("just refused: %v", p)
	}
	if p := Supply(tries, "fast", t0.Add(5*time.Minute)); !near(p, 0.5) {
		t.Errorf("five minutes after one refusal: %v", p)
	}
	// Refused again 20 minutes on, in a fleet with another type: the outage
	// has lasted 20 minutes, and says nothing of the other type.
	tries = append(tries, Try{At: t0.Add(20 * time.Minute), Fleet: mixed, Outcome: "refused", Short: []string{"fast"}})
	if p := Supply(tries, "fast", t0.Add(40*time.Minute)); !near(p, 0.5) {
		t.Errorf("20 minutes after an outage of 20: %v", p)
	}
	if p := Supply(tries, "slow", t0.Add(40*time.Minute)); p != 1 {
		t.Errorf("the type that was not short: %v", p)
	}
	if p := chance(tries, mixed, t0.Add(25*time.Minute)); !near(p, 0.2) {
		t.Errorf("a fleet is as likely as its scarcest type: %v", p)
	}
	// It comes: the outage is over. It is there now, and still there five
	// minutes on as likely as not; past that it is the share that came.
	tries = append(tries, Try{At: t0.Add(time.Hour), Fleet: fast, Outcome: "delivered"})
	if p := Supply(tries, "fast", t0.Add(time.Hour)); p != 1 {
		t.Errorf("as it is delivered: %v", p)
	}
	// A request the cloud would not take, and one we cancelled, say nothing.
	tries = append(tries, Try{At: t0.Add(2 * time.Hour), Fleet: fast, Outcome: "refused", Reason: "held"},
		Try{At: t0.Add(2 * time.Hour), Fleet: fast, Outcome: "cancelled"})
	// An hour on: the spell of 5 minutes is over with chance 12/13, and the
	// share of 2 in 4, from a record of an hour that is an hour old, is
	// believed half: 3 in 4.
	if p := Supply(tries, "fast", t0.Add(2*time.Hour)); !near(p, 1.0/13+12.0/13*0.75) {
		t.Errorf("after what is not supply: %v", p)
	}
}

func TestWithTimeDearARefusedJobTakesWhatIsThere(t *testing.T) {
	b, _, c := bazaar(t, Expected{}, func(time.Time) bool { return false })
	st, took := drive(t, b, c, "dear", valueJob(100))
	if st.State != protocol.WorkCompleted {
		t.Fatalf("state %s: %s", st.State, st.Detail)
	}
	ds := decisions(t, b)
	if got := acts(ds); got != "ask 4 x fast; ask 4 x slow" {
		t.Fatalf("decisions: %s", got)
	}
	if !ds[0].Stated || ds[0].PerHour != 100 || ds[0].Expected <= 0 || len(ds[0].Options) == 0 {
		t.Errorf("the decision does not carry what it was made with: %+v", ds[0])
	}
	if took > 4*time.Minute {
		t.Errorf("took %s", took)
	}
	// A refusal three minutes old is worth asking about again, at 20 s a
	// refusal. As the outage goes on, it is asked about no more.
	n := 0
	for i := 0; i < 10; i++ {
		n = len(decisions(t, b))
		drive(t, b, c, fmt.Sprint("dear-", i), valueJob(100))
	}
	if got := acts(decisions(t, b)[n:]); got != "ask 4 x slow" {
		t.Errorf("the tenth job after: %s", got)
	}
	if got := acts(decisions(t, b)[2:4]); got != "ask 4 x fast; ask 4 x slow" {
		t.Errorf("the job after: %s", got)
	}
	tries := b.Tries()
	if tries[0].Chance == 0 || tries[1].Chance == 0 {
		t.Errorf("a try keeps the chance it was asked with: %+v", tries[:2])
	}
}

func TestWithTimeCheapARefusedJobWaitsAndAsksAgain(t *testing.T) {
	back := time.Date(2026, 12, 15, 0, 8, 0, 0, time.UTC)
	b, _, c := bazaar(t, Expected{}, func(now time.Time) bool { return !now.Before(back) })
	st, took := drive(t, b, c, "cheap", valueJob(0.5))
	if st.State != protocol.WorkCompleted {
		t.Fatalf("state %s: %s", st.State, st.Detail)
	}
	ds := decisions(t, b)
	got := acts(ds)
	if !strings.HasPrefix(got, "ask 4 x fast; wait 4 x fast; ask 4 x fast") || strings.Contains(got, "slow") {
		t.Fatalf("decisions: %s", got)
	}
	last := b.Tries()[len(b.Tries())-1]
	if last.Outcome != "delivered" || last.Fleet.String() != "4 x fast" {
		t.Errorf("ran on %+v", last)
	}
	if took < 8*time.Minute || took > 45*time.Minute {
		t.Errorf("took %s", took)
	}
	for _, d := range ds {
		if d.Action == ActWait && (d.WaitS <= 0 || d.Reason == "" || d.Expected <= 0) {
			t.Errorf("a wait says how long, why and at what expected cost: %+v", d)
		}
	}
}

func TestAJobThatMayWaitNoLongerSubstitutes(t *testing.T) {
	for _, d := range []Decider{Expected{}, Patient{Every: 2 * time.Minute}} {
		b, _, c := bazaar(t, d, func(time.Time) bool { return false })
		b.MaxWait = 6 * time.Minute
		st, took := drive(t, b, c, "bounded", valueJob(0))
		if st.State != protocol.WorkCompleted {
			t.Fatalf("%s: state %s: %s", d.Name(), st.State, st.Detail)
		}
		ds := decisions(t, b)
		waited := 0.0
		for _, x := range ds {
			if x.Action == ActWait {
				waited += x.WaitS
			}
		}
		if waited == 0 || waited > 360 {
			t.Errorf("%s: waited %v s of 360 allowed: %s", d.Name(), waited, acts(ds))
		}
		if last := b.Tries()[len(b.Tries())-1]; last.Fleet.String() != "4 x slow" || last.Outcome != "delivered" {
			t.Errorf("%s: ran on %+v", d.Name(), last)
		}
		if took > 12*time.Minute {
			t.Errorf("%s: took %s", d.Name(), took)
		}
	}
}

func TestAlwaysWaitAsksAgainForItsFirstChoice(t *testing.T) {
	back := time.Date(2026, 12, 15, 0, 5, 0, 0, time.UTC)
	b, _, c := bazaar(t, Patient{Every: 2 * time.Minute}, func(now time.Time) bool { return !now.Before(back) })
	st, _ := drive(t, b, c, "patient", valueJob(100))
	if st.State != protocol.WorkCompleted {
		t.Fatalf("state %s: %s", st.State, st.Detail)
	}
	want := "ask 4 x fast; wait 4 x fast; ask 4 x fast; wait 4 x fast; ask 4 x fast; wait 4 x fast; ask 4 x fast"
	if got := acts(decisions(t, b)); got != want {
		t.Errorf("decisions: %s", got)
	}
}

func TestAlwaysSubstituteUsesTheJobsOwnValueOfTime(t *testing.T) {
	// The provisioner's own order is by the cost of a run, which is fast's.
	b, _, c := bazaar(t, InOrder{Strategy: Weighted{}}, func(time.Time) bool { return true })
	drive(t, b, c, "own", valueJob(-1))
	if d := decisions(t, b)[0]; d.Stated || d.Fleet.String() != "4 x fast" {
		t.Errorf("without a stated value: %+v", d)
	}
	ds := decisions(t, b)
	drive(t, b, c, "stated", valueJob(7))
	if d := decisions(t, b)[len(ds)]; !d.Stated || d.PerHour != 7 || !strings.Contains(d.By, "$7 an hour") {
		t.Errorf("with a stated value: %+v", d)
	}
}

func TestAJobThatWaitsHoldsNothingAndIsStillWaitingAfterARestart(t *testing.T) {
	b, m, c := bazaar(t, Patient{Every: 10 * time.Minute}, func(time.Time) bool { return false })
	native, _ := b.Render(valueJob(1), "w", 1)
	id, err := b.Submit(native)
	if err != nil {
		t.Fatal(err)
	}
	c.advance(30 * time.Second)
	st, _ := b.Status(id)
	if st.State != protocol.WorkPending || !strings.Contains(st.Detail, "waiting until") {
		t.Fatalf("after the refusal: %+v", st)
	}
	// Another agent on the same directory: it knows of the wait.
	again := &Backend{Cloud: m, Dir: b.Dir, Policy: b.Policy, Decider: b.Decider, Now: c.now, MaxTries: 20}
	c.advance(time.Minute)
	if st, _ := again.Status(id); !strings.Contains(st.Detail, "waiting until") {
		t.Fatalf("after a restart: %+v", st)
	}
	if len(m.reqs) != 1 {
		t.Fatalf("a wait made %d requests", len(m.reqs))
	}
	ids, err := again.GiveBack()
	if err != nil || len(ids) != 1 {
		t.Fatalf("give back: %v %v", ids, err)
	}
	if st, _ := again.Status(id); st.State != protocol.WorkCancelled {
		t.Errorf("after giving back: %+v", st)
	}
}

type greedy struct{}

func (greedy) Name() string { return "greedy" }
func (greedy) Decide(s Situation) Decision {
	return Decision{Action: ActWait, WaitS: 7200, Fleet: s.Cands[0].Fleet, Reason: "two hours"}
}

func TestADeciderCannotMakeAJobWaitLongerThanItMay(t *testing.T) {
	b, m, c := bazaar(t, greedy{}, func(time.Time) bool { return true })
	st, _ := drive(t, b, c, "g", valueJob(1))
	if st.State != protocol.WorkReturned || len(m.reqs) != 0 {
		t.Errorf("want the job handed back with nothing asked for: %+v, %d requests", st, len(m.reqs))
	}
}

// Found by replaying the supply of 2026-12-14: an outage is as long as it
// has been since the last delivery, not as long as the last few refusals
// span. Asking more often must not make it look shorter.
func TestAnOutageIsMeasuredFromItsFirstRefusalHoweverManyFollowed(t *testing.T) {
	t0 := time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC)
	f := Fleet{{Type: "fast", Count: 4}}
	tries := []Try{{At: t0.Add(-time.Hour), Fleet: f, Outcome: "delivered"}}
	// Refused every 2 minutes for 10 hours.
	for m := 0; m <= 600; m += 2 {
		tries = append(tries, Try{At: t0.Add(time.Duration(m) * time.Minute), Fleet: f, Outcome: "refused", Short: []string{"fast"}})
	}
	at := t0.Add(610 * time.Minute) // 10 minutes after the last
	if p := Supply(tries, "fast", at); p > 0.02 {
		t.Fatalf("ten minutes after ten hours of refusals the chance is %.3f", p)
	}
	// It comes back once. Ten minutes on it is asked for again by anyone
	// who needs no more than an even chance, and a type that came once after
	// many refusals is not left unasked for ever: with nothing new learned,
	// the chance rises.
	tries = append(tries, Try{At: at, Fleet: f, Outcome: "delivered"})
	p10, p60 := Supply(tries, "fast", at.Add(10*time.Minute)), Supply(tries, "fast", at.Add(time.Hour))
	if p10 < 0.5 || p10 > 0.8 || p60 <= p10-0.1 {
		t.Fatalf("after one delivery: %.3f ten minutes on, %.3f an hour on", p10, p60)
	}
}
