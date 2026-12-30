package estimate

import (
	"fmt"
	"sort"
	"testing"
	"time"
)

var t0 = time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)

func sec(s int) time.Time { return t0.Add(time.Duration(s) * time.Second) }

func intp(i int) *int { return &i }

// run sends n jobs to a site a minute apart, each starting after waited
// seconds (never, if waited < 0), with what the site said of each. What
// happens is given in the order it happens.
func run(e Estimator, site string, from, n, waited int, said *int) int {
	var obs []Obs
	at := from
	for i := 0; i < n; i++ {
		job := fmt.Sprintf("%s-%d-%d", site, from, i)
		obs = append(obs, Obs{At: sec(at), Kind: Sent, Site: site, Job: job, Attempt: 1, Nodes: 4, SaidS: said})
		if waited >= 0 {
			obs = append(obs, Obs{At: sec(at + waited), Kind: Started, Site: site, Job: job, Attempt: 1})
		}
		at += 60
	}
	sort.SliceStable(obs, func(i, j int) bool { return obs[i].At.Before(obs[j].At) })
	for _, o := range obs {
		e.Observe(o)
	}
	return at + max(waited, 0)
}

func TestKnowsNothingUntilToldSomething(t *testing.T) {
	e, _ := Named(NameMixed)
	if _, ok := e.Predict("dane", Ask{Nodes: 4}, t0); ok {
		t.Fatal("an estimate from nothing")
	}
	// What the site says is something, and all there is.
	got, ok := e.Predict("dane", Ask{Nodes: 4, SaidS: intp(600)}, t0)
	if !ok || got.WaitS != 600 {
		t.Fatalf("with only the site's word: %v %v", got, ok)
	}
}

func TestAWrongForecastLosesItsSayAfterOneStart(t *testing.T) {
	e, _ := Named(NameMixed)
	said := intp(58 * 3600)
	at := run(e, "dane", 0, 3, 30, said)
	got, _ := e.Predict("dane", Ask{Nodes: 4, SaidS: said}, sec(at))
	if got.WaitS > 120 {
		t.Fatalf("after three jobs that started in 30 s the estimate is %d s: %s", got.WaitS, got.From())
	}
}

func TestAnHonestForecastKeepsItsSay(t *testing.T) {
	e, _ := Named(NameMixed)
	// The site says what happens, and what happens changes: only its word
	// could have known.
	at := run(e, "honest", 0, 10, 300, intp(300))
	at = run(e, "honest", at+600, 1, 3000, intp(3000))
	got, _ := e.Predict("honest", Ask{Nodes: 4, SaidS: intp(3000)}, sec(at+3000))
	var stated float64
	for _, p := range got.Parts {
		if p.Name == NameStated {
			stated = p.Weight
		}
	}
	if stated < 0.5 {
		t.Fatalf("the honest forecast counts for %.2f: %s", stated, got.From())
	}
}

func TestAQueueThatStartsNothingIsLearnedFrom(t *testing.T) {
	e, _ := Named(NameMixed)
	run(e, "quick", 0, 5, 20, nil)
	// One job at a site that starts nothing; twenty minutes on, nothing
	// has started there and nothing has ended.
	e.Observe(Obs{At: sec(600), Kind: Sent, Site: "stuck", Job: "s1", Attempt: 1, Nodes: 4})
	early, _ := e.Predict("stuck", Ask{Nodes: 4}, sec(601))
	late, ok := e.Predict("stuck", Ask{Nodes: 4}, sec(600+1200))
	if !ok || late.WaitS < 600 {
		t.Fatalf("after a job has waited 20 minutes unstarted the estimate is %d s: %s", late.WaitS, late.From())
	}
	if early.WaitS >= late.WaitS {
		t.Fatalf("the estimate did not grow as the job waited: %d then %d", early.WaitS, late.WaitS)
	}
	// And it is remembered after the job is taken away.
	e.Observe(Obs{At: sec(600 + 1200), Kind: Gone, Site: "stuck", Job: "s1", Attempt: 1})
	after, _ := e.Predict("stuck", Ask{Nodes: 4}, sec(600+1260))
	if after.WaitS < 300 {
		t.Fatalf("with the job gone the site is taken to be quick again: %d s", after.WaitS)
	}
	quick, _ := e.Predict("quick", Ask{Nodes: 4}, sec(600+1260))
	if quick.WaitS > 120 {
		t.Fatalf("the quick site is taken to be slow: %d s", quick.WaitS)
	}
}

func TestANewSiteIsTakenToBeLikeTheOthers(t *testing.T) {
	e, _ := Named(NameMixed)
	at := run(e, "a", 0, 6, 100, nil)
	got, ok := e.Predict("new", Ask{Nodes: 4}, sec(at+100))
	if !ok || got.WaitS < 30 || got.WaitS > 300 {
		t.Fatalf("a site nothing is known of, beside one that takes 100 s: %v %v", got, ok)
	}
}

func TestReplayIsTheSameAsLive(t *testing.T) {
	var obs []Obs
	rec := recorder{}
	a, _ := Named(NameMixed)
	rec.to = a
	at := run(&rec, "dane", 0, 8, 30, intp(200000))
	at = run(&rec, "tuo", at, 3, -1, intp(100000))
	at = run(&rec, "aws", at, 6, 110, nil)
	obs = rec.obs
	b, _ := Named(NameMixed)
	Replay(b, obs, time.Time{})
	for _, site := range []string{"dane", "tuo", "aws", "corona"} {
		x, okx := a.Predict(site, Ask{Nodes: 2, SaidS: intp(500)}, sec(at+30))
		y, oky := b.Predict(site, Ask{Nodes: 2, SaidS: intp(500)}, sec(at+30))
		if okx != oky || x.WaitS != y.WaitS {
			t.Fatalf("%s: live %v %v, replayed %v %v", site, x, okx, y, oky)
		}
	}
	// Moved in time, a history is as fresh as it was when it ended.
	c, _ := Named(NameMixed)
	last := obs[0].At
	for _, o := range obs {
		if o.At.After(last) {
			last = o.At
		}
	}
	later := last.Add(9 * time.Hour)
	Replay(c, obs, later)
	x, _ := a.Predict("aws", Ask{Nodes: 4}, last.Add(30*time.Second))
	z, _ := c.Predict("aws", Ask{Nodes: 4}, later.Add(30*time.Second))
	if x.WaitS != z.WaitS {
		t.Fatalf("moved nine hours on: %d then, %d now", x.WaitS, z.WaitS)
	}
}

type recorder struct {
	to  Estimator
	obs []Obs
}

func (r *recorder) Name() string { return r.to.Name() }
func (r *recorder) Reset()       { r.to.Reset(); r.obs = nil }
func (r *recorder) Observe(o Obs) {
	r.obs = append(r.obs, o)
	r.to.Observe(o)
}
func (r *recorder) Predict(site string, a Ask, now time.Time) (Estimate, bool) {
	return r.to.Predict(site, a, now)
}

func TestOneExpertAlone(t *testing.T) {
	for _, name := range []string{NameStated, NameStarts, NameWaiting} {
		e, err := Named(name)
		if err != nil {
			t.Fatal(err)
		}
		at := run(e, "a", 0, 4, 50, intp(77))
		got, ok := e.Predict("a", Ask{Nodes: 4, SaidS: intp(77)}, sec(at))
		if !ok || len(got.Parts) != 1 || got.Parts[0].Name != name {
			t.Fatalf("%s alone: %v %v", name, got, ok)
		}
	}
	if _, err := Named("guess"); err == nil {
		t.Fatal("an estimator that does not exist")
	}
}
