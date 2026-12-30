package score_test

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/converged-computing/fluxq/pkg/jobspec"
	"github.com/converged-computing/fluxq/pkg/matcher"
	"github.com/converged-computing/fluxq/pkg/score"
)

func cands() []matcher.Candidate {
	return []matcher.Candidate{
		{Cluster: "gke-small", Feasible: true, Matched: []string{"architecture"},
			FreeNow: true, FreeNodes: 3},
		{Cluster: "gke-arm", Feasible: false, Missing: []string{"architecture"},
			FreeNodes: 3},
		{Cluster: "gke-big", Feasible: true, Matched: []string{"architecture"},
			FreeNow: true, FreeNodes: 3},
		{Cluster: "eks-full", Feasible: false, Missing: []string{"containment"},
			Matched: []string{"architecture"}, FreeNodes: 0},
	}
}

func job() jobspec.Jobspec {
	return jobspec.New("app", "img", []string{"run"}, 2, 0, time.Hour, nil)
}

func TestTraceKeepsTheClustersThatLost(t *testing.T) {
	// Ranked candidates say where a job went. Answering WHY needs the clusters
	// that were rejected and what each was missing, which Rank discards: a
	// placement that differs between two arms is only evidence if the
	// alternatives can be named.
	ranked, tr := score.RankWithTrace(score.Default{}, job(), cands())

	if len(ranked) != 2 {
		t.Fatalf("two feasible clusters, got %d", len(ranked))
	}
	if tr.Considered != 4 || tr.Feasible != 2 {
		t.Errorf("considered=%d feasible=%d, want 4 and 2", tr.Considered, tr.Feasible)
	}
	if len(tr.Rejected) != 2 {
		t.Fatalf("two rejections expected, got %d", len(tr.Rejected))
	}
	// and the reason has to survive, not just the fact
	byCluster := map[string]score.Rejection{}
	for _, r := range tr.Rejected {
		byCluster[r.Cluster] = r
	}
	if got := byCluster["gke-arm"].Missing; len(got) != 1 || got[0] != "architecture" {
		t.Errorf("gke-arm should be missing architecture, got %v", got)
	}
	if got := byCluster["eks-full"].Missing; len(got) != 1 || got[0] != "containment" {
		t.Errorf("eks-full should be missing containment, got %v", got)
	}
	// a cluster can match a subsystem and still lose on containment
	if len(byCluster["eks-full"].Matched) != 1 {
		t.Errorf("eks-full matched architecture and should still say so: %+v",
			byCluster["eks-full"])
	}
}

func TestTraceNamesTiesRatherThanHidingThem(t *testing.T) {
	// Two clusters scoring the same are ordered by a shuffle. Reporting only the
	// winner makes an arbitrary choice look like a decision, which is how a fleet
	// with equal candidates produces a lopsided placement count that nobody can
	// account for.
	_, tr := score.RankWithTrace(score.Default{}, job(), cands())

	if len(tr.TiedAtTop) != 2 {
		t.Fatalf("gke-small and gke-big score the same; want both named, got %v",
			tr.TiedAtTop)
	}
	if tr.TiedAtTop[0] != tr.Selected {
		t.Errorf("the selected cluster should lead the tie list: %v vs %q",
			tr.TiedAtTop, tr.Selected)
	}
	if tr.ShuffleSeed == 0 {
		t.Error("the seed must be recorded, or the tie-break cannot be replayed")
	}

	// with distinct scores there is no tie to report
	c := cands()
	c[2].FreeNodes = 40 // a much worse fit
	_, tr2 := score.RankWithTrace(score.Default{}, job(), c)
	if len(tr2.TiedAtTop) != 0 {
		t.Errorf("scores differ, so nothing is tied: %v", tr2.TiedAtTop)
	}
	if tr2.Selected != "gke-small" {
		t.Errorf("best fit should win outright, got %q", tr2.Selected)
	}
}

func TestTraceBreaksTheScoreIntoTerms(t *testing.T) {
	// One float cannot be argued with. The terms say whether a cluster won on
	// subsystem matches, on fit, or on happening to be free.
	_, tr := score.RankWithTrace(score.Default{}, job(), cands())
	top := tr.Ranked[0]
	for _, want := range []string{"matched", "fit", "free_now", "surplus"} {
		if _, ok := top.Terms[want]; !ok {
			t.Errorf("missing term %q in %v", want, top.Terms)
		}
	}
	if top.Terms["matched"] != 10 {
		t.Errorf("one matched subsystem is worth 10, got %v", top.Terms["matched"])
	}
	sum := top.Terms["matched"] + top.Terms["fit"] + top.Terms["free_now"]
	if sum != top.Score {
		t.Errorf("terms should add to the score: %v vs %v", sum, top.Score)
	}
}

func TestTraceRoundTripsAsJSON(t *testing.T) {
	// The receipt is consumed by the experiment harness, so it has to survive
	// serialisation with its field names intact.
	_, tr := score.RankWithTrace(score.Default{}, job(), cands())
	b, err := json.Marshal(tr)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{`"considered"`, `"feasible"`, `"selected"`,
		`"ranked"`, `"rejected"`, `"missing"`, `"terms"`, `"shuffle_seed"`,
		`"tied_at_top"`} {
		if !strings.Contains(string(b), want) {
			t.Errorf("missing %s in %s", want, b)
		}
	}
	var back score.Trace
	if err := json.Unmarshal(b, &back); err != nil {
		t.Fatal(err)
	}
	if back.Selected != tr.Selected || len(back.Rejected) != len(tr.Rejected) {
		t.Errorf("round trip lost something: %+v", back)
	}
}

func TestRankStillBehavesTheSame(t *testing.T) {
	// The old entry point must keep returning only the feasible clusters, ranked.
	got := score.Rank(score.Default{}, job(), cands())
	if len(got) != 2 {
		t.Fatalf("Rank should return the two feasible clusters, got %d", len(got))
	}
	for _, c := range got {
		if !c.Feasible {
			t.Errorf("Rank returned an infeasible cluster: %+v", c)
		}
	}
}

func waiting(s int) *int { return &s }

// Between sites that are otherwise equal the job goes where it starts sooner,
// every time, and the trace says that is why.
func TestTheShorterWaitWins(t *testing.T) {
	for i := 0; i < 50; i++ {
		ranked, tr := score.RankWithTrace(score.Default{}, job(), []matcher.Candidate{
			{Cluster: "deep", Feasible: true, FreeNow: true, FreeNodes: 4, EstWaitS: waiting(1200)},
			{Cluster: "idle", Feasible: true, FreeNow: true, FreeNodes: 4, EstWaitS: waiting(0)},
			{Cluster: "short", Feasible: true, FreeNow: true, FreeNodes: 4, EstWaitS: waiting(30)},
		})
		if got := ranked[0].Cluster + " " + ranked[1].Cluster + " " + ranked[2].Cluster; got != "idle short deep" {
			t.Fatalf("ranked %q, want the shortest wait first", got)
		}
		if len(tr.TiedAtTop) != 0 {
			t.Fatalf("a difference in wait is a decision, not a tie: %v", tr.TiedAtTop)
		}
		if w := tr.Ranked[2].Terms["wait"]; w >= 0 || tr.Ranked[2].EstWaitS == nil {
			t.Fatalf("the trace must show what the wait cost: %+v", tr.Ranked[2])
		}
	}
}

// What a wait may and may not outweigh.
func TestWhatAWaitIsWorth(t *testing.T) {
	first := func(cands ...matcher.Candidate) string {
		return score.Rank(score.Default{}, job(), cands)[0].Cluster
	}
	// A site that has said nothing about its queue is not marked down for it.
	silent := matcher.Candidate{Cluster: "silent", Feasible: true, FreeNow: true, FreeNodes: 4}
	if s, z := (score.Default{}).Score(job(), silent), (score.Default{}).Score(job(),
		matcher.Candidate{Cluster: "idle", Feasible: true, FreeNow: true, FreeNodes: 4, EstWaitS: waiting(0)}); s != z {
		t.Errorf("no estimate scored %v and no wait scored %v; they should be the same", s, z)
	}
	// A long wait outweighs the best possible fit ...
	if got := first(
		matcher.Candidate{Cluster: "snug-but-deep", Feasible: true, FreeNow: true, FreeNodes: 2, EstWaitS: waiting(3600)},
		matcher.Candidate{Cluster: "roomy-and-idle", Feasible: true, FreeNow: true, FreeNodes: 64, EstWaitS: waiting(0)},
	); got != "roomy-and-idle" {
		t.Errorf("an hour's wait should outweigh a better fit; chose %s", got)
	}
	// ... a few seconds does not ...
	if got := first(
		matcher.Candidate{Cluster: "snug", Feasible: true, FreeNow: true, FreeNodes: 2, EstWaitS: waiting(5)},
		matcher.Candidate{Cluster: "roomy", Feasible: true, FreeNow: true, FreeNodes: 64, EstWaitS: waiting(0)},
	); got != "snug" {
		t.Errorf("five seconds should not outweigh a better fit; chose %s", got)
	}
	// ... and no wait is worth giving up something the job asked for.
	if got := first(
		matcher.Candidate{Cluster: "has-it", Feasible: true, FreeNow: true, FreeNodes: 4, Matched: []string{"software"}, EstWaitS: waiting(30 * 24 * 3600)},
		matcher.Candidate{Cluster: "idle", Feasible: true, FreeNow: true, FreeNodes: 4, EstWaitS: waiting(0)},
	); got != "has-it" {
		t.Errorf("a matched subsystem must outweigh any wait; chose %s", got)
	}
	// Resources we hold and can start on now still come before a shared
	// site, even an idle one.
	if got := first(
		matcher.Candidate{Cluster: "ours", Feasible: true, FreeNow: true, Owned: true, FreeNodes: 4},
		matcher.Candidate{Cluster: "idle", Feasible: true, FreeNow: true, FreeNodes: 4, EstWaitS: waiting(0)},
	); got != "ours" {
		t.Errorf("an allocation we hold should come first; chose %s", got)
	}
}

// Cost sends a job where price plus the cost of waiting is least, and the
// one knob moves the choice from the cheapest site to the soonest.
func TestCostWeighsPriceAgainstWaiting(t *testing.T) {
	// 4 nodes for 2 hours.
	js := jobspec.New("j", "", []string{"x"}, 4, 1, 2*time.Hour, nil)
	hour, none := 3600, 0
	dear, free := 1.5, 0.0
	cluster := matcher.Candidate{Cluster: "cluster", Feasible: true, EstWaitS: &hour, PricePerNodeHour: &free}
	cloud := matcher.Candidate{Cluster: "cloud", Feasible: true, EstWaitS: &none, PricePerNodeHour: &dear}
	silent := matcher.Candidate{Cluster: "silent", Feasible: true} // says neither

	// The cloud costs 1.5 x 4 x 2 = 12; an hour in the cluster's queue costs
	// whatever an hour is worth. They are level at 12.
	for value, want := range map[float64]string{0: "cluster", 5: "cluster", 11.9: "cluster", 12.1: "cloud", 100: "cloud"} {
		s := score.Cost{WaitValuePerHour: value}
		ranked, tr := score.RankWithTrace(s, js, []matcher.Candidate{cluster, cloud})
		if ranked[0].Cluster != want {
			t.Errorf("an hour worth %v: chose %s, want %s (%+v)", value, ranked[0].Cluster, want, tr.Ranked)
		}
	}
	s := score.Cost{WaitValuePerHour: 20}
	if got := s.Score(js, cloud); got != -12 {
		t.Errorf("cloud scores %v, want -12", got)
	}
	if got := s.Score(js, cluster); got != -20 {
		t.Errorf("cluster scores %v, want -20", got)
	}
	// Saying nothing is taken as no price and no wait.
	if got := s.Score(js, silent); got != 0 {
		t.Errorf("a site that says nothing scores %v, want 0", got)
	}
	if terms := s.Explain(js, cloud); terms["price"] != -12 || terms["waiting"] != 0 {
		t.Errorf("explained: %v", terms)
	}
	// The price reaches the decision record, which is JSON.
	_, tr := score.RankWithTrace(s, js, []matcher.Candidate{cluster, cloud, {Cluster: "small"}})
	if tr.Ranked[0].PricePerNodeHour == nil || *tr.Ranked[0].PricePerNodeHour != 1.5 {
		t.Errorf("the record of the choice: %+v", tr.Ranked[0])
	}
	if _, err := json.Marshal(tr); err != nil {
		t.Errorf("the record does not encode: %v", err)
	}
	// A job that sets no duration is costed as an hour.
	open := jobspec.New("j", "", []string{"x"}, 2, 1, 0, nil)
	if got := s.Score(open, cloud); got != -3 {
		t.Errorf("no duration: %v, want -3", got)
	}
}

// Where the control plane has its own expectation of a site's wait, both
// scorers go by that and not by what the site said.
func TestScorersGoByTheExpectedWaitOverTheSaidOne(t *testing.T) {
	js := jobspec.New("j", "", []string{"x"}, 1, 1, time.Hour, nil)
	none, tenMin, hour := 0, 600, 3600
	trust := 0.2
	// "quick" says it has no wait, and has been handing work back: the
	// control plane expects an hour. "steady" says ten minutes and is taken
	// at its word.
	quick := matcher.Candidate{Cluster: "quick", Feasible: true, EstWaitS: &none, ExpectedWaitS: &hour, Trust: &trust}
	steady := matcher.Candidate{Cluster: "steady", Feasible: true, EstWaitS: &tenMin}
	for _, s := range []score.Scorer{score.Default{}, score.Cost{WaitValuePerHour: 10}} {
		ranked, tr := score.RankWithTrace(s, js, []matcher.Candidate{quick, steady})
		if ranked[0].Cluster != "steady" {
			t.Errorf("%s: chose %s on what it said, over its record", s.Name(), ranked[0].Cluster)
		}
		for _, r := range tr.Ranked {
			if r.Cluster == "quick" && (r.Trust == nil || *r.Trust != 0.2 || r.ExpectedWaitS == nil || *r.ExpectedWaitS != 3600 || *r.EstWaitS != 0) {
				t.Errorf("%s: the trace does not show what was said beside what was expected: %+v", s.Name(), r)
			}
		}
	}
	if w, known := quick.WaitS(); !known || w != 3600 {
		t.Errorf("WaitS: %d %v", w, known)
	}
	if w, known := steady.WaitS(); !known || w != 600 {
		t.Errorf("WaitS: %d %v", w, known)
	}
	if _, known := (matcher.Candidate{}).WaitS(); known {
		t.Error("WaitS: known for a site that said nothing and has no record")
	}
}
