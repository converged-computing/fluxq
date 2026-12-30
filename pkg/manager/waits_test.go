package manager

import (
	"strings"
	"testing"
	"time"

	"github.com/converged-computing/fluxq/pkg/estimate"
	"github.com/converged-computing/fluxq/pkg/matcher"
)

func ip(n int) *int { return &n }

// The wait a job is ranked on, case by case: what the site said, what the
// control plane has seen, and what it is told to do when a site says nothing.
func TestTheWaitAJobIsRankedOn(t *testing.T) {
	said := func(est int, expected *int) matcher.Candidate {
		return matcher.Candidate{Feasible: true, FreeNow: true, FreeNodes: 8, EstWaitS: &est, ExpectedWaitS: expected}
	}
	silent := matcher.Candidate{Feasible: true, FreeNow: true, FreeNodes: 8}
	for _, tc := range []struct {
		name   string
		policy WaitPolicy
		cand   matcher.Candidate
		seen   Seen
		want   *int   // the wait ranked on; nil: none is known
		from   string // part of where it is said to come from
	}{
		{"a site's word stands when nothing is against it", WaitPolicy{}, said(600, nil), Seen{}, ip(600), "the site"},
		{"and its word corrected by its record, where there is one", WaitPolicy{}, said(600, ip(900)), Seen{Known: true, LearnedS: 60, SeenJobs: 5}, ip(900), "corrected"},
		{"a silent site nothing is known of has no wait to rank on", WaitPolicy{}, silent, Seen{}, nil, ""},
		{"a silent site is ranked on what was learned of it", WaitPolicy{}, silent, Seen{Known: true, LearnedS: 240, SeenJobs: 3}, ip(240), "3 jobs seen"},
		{"or learned of the others, if nothing started there", WaitPolicy{}, silent, Seen{Known: true, LearnedS: 240}, ip(240), "other sites"},
		{"with the time its broken promises cost added", WaitPolicy{}, silent, Seen{Known: true, LearnedS: 240, SeenJobs: 3, PenaltyS: 100}, ip(340), "learned"},
		{"none: a silent site has no wait, as it was before", WaitPolicy{Unknown: UnknownNone}, silent, Seen{Known: true, LearnedS: 240, SeenJobs: 3, OpenS: 500}, nil, ""},
		{"last: a silent site has the longest wait", WaitPolicy{Unknown: UnknownLast}, silent, Seen{Known: true, LearnedS: 240, SeenJobs: 3}, ip(longestWaitS), "last"},
		{"assume: a silent site has the wait given", WaitPolicy{Unknown: UnknownAssume, Assume: 10 * time.Minute}, silent, Seen{}, ip(600), "assumed"},
		{"learned first: the site's word is set aside", WaitPolicy{Source: WaitFromLearned}, said(600, nil), Seen{Known: true, LearnedS: 60, SeenJobs: 5}, ip(60), "learned"},
		{"learned first, nothing learned: the site's word is all there is", WaitPolicy{Source: WaitFromLearned}, said(600, nil), Seen{}, ip(600), "the site"},
		{"a job already there longer than anyone expects is the floor", WaitPolicy{}, said(0, nil), Seen{Out: 1, OutNodes: 1, OpenS: 1800}, ip(1800), "has waited this long"},
		{"for a silent site too, with nothing learned", WaitPolicy{}, silent, Seen{Out: 1, OutNodes: 1, OpenS: 1800}, ip(1800), "has waited this long"},
		{"jobs of ours ahead: our experience outweighs an estimate made before them", WaitPolicy{}, said(0, nil), Seen{Known: true, LearnedS: 400, SeenJobs: 6, Out: 5, OutNodes: 5}, ip(400), "more than the site says"},
		{"but not experience of other sites", WaitPolicy{}, said(0, nil), Seen{Known: true, LearnedS: 400, Out: 5, OutNodes: 5}, ip(0), "the site"},
	} {
		c := tc.cand
		tc.policy.apply(&c, tc.seen, 1, nil)
		switch {
		case tc.want == nil && c.ExpectedWaitS != nil:
			t.Errorf("%s: ranked on %d s (%s), and no wait is known", tc.name, *c.ExpectedWaitS, c.WaitFrom)
		case tc.want != nil && (c.ExpectedWaitS == nil || *c.ExpectedWaitS != *tc.want):
			t.Errorf("%s: ranked on %v (%s), want %d s", tc.name, c.ExpectedWaitS, c.WaitFrom, *tc.want)
		case !strings.Contains(c.WaitFrom, tc.from):
			t.Errorf("%s: said to come from %q, want %q in it", tc.name, c.WaitFrom, tc.from)
		}
		if tc.seen.Known && (c.LearnedWaitS == nil || *c.LearnedWaitS != tc.seen.LearnedS) {
			t.Errorf("%s: what was learned is shown whether or not it is used: %v", tc.name, c.LearnedWaitS)
		}
	}
}

// Jobs sent and not started take the nodes the site still counts as free.
func TestWhatIsOnItsWayCountsAgainstFreeNodes(t *testing.T) {
	c := matcher.Candidate{Feasible: true, FreeNow: true, FreeNodes: 4}
	WaitPolicy{}.apply(&c, Seen{Out: 3, OutNodes: 3}, 2, nil)
	if c.FreeNodes != 1 || c.FreeNow || c.Out != 3 {
		t.Errorf("4 free, 3 on their way, a job of 2: %+v", c)
	}
	c = matcher.Candidate{Feasible: true, FreeNow: true, FreeNodes: 4}
	WaitPolicy{}.apply(&c, Seen{Out: 1, OutNodes: 1}, 2, nil)
	if c.FreeNodes != 3 || !c.FreeNow {
		t.Errorf("4 free, 1 on its way, a job of 2: %+v", c)
	}
}

// Leaning towards the hopeful side moves a site little is known of a long
// way and a well known one hardly at all.
func TestExploringFavoursWhatIsLittleKnown(t *testing.T) {
	p := WaitPolicy{Explore: 1}
	known := matcher.Candidate{Feasible: true}
	p.apply(&known, Seen{Known: true, LearnedS: 600, Spread: 0.1, SeenJobs: 30}, 1, nil)
	unknown := matcher.Candidate{Feasible: true}
	p.apply(&unknown, Seen{Known: true, LearnedS: 600, Spread: 3}, 1, nil)
	if *known.ExpectedWaitS < 500 || *unknown.ExpectedWaitS > 60 {
		t.Errorf("both expected to wait 600 s: the well known ranked on %d, the unknown on %d", *known.ExpectedWaitS, *unknown.ExpectedWaitS)
	}
	if *unknown.LearnedWaitS != 600 {
		t.Errorf("what is shown as learned is the estimate itself, not the hopeful one: %d", *unknown.LearnedWaitS)
	}
}

func TestTheEstimatorsWaitIsWhatIsRankedOn(t *testing.T) {
	said := 200000
	est := &estimate.Estimate{WaitS: 40, Spread: 1, Parts: []estimate.Part{
		{Name: estimate.NameStated, WaitS: 200000, Weight: 0.01},
		{Name: estimate.NameStarts, WaitS: 30, Weight: 0.7},
		{Name: estimate.NameWaiting, WaitS: 90, Weight: 0.29},
	}}
	for source, want := range map[string]int{estimate.NameMixed: 40, estimate.NameStated: 200000, estimate.NameStarts: 30, estimate.NameWaiting: 90} {
		p, err := ParseWaits(source, "", 0)
		if err != nil {
			t.Fatal(err)
		}
		c := matcher.Candidate{Cluster: "dane", EstWaitS: &said}
		p.apply(&c, Seen{}, 4, est)
		if c.ExpectedWaitS == nil || *c.ExpectedWaitS != want || c.WaitFrom == "" {
			t.Fatalf("%s: ranked on %v (%q), want %d", source, c.ExpectedWaitS, c.WaitFrom, want)
		}
	}
	// With nothing from the estimator the site is not ranked on its own
	// word: that is what the estimator is for.
	p, _ := ParseWaits(estimate.NameMixed, "", 0)
	c := matcher.Candidate{Cluster: "dane", EstWaitS: &said}
	p.apply(&c, Seen{}, 4, nil)
	if c.ExpectedWaitS != nil {
		t.Fatalf("with no estimate the wait is %d", *c.ExpectedWaitS)
	}
	// Leaning to the hopeful side shortens an uncertain estimate.
	p, _ = ParseWaits(estimate.NameMixed, "", 1)
	c = matcher.Candidate{Cluster: "dane"}
	p.apply(&c, Seen{}, 4, est)
	if *c.ExpectedWaitS >= 40 {
		t.Fatalf("leant one deviation to the hopeful side: %d", *c.ExpectedWaitS)
	}
	if _, err := ParseWaits("guess", "", 0); err == nil {
		t.Fatal("a wait source that does not exist")
	}
}
