package hold

import (
	"context"
	"net"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/converged-computing/fluxq/pkg/hold/holdv1"
)

var t0 = time.Date(2026, 12, 16, 9, 0, 0, 0, time.UTC)

// held is a one-hour job submitted i seconds after t0. bid < 0 means none.
func held(job, user string, i int, nodes int32, bid float64) *holdv1.Held {
	h := &holdv1.Held{Job: job, User: user, Nodes: nodes, ExpectedRunS: 3600,
		Submitted: timestamppb.New(t0.Add(time.Duration(i) * time.Second))}
	if bid >= 0 {
		h.Terms = &holdv1.Terms{Limits: map[string]float64{Price: bid}}
	}
	return h
}

// offers has every job offered every site: site -> {free nodes, price of a node-hour}.
func offers(jobs []*holdv1.Held, sites map[string][2]float64) []*holdv1.Offer {
	var out []*holdv1.Offer
	for _, h := range jobs {
		for s, v := range sites {
			out = append(out, &holdv1.Offer{Job: h.Job, Site: s, FreeNow: v[0] > 0, FreeNodes: int32(v[0]),
				Metrics: map[string]float64{Price: v[1] * float64(h.Nodes)}})
		}
	}
	return out
}

func decide(t *testing.T, h Hold, req *holdv1.DecideRequest) (map[string]*holdv1.Release, map[string]string) {
	t.Helper()
	resp, err := h.Decide(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	rel, kept := map[string]*holdv1.Release{}, map[string]string{}
	for _, r := range resp.Releases {
		rel[r.Job] = r
	}
	for _, k := range resp.Kept {
		kept[k.Job] = k.Reason
	}
	if len(rel)+len(kept) != len(req.Held) {
		t.Fatalf("%d released and %d kept of %d held", len(rel), len(kept), len(req.Held))
	}
	return rel, kept
}

func TestBidsRoomForAllIsThePostedPrice(t *testing.T) {
	jobs := []*holdv1.Held{held("a", "u", 0, 2, 10), held("b", "u", 1, 2, 3)}
	rel, _ := decide(t, Bids{}, &holdv1.DecideRequest{Held: jobs, Offers: offers(jobs, map[string][2]float64{"s": {4, 1}})})
	for _, j := range []string{"a", "b"} {
		if r := rel[j]; r == nil || r.Charge != 2 || len(r.ContestedWith) != 0 || r.Sites[0] != "s" {
			t.Fatalf("%s: %v", j, r)
		}
	}
}

func TestBidsTheHigherBidsTakeTheRoomAndPayTheHighestLosingBid(t *testing.T) {
	// Room for two of three. The loser bid 6 for two node-hours.
	jobs := []*holdv1.Held{held("low", "u", 0, 2, 6), held("high", "u", 1, 2, 10), held("mid", "u", 2, 2, 8)}
	rel, kept := decide(t, Bids{}, &holdv1.DecideRequest{Held: jobs, Offers: offers(jobs, map[string][2]float64{"s": {4, 1}})})
	if !strings.Contains(kept["low"], "outbid") {
		t.Fatalf("low: %q", kept["low"])
	}
	for _, j := range []string{"high", "mid"} {
		r := rel[j]
		if r == nil || r.Charge != 6 || len(r.ContestedWith) != 2 {
			t.Fatalf("%s: %v", j, r)
		}
	}
}

func TestBidsASmallerJobThatFitsPaysThePostedPrice(t *testing.T) {
	// Three nodes. a takes two, b (two) is outbid, c (one) fits in what b could not use.
	jobs := []*holdv1.Held{held("a", "u", 0, 2, 10), held("b", "u", 1, 2, 8), held("c", "u", 2, 1, 1)}
	rel, kept := decide(t, Bids{}, &holdv1.DecideRequest{Held: jobs, Offers: offers(jobs, map[string][2]float64{"s": {3, 1}})})
	if rel["a"].Charge != 8 || rel["c"].Charge != 1 || len(rel["c"].ContestedWith) != 0 || kept["b"] == "" {
		t.Fatalf("a %v c %v b %q", rel["a"], rel["c"], kept["b"])
	}
}

func TestBidsWhatAJobCannotAffordAndAnAllowance(t *testing.T) {
	jobs := []*holdv1.Held{held("poor", "u", 0, 2, 1), held("capped", "v", 1, 2, 10), held("next", "w", 2, 2, 7),
		held("second", "v", 3, 1, 10), held("nowhere", "u", 4, 1, 10)}
	off := offers(jobs[:4], map[string][2]float64{"s": {3, 1}})
	rel, kept := decide(t, Bids{}, &holdv1.DecideRequest{Held: jobs, Offers: off,
		Accounts: []*holdv1.Account{{User: "v", Remaining: 5}}})
	if !strings.Contains(kept["poor"], "below every price") || !strings.Contains(kept["nowhere"], "no site") {
		t.Fatalf("%v", kept)
	}
	// second (v, one node, 10 a node-hour) ranks first and holds v's 5; capped
	// then has nothing left; next takes two nodes at the posted price.
	if rel["second"] == nil || rel["second"].Charge != 1 || !strings.Contains(kept["capped"], "left") || rel["next"].Charge != 2 {
		t.Fatalf("second %v capped %q next %v", rel["second"], kept["capped"], rel["next"])
	}
}

func TestBidsACheaperSiteFirstAndNoBidLast(t *testing.T) {
	jobs := []*holdv1.Held{held("none", "u", 0, 2, -1), held("b", "u", 1, 2, 9), held("a", "u", 2, 2, 10)}
	rel, kept := decide(t, Bids{}, &holdv1.DecideRequest{Held: jobs,
		Offers: offers(jobs, map[string][2]float64{"cheap": {2, 1}, "dear": {2, 3}})})
	if rel["a"].Sites[0] != "cheap" || rel["b"].Sites[0] != "dear" || rel["b"].Charge != 6 {
		t.Fatalf("a %v b %v", rel["a"], rel["b"])
	}
	if !strings.Contains(kept["none"], "outbid") || rel["a"].Charge != 2 {
		t.Fatalf("none %q a %v", kept["none"], rel["a"])
	}
}

func TestOrderedReleasesEverything(t *testing.T) {
	jobs := []*holdv1.Held{held("a", "", 0, 1, -1), held("b", "", 1, 1, -1)}
	for _, h := range []Hold{FCFS(), Backfill()} {
		resp, _ := h.Decide(context.Background(), &holdv1.DecideRequest{Held: jobs})
		if len(resp.Releases) != 2 || resp.Releases[0].Job != "a" || resp.InOrder != (h.Name() == "fcfs") || h.NeedsOffers() {
			t.Fatalf("%s: %v", h.Name(), resp)
		}
	}
}

// A hold is named, as `fluxq serve --hold` and `fluxq rule set --hold` name
// it. By size, the jobs go fewest or most nodes first, and two of a size in
// the order they came; nothing is held back.
func TestHoldsByNameAndBySize(t *testing.T) {
	jobs := []*holdv1.Held{{Job: "four"}, {Job: "one"}, {Job: "two"}, {Job: "one-later"}}
	for i, n := range []int32{4, 1, 2, 1} {
		jobs[i].Nodes = n
	}
	for name, want := range map[string]string{
		"backfill": "four one two one-later",
		"fcfs":     "four one two one-later",
		"smallest": "one one-later two four",
		"largest":  "four two one one-later",
	} {
		h, err := Named(name)
		if err != nil || h.Name() != name {
			t.Fatalf("%s: %v, %v", name, h, err)
		}
		resp, _ := h.Decide(context.Background(), &holdv1.DecideRequest{Held: jobs})
		var got []string
		for _, r := range resp.Releases {
			got = append(got, r.Job)
		}
		if strings.Join(got, " ") != want {
			t.Errorf("%s lets go %v, want %s", name, got, want)
		}
	}
	if jobs[0].Job != "four" {
		t.Errorf("the request is not reordered: %v", jobs)
	}
	for _, bad := range []string{"", "lottery", "grpc:"} {
		if _, err := Named(bad); err == nil {
			t.Errorf("%q is not a hold", bad)
		}
	}
}

func TestAllowances(t *testing.T) {
	a := NewAllowances(map[string]float64{"u": 10})
	if err := a.Charge("u", "j1", 6); err != nil {
		t.Fatal(err)
	}
	if err := a.Charge("u", "j2", 6); err == nil {
		t.Fatal("charged past the allowance")
	}
	if err := a.Charge("u", "j1", 9); err != nil { // replaces the 6
		t.Fatal(err)
	}
	if left, _ := a.Remaining("u"); left != 1 || a.Charged("j1") != 9 {
		t.Fatalf("left %v charged %v", left, a.Charged("j1"))
	}
	a.Refund("j1")
	a.Refund("j1")
	if left, _ := a.Remaining("u"); left != 10 {
		t.Fatalf("left %v after the refund", left)
	}
	if err := a.Charge("nobody", "j3", 1e9); err != nil {
		t.Fatal("a user with no allowance is not limited: ", err)
	}
	if _, known := a.Remaining("nobody"); known {
		t.Fatal("a user with no allowance has none")
	}
}

func TestAHoldServedOverGRPCGivesTheSameAnswer(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := Serve(lis, Bids{})
	defer srv.Stop()
	remote, err := Dial(lis.Addr().String(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer remote.Close()
	jobs := []*holdv1.Held{held("low", "u", 0, 2, 6), held("high", "u", 1, 2, 10), held("mid", "u", 2, 2, 8)}
	req := &holdv1.DecideRequest{Now: timestamppb.New(t0), Held: jobs, Offers: offers(jobs, map[string][2]float64{"s": {4, 1}})}
	want, _ := Bids{}.Decide(context.Background(), req)
	got, err := remote.Decide(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	if !proto.Equal(want, got) || len(got.Releases) != 2 {
		t.Fatalf("local %v\nremote %v", want, got)
	}
}

// One job, two sites with room: which it takes is the user's own weighing of
// price against waiting, and a limit on waiting rules a site out.
func TestBidsAUserWeighsPriceAgainstWaiting(t *testing.T) {
	site := func(name string, price, wait float64) *holdv1.Offer {
		return &holdv1.Offer{Job: "j", Site: name, Owned: true, FreeNow: true, FreeNodes: 4, Metrics: map[string]float64{Price: price, WaitS: wait}}
	}
	off := []*holdv1.Offer{site("cheap-slow", 2, 3600), site("dear-fast", 10, 0)}
	for _, c := range []struct {
		terms *holdv1.Terms
		want  string
	}{
		{nil, "cheap-slow"}, // nothing said: the price alone
		{&holdv1.Terms{Weights: map[string]float64{Price: 1}}, "cheap-slow"},
		{&holdv1.Terms{Weights: map[string]float64{WaitS: 1}}, "dear-fast"},
		{&holdv1.Terms{Weights: map[string]float64{Price: 1, WaitS: 0.001}}, "cheap-slow"}, // an hour is worth 3.6
		{&holdv1.Terms{Weights: map[string]float64{Price: 1, WaitS: 0.01}}, "dear-fast"},   // an hour is worth 36
		{&holdv1.Terms{Limits: map[string]float64{WaitS: 600}}, "dear-fast"},
		{&holdv1.Terms{Weights: map[string]float64{WaitS: 1}, Limits: map[string]float64{Price: 5}}, "cheap-slow"},
	} {
		h := held("j", "u", 0, 2, -1)
		h.Terms = c.terms
		rel, kept := decide(t, Bids{}, &holdv1.DecideRequest{Held: []*holdv1.Held{h}, Offers: off})
		if rel["j"] == nil || rel["j"].Sites[0] != c.want {
			t.Fatalf("%v: %v %v, want %s", c.terms, rel["j"], kept, c.want)
		}
	}
	h := held("j", "u", 0, 2, -1)
	h.Terms = &holdv1.Terms{Limits: map[string]float64{WaitS: 600, Price: 5}}
	if _, kept := decide(t, Bids{}, &holdv1.DecideRequest{Held: []*holdv1.Held{h}, Offers: off}); !strings.Contains(kept["j"], "within its limits") {
		t.Fatalf("%v", kept)
	}
}

// Each of the three parts can be replaced on its own.
func TestBidsPartsCanBeReplaced(t *testing.T) {
	jobs := []*holdv1.Held{held("low", "u", 0, 2, 6), held("high", "u", 1, 2, 10), held("mid", "u", 2, 2, 8)}
	req := &holdv1.DecideRequest{Held: jobs, Offers: offers(jobs, map[string][2]float64{"s": {4, 1}})}

	rel, _ := decide(t, Bids{Charge: PostedPrice}, req)
	if rel["high"].Charge != 2 || len(rel["high"].ContestedWith) != 2 {
		t.Fatalf("posted price: %v", rel["high"])
	}
	// As they came, whatever was bid: low and high go, mid is outbid.
	rel, kept := decide(t, Bids{Rank: func(a, b *Bidder) bool { return false }}, req)
	if rel["low"] == nil || rel["high"] == nil || kept["mid"] == "" {
		t.Fatalf("first come: %v %v", rel, kept)
	}
	// The dearest site with room.
	two := &holdv1.DecideRequest{Held: jobs[:1], Offers: offers(jobs[:1], map[string][2]float64{"a": {4, 1}, "b": {4, 2}})}
	rel, _ = decide(t, Bids{Choose: func(_ *Bidder, open []*holdv1.Offer) *holdv1.Offer {
		best := open[0]
		for _, o := range open {
			if o.Metrics[Price] > best.Metrics[Price] {
				best = o
			}
		}
		return best
	}}, two)
	if rel["low"].Sites[0] != "b" {
		t.Fatalf("dearest: %v", rel["low"])
	}
}

// A site that runs its own queue says how long a job would wait, not what it
// has free: it has room while that is short, and takes one job a pass.
func TestBidsASiteWithItsOwnQueueTakesOneJobAPassWhileItsWaitIsShort(t *testing.T) {
	jobs := []*holdv1.Held{held("low", "u", 0, 2, 6), held("high", "u", 1, 2, 10)}
	at := func(wait float64) []*holdv1.Offer {
		var out []*holdv1.Offer
		for _, h := range jobs {
			out = append(out, &holdv1.Offer{Job: h.Job, Site: "hpc", Metrics: map[string]float64{Price: 2, WaitS: wait}})
		}
		return out
	}
	rel, kept := decide(t, Bids{}, &holdv1.DecideRequest{Held: jobs, Offers: at(30)})
	if rel["high"] == nil || rel["high"].Charge != 6 || !strings.Contains(kept["low"], "outbid") {
		t.Fatalf("%v %v", rel, kept)
	}
	rel, kept = decide(t, Bids{}, &holdv1.DecideRequest{Held: jobs, Offers: at(3600)})
	if len(rel) != 0 || !strings.Contains(kept["high"], "has room now") {
		t.Fatalf("%v %v", rel, kept)
	}
	if rel, _ = decide(t, Bids{StartWithin: 2 * time.Hour}, &holdv1.DecideRequest{Held: jobs, Offers: at(3600)}); rel["high"] == nil {
		t.Fatal("an hour's wait is within two")
	}
	// The user's own limit on waiting says what soon enough is.
	jobs[1].Terms.Limits[WaitS] = 7200
	if rel, kept = decide(t, Bids{}, &holdv1.DecideRequest{Held: jobs, Offers: at(3600)}); rel["high"] == nil || rel["low"] != nil {
		t.Fatalf("%v %v", rel, kept)
	}
}
