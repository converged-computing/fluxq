package provisioner

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/converged-computing/fluxq/pkg/protocol"
)

var t0 = time.Date(2026, 12, 15, 0, 0, 0, 0, time.UTC)

func fleetOf(typ string, n int) Fleet { return Fleet{{typ, n}} }

// came and short are requests on record: a fleet that ran, with its times,
// and one that did not come.
func came(at time.Time, f Fleet, ready, run, billed float64) Try {
	return Try{At: at, Fleet: f, Asked: f.Instances(), Supplied: f.Instances(), Outcome: "delivered", ReadyS: ready, RunS: run, Seconds: billed}
}

func short(at time.Time, f Fleet) Try {
	return Try{At: at, Fleet: f, Asked: f.Instances(), Outcome: "refused", Short: []string{f[0].Type}, Seconds: 20}
}

func one(t *testing.T, e Estimator, cands []Candidate, tries []Try, at time.Time) []Estimate {
	t.Helper()
	rows, err := e.Estimate(Query{At: []time.Time{at}, Fleets: cands, Tries: tries})
	if err != nil {
		t.Fatal(err)
	}
	if err := checked(Query{At: []time.Time{at}, Fleets: cands}, rows); err != nil {
		t.Fatal(err)
	}
	return rows[0]
}

var twoFleets = []Candidate{
	{Fleet: fleetOf("fast", 4), PricePerHour: 4, Seconds: 60},
	{Fleet: fleetOf("slow", 4), PricePerHour: 8, Seconds: 120},
}

func TestStatedReadsNothingFromTheRecord(t *testing.T) {
	tries := []Try{short(t0, fleetOf("fast", 4)), short(t0.Add(time.Minute), fleetOf("fast", 4))}
	got := one(t, Stated{}, twoFleets, tries, t0.Add(2*time.Minute))
	if got[0].Chance != 1 || got[0].Seconds != 160 || got[0].BilledS != 160 || !got[0].Known {
		t.Errorf("fast: %+v", got[0])
	}
	// A fleet whose time the offers do not give is as slow as the slowest.
	got = one(t, Stated{}, []Candidate{twoFleets[1], {Fleet: fleetOf("new", 4), PricePerHour: 1}}, nil, t0)
	if got[1].Seconds != 220 || got[1].Known {
		t.Errorf("a time not known: %+v", got[1])
	}
}

func TestOutageIsWhatAProvisionerDidBefore(t *testing.T) {
	tries := []Try{short(t0, fleetOf("fast", 4))}
	at := t0.Add(5 * time.Minute)
	got := one(t, Outage{}, twoFleets, tries, at)
	if !near(got[0].Chance, Supply(tries, "fast", at)) || got[1].Chance != 1 || got[0].Seconds != 160 {
		t.Errorf("%+v", got)
	}
	// And it is what is used when none is named.
	rows, by, note := estimate(nil, Query{At: []time.Time{at}, Fleets: twoFleets, Tries: tries})
	if by != "outage" || note != "" || rows[0][0] != got[0] {
		t.Errorf("by %q, %q: %+v", by, note, rows)
	}
}

func TestMedianIsTheLastRequestsByCountWhateverTheirAge(t *testing.T) {
	var tries []Try
	for i := 0; i < 3; i++ {
		tries = append(tries, short(t0.Add(time.Duration(i)*time.Minute), fleetOf("fast", 4)))
	}
	tries = append(tries,
		came(t0.Add(10*time.Minute), fleetOf("slow", 4), 50, 100, 200),
		came(t0.Add(20*time.Minute), fleetOf("slow", 4), 70, 110, 240),
		came(t0.Add(30*time.Minute), fleetOf("slow", 4), 60, 130, 220))
	for _, at := range []time.Time{t0.Add(31 * time.Minute), t0.Add(48 * time.Hour)} {
		got := one(t, Median{}, twoFleets, tries, at)
		// Three refusals and the one taken to have come: 1 in 4. It has
		// not run: its time is the run the offers state (60 s) less the
		// 10 s by which the fleet that ran was quicker than stated, with
		// what that fleet took to be ready (60 s) and was billed after
		// (50 s), not the allowance for what is not known.
		if !near(got[0].Chance, 0.25) || got[0].Seconds != 110 || got[0].BilledS != 160 {
			t.Errorf("fast at %s: %+v", at, got[0])
		}
		// The medians of what ran, in place of what the offers state.
		if got[1].Chance != 1 || got[1].Seconds != 180 || got[1].BilledS != 220 || !got[1].Known {
			t.Errorf("slow at %s: %+v", at, got[1])
		}
	}
	// Only the last of them, with a window.
	got := one(t, Median{Window: 1}, twoFleets, tries, t0.Add(time.Hour))
	if got[1].Seconds != 190 || !near(got[0].Chance, 0.5) {
		t.Errorf("a window of one: %+v", got)
	}
}

func TestRecentBelievesAgainInATypeAsItsRefusalsAge(t *testing.T) {
	tries := []Try{short(t0, fleetOf("fast", 4)), short(t0.Add(time.Minute), fleetOf("fast", 4))}
	soon := one(t, Recent{}, twoFleets, tries, t0.Add(2*time.Minute))[0].Chance
	later := one(t, Recent{}, twoFleets, tries, t0.Add(3*time.Hour))[0].Chance
	if !(soon < 0.4 && later > 0.75 && later < 1) {
		t.Errorf("chance %0.3f two minutes after, %0.3f three hours after", soon, later)
	}
	// A run just made counts for more than an old one.
	tries = []Try{came(t0, fleetOf("slow", 4), 50, 100, 150), came(t0.Add(4*time.Hour), fleetOf("slow", 4), 50, 200, 250)}
	got := one(t, Recent{}, twoFleets, tries, t0.Add(4*time.Hour))[1]
	if !(got.Seconds > 240 && got.Seconds < 250) {
		t.Errorf("seconds %0.1f, between the two runs and near the newer", got.Seconds)
	}
}

func TestAFleetIsNotPreferredBecauseItHasNotRun(t *testing.T) {
	// The offers state the application's time. A run is measured with the
	// start of the job in the cluster, and is the longer: 155 s where 105
	// were stated. A fleet that has not run is given the same 50 s, and so
	// the cheaper fleet that ran stays the choice.
	cands := []Candidate{
		{Fleet: fleetOf("big", 1), PricePerHour: 7.2, Seconds: 105},
		{Fleet: fleetOf("small", 4), PricePerHour: 9.9, Seconds: 99},
		{Fleet: fleetOf("unstated", 4), PricePerHour: 9.9},
	}
	tries := []Try{came(t0, fleetOf("big", 1), 47, 155, 205)}
	for _, e := range []Estimator{Median{}, Recent{}} {
		got := one(t, e, cands, tries, t0.Add(time.Minute))
		if !near(got[0].Seconds, 202) || !near(got[1].Seconds, 47+99+50) || !near(got[1].BilledS, 47+99+50+3) {
			t.Errorf("%s: %+v", e.Name(), got)
		}
		// One the offers state no time for is as slow as the slowest stated.
		if !near(got[2].Seconds, 47+105+50) || got[2].Known {
			t.Errorf("%s, no time stated: %+v", e.Name(), got[2])
		}
	}
	// A run of a fleet the offers state no time for teaches no such margin.
	tries = []Try{came(t0, fleetOf("unstated", 4), 47, 155, 205)}
	if got := one(t, Median{}, cands, tries, t0.Add(time.Minute)); !near(got[1].Seconds, 47+99) {
		t.Errorf("%+v", got[1])
	}
}

func TestARecordWithoutTimesTeachesNone(t *testing.T) {
	// As written before the times of a run were kept.
	old := Try{At: t0, Fleet: fleetOf("slow", 4), Asked: 4, Supplied: 4, Outcome: "delivered", Seconds: 300}
	for _, e := range []Estimator{Median{}, Recent{}} {
		if got := one(t, e, twoFleets, []Try{old}, t0.Add(time.Minute))[1]; got.Seconds != 220 {
			t.Errorf("%s: %+v", e.Name(), got)
		}
	}
}

func TestAFleetThatRanIsRecordedWithItsTimes(t *testing.T) {
	b, _, c := bazaar(t, Expected{}, func(time.Time) bool { return true })
	if st, _ := drive(t, b, c, "timed", valueJob(100)); st.State != protocol.WorkCompleted {
		t.Fatalf("state %s: %s", st.State, st.Detail)
	}
	got := b.Tries()[0]
	// The market's fleet is ready after 45 s and the job runs for 60.
	if got.Outcome != "delivered" || got.ReadyS < 45 || got.ReadyS > 47 || got.RunS < 60 || got.RunS > 62 {
		t.Errorf("%+v", got)
	}
	if ds := decisions(t, b); ds[0].Estimator != "outage" || ds[0].EstimatorNote != "" {
		t.Errorf("the decision names its estimator: %+v", ds[0])
	}
}

func TestStrategiesReadTimesThroughTheEstimator(t *testing.T) {
	// The offers say fast runs in 60 s; on record it took far longer.
	tries := []Try{came(t0, fleetOf("fast", 4), 400, 900, 1300), came(t0, fleetOf("slow", 4), 50, 120, 170)}
	order := func(e Estimator, s Strategy) string {
		sit := Situation{Now: t0.Add(time.Minute), Cands: twoFleets, Tries: tries, Estimator: e}.estimated()
		return s.Order(sit.Cands, tries, sit.Now)[0].Fleet.String()
	}
	for _, s := range []Strategy{Fastest{}, Weighted{PerHour: 100}} {
		if got := order(Stated{}, s); got != "4 x fast" {
			t.Errorf("%s by the offers: %s first", s.Name(), got)
		}
		if got := order(Median{}, s); got != "4 x slow" {
			t.Errorf("%s by the record: %s first", s.Name(), got)
		}
	}
}

func TestFewestInstancesFirst(t *testing.T) {
	cands := []Candidate{
		{Fleet: fleetOf("a.4", 4), PricePerHour: 4}, {Fleet: fleetOf("a.16", 1), PricePerHour: 4},
		{Fleet: fleetOf("a.8", 2), PricePerHour: 4}, {Fleet: fleetOf("b.16", 1), PricePerHour: 3},
	}
	var got []string
	for _, c := range (FewestInstances{}).Order(cands, nil, t0) {
		got = append(got, c.Fleet.String())
	}
	if s := strings.Join(got, "; "); s != "1 x b.16; 1 x a.16; 2 x a.8; 4 x a.4" {
		t.Errorf("order: %s", s)
	}
}

func TestWhereNoFleetIsExpectedToComeTheJobIsHandedBack(t *testing.T) {
	// Both types have just been refused, again and again.
	var tries []Try
	for i := 0; i < 6; i++ {
		at := t0.Add(time.Duration(i) * 10 * time.Minute)
		tries = append(tries, short(at, fleetOf("fast", 4)), short(at, fleetOf("slow", 4)))
	}
	sit := Situation{Now: t0.Add(51 * time.Minute), Cands: twoFleets, Tries: tries, PerHour: 10, MayWait: 0}
	if d := (Expected{}).Decide(sit); d.Action != ActAsk {
		t.Errorf("without a floor the likeliest is asked for: %s (%s)", d.Action, d.Reason)
	}
	d := Expected{ReturnBelow: 0.1}.Decide(sit)
	if d.Action != ActReturn || !strings.Contains(d.Reason, "handed back") {
		t.Errorf("with a floor: %s (%s)", d.Action, d.Reason)
	}
	// One fleet that may come is enough to ask.
	sit.Tries = tries[:len(tries)-1] // slow's last refusal is not on record: fifty minutes since its last
	sit.Tries = append([]Try(nil), sit.Tries...)
	for i := range sit.Tries {
		if sit.Tries[i].Fleet.String() == "4 x slow" {
			sit.Tries[i].Outcome, sit.Tries[i].Short = "delivered", nil
		}
	}
	if d := (Expected{ReturnBelow: 0.1}).Decide(sit); d.Action != ActAsk || d.Fleet.String() != "4 x slow" {
		t.Errorf("a fleet that comes: %s %s (%s)", d.Action, d.Fleet, d.Reason)
	}
}

func TestAJobHandedBackForWantOfSupplyGoesBackToTheControlPlane(t *testing.T) {
	b, _, c := bazaar(t, Expected{ReturnBelow: 0.5}, func(time.Time) bool { return false })
	b.Estimator = fixed{0.2}
	st, took := drive(t, b, c, "nowhere", valueJob(10))
	if st.State != protocol.WorkReturned || st.RetryAfterS <= 0 {
		t.Fatalf("state %s, retry after %d s: %s", st.State, st.RetryAfterS, st.Detail)
	}
	if took > time.Second || len(b.Tries()) != 0 {
		t.Errorf("it took %s and %d requests: nothing is asked for", took, len(b.Tries()))
	}
	if !strings.Contains(st.Detail, "no fleet is expected to come here") {
		t.Errorf("detail: %s", st.Detail)
	}
}

// fixed gives every fleet the same chance, and the offers' times.
type fixed struct{ chance float64 }

func (fixed) Name() string { return "fixed" }
func (f fixed) Estimate(q Query) ([][]Estimate, error) {
	return rows(q, func(time.Time) []Estimate {
		out := stated(q.Fleets)
		for i := range out {
			out[i].Chance = f.chance
		}
		return out
	}), nil
}

// script is an estimator program: a shell script that writes body.
func script(t *testing.T, body string) Program {
	t.Helper()
	path := filepath.Join(t.TempDir(), "model.sh")
	if err := os.WriteFile(path, []byte("#!/bin/sh\n"+body+"\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	return Program{Argv: []string{path}}
}

func TestAProgramEstimates(t *testing.T) {
	// It is given the fleets and the record, and says slow is the one.
	p := script(t, `in=$(cat)
case "$in" in *'"fleets":[{"fleet":[{"type":"fast","count":4}],"price_per_hour":4,"seconds":60,"as_written":true}'*'"tries":[]'*) ;; *) echo "not the query expected: $in" >&2; exit 1;; esac
echo '{"estimates":[[{"chance":0.05,"seconds":100,"billed_s":100,"known":true},{"chance":0.9,"seconds":150,"billed_s":160,"known":true}]]}'`)
	b, _, c := bazaar(t, Expected{}, func(time.Time) bool { return true })
	b.Estimator = p
	if st, _ := drive(t, b, c, "modelled", valueJob(10)); st.State != protocol.WorkCompleted {
		t.Fatalf("state %s: %s", st.State, st.Detail)
	}
	ds := decisions(t, b)
	if got := acts(ds); got != "ask 4 x slow" {
		t.Errorf("decisions: %s", got)
	}
	if !strings.HasPrefix(ds[0].Estimator, "program: ") || ds[0].EstimatorNote != "" || !near(ds[0].Chance, 0.9) || ds[0].Seconds != 150 {
		t.Errorf("the decision carries the program's numbers: %+v", ds[0])
	}
}

func TestAProgramThatFailsIsNotFollowed(t *testing.T) {
	for name, body := range map[string]string{
		"it fails":              `echo "no model" >&2; exit 3`,
		"not JSON":              `echo hello`,
		"too few fleets":        `echo '{"estimates":[[{"chance":1,"seconds":1,"billed_s":1}]]}'`,
		"a chance that is none": `echo '{"estimates":[[{"chance":7,"seconds":1,"billed_s":1},{"chance":1,"seconds":1,"billed_s":1}]]}'`,
		"no time":               `echo '{"estimates":[[{"chance":1,"seconds":0,"billed_s":1},{"chance":1,"seconds":1,"billed_s":1}]]}'`,
	} {
		b, _, c := bazaar(t, Expected{}, func(time.Time) bool { return true })
		b.Estimator = script(t, body)
		if st, _ := drive(t, b, c, "unmodelled", valueJob(10)); st.State != protocol.WorkCompleted {
			t.Fatalf("%s: state %s: %s", name, st.State, st.Detail)
		}
		d := decisions(t, b)[0]
		if d.Estimator != "outage" || !strings.Contains(d.EstimatorNote, "outage was used") || d.Fleet.String() != "4 x fast" {
			t.Errorf("%s: by %q (%s), asked for %s", name, d.Estimator, d.EstimatorNote, d.Fleet)
		}
	}
}

func TestAProgramThatHangsIsNotWaitedFor(t *testing.T) {
	p := script(t, `sleep 30`)
	p.Timeout = 200 * time.Millisecond
	start := time.Now()
	_, by, note := estimate(p, Query{At: []time.Time{t0}, Fleets: twoFleets})
	if by != "outage" || !strings.Contains(note, "gave no answer in") || time.Since(start) > 5*time.Second {
		t.Errorf("by %q after %s: %s", by, time.Since(start), note)
	}
}
