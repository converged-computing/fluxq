package provisioner

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/converged-computing/fluxq/pkg/jobspec"
	"github.com/converged-computing/fluxq/pkg/protocol"
	"github.com/converged-computing/fluxq/pkg/siteagent"
)

// record is a copy of provisioning/packing/results/aws-hpc7a-attempts.csv in heuretes-experiments: the
// requests the packing study made of AWS for hpc7a, and what came of each.
const record = "testdata/aws-hpc7a-attempts.csv"

type clock struct{ t time.Time }

func (c *clock) now() time.Time          { return c.t }
func (c *clock) advance(d time.Duration) { c.t = c.t.Add(d) }

// job asks for nodes of cores each; repack says the user allows the same
// cores as a different number of instances.
func job(nodes, cores int, repack bool) []byte {
	return []byte(fmt.Sprintf(`{"version":1,
	 "resources":[{"type":"node","count":%d,"with":[{"type":"slot","count":1,"label":"default","with":[{"type":"core","count":%d}]}]}],
	 "tasks":[{"command":["lmp"],"slot":"default","count":{"per_slot":1}}],
	 "attributes":{"system":{"duration":600},"user":{"repack":%v}}}`, nodes, cores, repack))
}

func policy() *siteagent.ProvisionPolicy {
	return &siteagent.ProvisionPolicy{Types: []string{"hpc7a.96xlarge", "hpc7a.48xlarge", "hpc7a.24xlarge", "hpc7a.12xlarge"},
		MaxInstances: 8, MaxPricePerHour: 60, MaxSpendPerJob: 100}
}

func rig(t *testing.T, s Strategy) (*Backend, *ReplayCloud, *clock) {
	t.Helper()
	attempts, err := ReadAttempts(record, true)
	if err != nil {
		t.Fatal(err)
	}
	if len(attempts) != 113 {
		t.Fatalf("the study made 113 requests; read %d", len(attempts))
	}
	c := &clock{time.Date(2026, 12, 13, 0, 0, 0, 0, time.UTC)}
	cloud := NewReplayCloud(HPC7a(), attempts)
	cloud.Now = c.now
	return &Backend{Cloud: cloud, Dir: t.TempDir(), Policy: policy(), Strategy: s, Now: c.now}, cloud, c
}

// run submits a job and steps the clock a minute at a time until it is over.
func run(t *testing.T, b *Backend, c *clock, work string, js []byte) siteagent.JobStatus {
	t.Helper()
	native, err := b.Render(js, work, 1)
	if err != nil {
		t.Fatal(err)
	}
	id, err := b.Submit(native)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 24*60; i++ {
		st, err := b.Status(id)
		if err != nil {
			t.Fatal(err)
		}
		if st.Over() {
			return st
		}
		c.advance(time.Minute)
	}
	t.Fatalf("%s was not over after a day", work)
	return siteagent.JobStatus{}
}

func TestTheRecordIsReadAsItWasKept(t *testing.T) {
	_, cloud, _ := rig(t, nil)
	// The study's own table: 10, 23, 46 and 34 requests by shape.
	for fleet, want := range map[string]int{"1 x hpc7a.96xlarge": 10, "2 x hpc7a.48xlarge": 23, "4 x hpc7a.24xlarge": 46, "8 x hpc7a.12xlarge": 34} {
		var f Fleet
		var n int
		var typ string
		fmt.Sscanf(fleet, "%d x %s", &n, &typ)
		f = Fleet{{typ, n}}
		if got := cloud.Left(f); got != want {
			t.Errorf("%s: want %d recorded requests, got %d", fleet, want, got)
		}
	}
}

func TestFleetsThatCouldRunAJob(t *testing.T) {
	var js jobspec.Jobspec
	names := func(raw []byte, offers []Offer) string {
		if err := json.Unmarshal(raw, &js); err != nil {
			t.Fatal(err)
		}
		var out []string
		for _, c := range (Cheapest{}).Order(Fleets(js, offers), nil, time.Time{}) {
			out = append(out, c.Fleet.String())
		}
		return strings.Join(out, ", ")
	}
	// As signed, a job runs only on the nodes it asked for.
	if got := names(job(4, 48, false), HPC7a()); got != "4 x hpc7a.24xlarge" {
		t.Errorf("as written: %s", got)
	}
	// With the user's word that it may be repacked, on the same cores in
	// all as any number of instances, cheapest first.
	want := "1 x hpc7a.96xlarge, 2 x hpc7a.48xlarge, 4 x hpc7a.24xlarge, 8 x hpc7a.12xlarge"
	if got := names(job(4, 48, true), HPC7a()); got != want {
		t.Errorf("repacked: %s", got)
	}
	// Another type of the same size is a fleet as written, at its own price.
	mixed := []Offer{{Type: "c7i.8xlarge", Cores: 16, PricePerHour: 1.428}, {Type: "c7a.4xlarge", Cores: 16, PricePerHour: 0.821}, {Type: "c7i.4xlarge", Cores: 8, PricePerHour: 0.714}}
	if got := names(job(4, 16, false), mixed); got != "4 x c7a.4xlarge, 4 x c7i.8xlarge" {
		t.Errorf("types of one size: %s", got)
	}
	// No type has 10 cores and 30 divide into none: the job's three nodes
	// are three instances of a type with more (all one price here).
	if got := names(job(3, 10, true), HPC7a()); !strings.HasPrefix(got, "3 x hpc7a.") || strings.Count(got, "3 x ") != 4 {
		t.Errorf("no type of 10 cores: %s", got)
	}
	// And none at all when every type is too small for a node of the job.
	if got := names(job(3, 400, false), HPC7a()); got != "" {
		t.Errorf("400 cores a node fit no type: %s", got)
	}
}

func TestAJobIsRunOnTheFirstFleetThatComes(t *testing.T) {
	b, _, c := rig(t, MostInstances{})
	st := run(t, b, c, "job-1", job(4, 48, true))
	if st.State != protocol.WorkCompleted {
		t.Fatalf("want completed, got %+v", st)
	}
	// The record: eight instances never came and four did not this time;
	// the first request for two was short too, and the fourth fleet is one
	// instance, which always came.
	tries := b.Tries()
	var got []string
	for _, x := range tries {
		got = append(got, fmt.Sprintf("%s %s %d/%d", x.Fleet, x.Outcome, x.Supplied, x.Asked))
	}
	last := tries[len(tries)-1]
	if last.Outcome != "delivered" || last.Supplied != last.Asked {
		t.Fatalf("the last try must be the one that ran: %v", got)
	}
	for _, x := range tries[:len(tries)-1] {
		if x.Outcome != "gave_up" || x.Supplied >= x.Asked || x.Seconds <= 0 {
			t.Errorf("an earlier try must be a request that was let go, with what it was billed: %+v", x)
		}
	}
	if tries[0].Fleet.String() != "8 x hpc7a.12xlarge" {
		t.Errorf("most instances first: %v", got)
	}
}

func TestAJobNoFleetComesForIsHandedBackWithWhatWasTried(t *testing.T) {
	b, _, c := rig(t, nil)
	// Signed for eight nodes of 24 cores and nothing else: the fleet that
	// was never supplied in 34 requests.
	st := run(t, b, c, "job-1", job(8, 24, false))
	if st.State != protocol.WorkReturned || st.RetryAfterS <= 0 {
		t.Fatalf("want it handed back with a time to stay away, got %+v", st)
	}
	for _, want := range []string{"8 x hpc7a.12xlarge", "of 8 came", "gave up after", "$"} {
		if !strings.Contains(st.Detail, want) {
			t.Errorf("the hand-back must say what was asked for, what came and what it cost; no %q in %q", want, st.Detail)
		}
	}
	if n := len(b.Tries()); n != 1 {
		t.Errorf("one fleet could run it, so one request: got %d", n)
	}
}

func TestSitePolicyBoundsWhatIsCreated(t *testing.T) {
	b, _, c := rig(t, MostInstances{})
	// Four instances at most: the fleet of eight is never asked for.
	b.Policy.MaxInstances = 4
	run(t, b, c, "job-1", job(4, 48, true))
	for _, x := range b.Tries() {
		if x.Asked > 4 {
			t.Errorf("asked for %d instances with a limit of 4: %+v", x.Asked, x)
		}
	}
	// A type the policy does not list cannot be created at all.
	b2, _, _ := rig(t, nil)
	b2.Policy.Types = []string{"hpc7a.12xlarge"} // 24 cores: too few for a node of the job
	native, _ := b2.Render(job(4, 48, false), "job-2", 1)
	if _, err := b2.Submit(native); err == nil {
		t.Error("a job only a forbidden type could run must be refused, not taken")
	}
	// Spending stops at the limit: after one unmet request that cost more
	// than the job may, no second is made.
	b3, _, c3 := rig(t, MostInstances{})
	b3.Policy.MaxSpendPerJob = 0.5
	st := run(t, b3, c3, "job-3", job(4, 48, true))
	if st.State != protocol.WorkReturned || len(b3.Tries()) != 1 || !strings.Contains(st.Detail, "site policy allows $0.50") {
		t.Errorf("want one request and the job handed back for the spend limit: %d tries, %+v", len(b3.Tries()), st)
	}
}

func TestCancelReleasesWhatIsHeldAndARestartRemembers(t *testing.T) {
	b, cloud, c := rig(t, MostInstances{})
	native, _ := b.Render(job(4, 48, true), "job-1", 1)
	id, err := b.Submit(native)
	if err != nil {
		t.Fatal(err)
	}
	c.advance(time.Minute)
	if st, _ := b.Status(id); st.State != protocol.WorkPending || !strings.Contains(st.Detail, "8 x hpc7a.12xlarge") {
		t.Fatalf("a job being asked for is pending and says for what: %+v", st)
	}
	// The agent stops and starts: the job in hand is still known.
	again := &Backend{Cloud: cloud, Dir: b.Dir, Policy: b.Policy, Strategy: b.Strategy, Now: c.now}
	if st, err := again.Status(id); err != nil || st.State != protocol.WorkPending {
		t.Fatalf("after a restart: %+v %v", st, err)
	}
	if err := again.Cancel(id); err != nil {
		t.Fatal(err)
	}
	st, _ := again.Status(id)
	tries := again.Tries()
	if st.State != protocol.WorkCancelled || len(tries) != 1 || tries[0].Outcome != "cancelled" || tries[0].Dollars <= 0 {
		t.Fatalf("a cancelled job's instances are released and paid for: %+v %+v", st, tries)
	}
	if err := again.Cancel(id); err != nil || len(again.Tries()) != 1 {
		t.Error("cancelling twice releases once")
	}
}

func TestByRecordLeavesAloneAFleetThatKeepsNotComing(t *testing.T) {
	c := &clock{time.Date(2026, 12, 13, 0, 0, 0, 0, time.UTC)}
	eight, one := Fleet{{"hpc7a.12xlarge", 8}}, Fleet{{"hpc7a.96xlarge", 1}}
	cands := []Candidate{{Fleet: eight, PricePerHour: 57.6}, {Fleet: one, PricePerHour: 7.2}}
	fail := func(at time.Time) Try { return Try{At: at, Fleet: eight, Asked: 8, Supplied: 1, Outcome: "gave_up"} }
	order := func(tries []Try) string {
		var out []string
		for _, x := range (ByRecord{Inner: MostInstances{}}).Order(cands, tries, c.now()) {
			out = append(out, x.Fleet.String())
		}
		return strings.Join(out, ", ")
	}
	// Nothing known: both offered, in the order asked for.
	if got := order(nil); got != eight.String()+", "+one.String() {
		t.Errorf("with no record: %s", got)
	}
	// One failure is not yet a reason to stop asking.
	if got := order([]Try{fail(c.now())}); !strings.Contains(got, eight.String()) {
		t.Errorf("after one failure: %s", got)
	}
	// Two running: left alone for half an hour, then asked again.
	two := []Try{fail(c.now()), fail(c.now())}
	if got := order(two); got != one.String() {
		t.Errorf("after two failures running: %s", got)
	}
	c.advance(31 * time.Minute)
	if got := order(two); !strings.Contains(got, eight.String()) {
		t.Errorf("half an hour after two failures: %s", got)
	}
	// Five running: the wait has doubled three times, to four hours.
	five := []Try{fail(c.now()), fail(c.now()), fail(c.now()), fail(c.now()), fail(c.now())}
	c.advance(3 * time.Hour)
	if got := order(five); got != one.String() {
		t.Errorf("three hours after five failures: %s", got)
	}
	c.advance(2 * time.Hour)
	if got := order(five); !strings.Contains(got, eight.String()) {
		t.Errorf("five hours after five failures: %s", got)
	}
	// A delivery ends the run of failures.
	ok := append(append([]Try(nil), five...), Try{At: c.now(), Fleet: eight, Asked: 8, Supplied: 8, Outcome: "delivered"})
	if got := order(ok); !strings.Contains(got, eight.String()) {
		t.Errorf("after it came: %s", got)
	}
}

// keeps is a cloud that keeps what each request's job wrote.
type keeps struct {
	*ReplayCloud
	wrote map[string]string
	asked []string
}

func (k *keeps) Output(request string) ([]byte, error) {
	k.asked = append(k.asked, request)
	out, ok := k.wrote[request]
	if !ok {
		return nil, fmt.Errorf("nothing kept for %s", request)
	}
	return []byte(out), nil
}

func TestWhatAJobWroteIsReadFromTheRequestItRanOn(t *testing.T) {
	b, cloud, c := rig(t, MostInstances{})
	k := &keeps{ReplayCloud: cloud, wrote: map[string]string{}}
	b.Cloud = k
	native, err := b.Render(job(4, 48, true), "job-1", 1)
	if err != nil {
		t.Fatal(err)
	}
	id, err := b.Submit(native)
	if err != nil {
		t.Fatal(err)
	}
	// Before the job has been given to a fleet there is nothing to read,
	// and the cloud is not asked.
	if _, _, err := b.Output(id, 100); err == nil || len(k.asked) != 0 {
		t.Fatalf("a job that has not run wrote nothing: err %v, cloud asked %v", err, k.asked)
	}
	for i := 0; i < 24*60; i++ {
		st, err := b.Status(id)
		if err != nil {
			t.Fatal(err)
		}
		if st.Over() {
			break
		}
		c.advance(time.Minute)
	}
	// Several requests were made for this job; only the last one ran it.
	b.mu.Lock()
	ran := b.jobs[id].Request
	b.mu.Unlock()
	k.wrote[ran] = "line one\nLoop time of 78.4 on 64 procs\n"
	out, cut, err := b.Output(id, 1<<10)
	if err != nil || cut || string(out) != k.wrote[ran] {
		t.Fatalf("want what the job wrote, whole: %q cut=%v err=%v", out, cut, err)
	}
	if len(k.asked) != 1 || k.asked[0] != ran {
		t.Fatalf("the cloud is asked about the request the job ran on (%s): %v", ran, k.asked)
	}
	// More than may leave: the end of it, from the start of a line.
	out, cut, err = b.Output(id, 30)
	if err != nil || !cut || string(out) != "Loop time of 78.4 on 64 procs\n" {
		t.Fatalf("want the last whole line and cut: %q cut=%v err=%v", out, cut, err)
	}
	// A cloud that keeps nothing says so, and is not an Outputter by accident.
	b.Cloud = cloud
	if _, _, err := b.Output(id, 100); err == nil {
		t.Fatal("a cloud that keeps no output must be an error, not empty output")
	}
	var _ siteagent.Outputter = b
}
