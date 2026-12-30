package nodegroups

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/converged-computing/fluxq/pkg/protocol"
	"github.com/converged-computing/fluxq/pkg/provisioner"
	"github.com/converged-computing/fluxq/pkg/siteagent"
)

// world is a provider and a cluster in one: a group scaled to n has n ready
// nodes at once, unless it is told to refuse, or to hold nodes back.
type world struct {
	mu       sync.Mutex
	groups   []Group
	size     map[string]int // what each group was last scaled to
	nodes    map[string]int // nodes present that can take work, by group
	leaving  map[string]int // nodes retired and still there, by group
	removed  []string       // every instance the provider was told to remove
	noRetire error          // every Retire fails with it
	noRemove int            // this many Removes fail first
	refuse   map[string]string
	fails    map[string][]Failure
	noScale  error // every Scale fails with it
	scaled   []string
	claimed  map[string]string
	started  map[string]int
	status   siteagent.JobStatus
	stopped  []string
	nfail    int
	downErrs int // this many scale-downs fail first
	ends     map[string]time.Time
	noEnd    error
	log      string // the job's output, when a test sets it
}

func (w *world) Expire(_ context.Context, group string, at time.Time) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.noEnd != nil {
		return w.noEnd
	}
	w.ends[group] = at
	return nil
}

func newWorld() *world {
	return &world{
		groups: []Group{{Name: "c7a", Type: "c7a.4xlarge", Max: 4}, {Name: "c7a-spot", Type: "c7a.4xlarge", Spot: true, Max: 4},
			{Name: "c7i", Type: "c7i.8xlarge", Max: 2}},
		size: map[string]int{}, nodes: map[string]int{}, leaving: map[string]int{}, refuse: map[string]string{}, fails: map[string][]Failure{},
		claimed: map[string]string{}, started: map[string]int{}, ends: map[string]time.Time{},
		status: siteagent.JobStatus{State: protocol.WorkCompleted, Exit: &protocol.Exit{}},
	}
}

func (w *world) Name() string                 { return "test cluster" }
func (w *world) Selector(group string) string { return "group=" + group }
func (w *world) Groups(context.Context) ([]Group, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	out := append([]Group(nil), w.groups...)
	for i := range out {
		out[i].Desired = w.size[out[i].Name]
	}
	return out, nil
}

func (w *world) Scale(_ context.Context, group string, n int) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.noScale != nil {
		return w.noScale
	}
	if n == 0 && w.downErrs > 0 {
		w.downErrs--
		return errors.New("throttled")
	}
	w.scaled = append(w.scaled, group)
	w.size[group] = n
	if why := w.refuse[group]; why != "" && n > 0 {
		w.nfail++
		w.fails[group] = append([]Failure{{ID: "a" + string(rune('0'+w.nfail)), Reason: why}}, w.fails[group]...)
		return nil
	}
	w.nodes[group] = n
	return nil
}

func (w *world) Failures(_ context.Context, group string, _ time.Time) ([]Failure, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]Failure(nil), w.fails[group]...), nil
}

func (w *world) Nodes(_ context.Context, selector string) (Count, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	g := strings.TrimPrefix(selector, "group=")
	n, l := w.nodes[g], w.leaving[g]
	return Count{Present: n + l, Ready: n, Leaving: l}, nil
}

// Retire closes all but keep of a group's nodes to work. They stay where
// they are, leaving, until a test says they are gone: an instance takes a
// while to go.
func (w *world) Retire(_ context.Context, selector string, keep int) ([]string, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.noRetire != nil {
		return nil, w.noRetire
	}
	g := strings.TrimPrefix(selector, "group=")
	if n := w.nodes[g]; n > keep {
		w.leaving[g] += n - keep
		w.nodes[g] = keep
	}
	var ids []string
	for i := 0; i < w.leaving[g]; i++ {
		ids = append(ids, fmt.Sprintf("test:///%s/i-%d", g, i))
	}
	return ids, nil
}

// Remove lowers the group's size by the instances it had not been told of.
func (w *world) Remove(_ context.Context, group string, instances []string) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.noRemove > 0 {
		w.noRemove--
		return errors.New("scaling activity in progress")
	}
	for _, id := range instances {
		if !slices.Contains(w.removed, id) {
			w.removed = append(w.removed, id)
			w.size[group] = max(w.size[group]-1, 0)
		}
	}
	return nil
}

// gone: the group's retired nodes have left.
func (w *world) gone(group string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.leaving[group] = 0
	w.removed = slices.DeleteFunc(w.removed, func(id string) bool { return strings.HasPrefix(id, "test:///"+group+"/") })
}

func (w *world) Claim(_ context.Context, selector, request string) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.claimed[strings.TrimPrefix(selector, "group=")] = request
	return nil
}

func (w *world) Start(_ context.Context, request string, _ []byte, instances, _ int) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.started[request] = instances
	return nil
}

func (w *world) Status(context.Context, string) (siteagent.JobStatus, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.status, nil
}
func (w *world) Log(context.Context, string) (string, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.log != "" {
		return w.log, nil
	}
	return "the job's output\n", nil
}
func (w *world) Stop(_ context.Context, request string) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.stopped = append(w.stopped, request)
	return nil
}

func (w *world) set(f func()) {
	w.mu.Lock()
	defer w.mu.Unlock()
	f()
}

var priced = []provisioner.Offer{
	{Type: "c7a.4xlarge", Cores: 16, PricePerHour: 0.8, Seconds: 79},
	{Type: "c7a.4xlarge:spot", Cores: 16, PricePerHour: 0.3, Seconds: 79},
	{Type: "c7i.8xlarge", Cores: 16, PricePerHour: 1.4, Seconds: 72},
	{Type: "m7i.8xlarge", Cores: 16, PricePerHour: 1.6, Seconds: 71}, // priced, and no group sells it
}

type clock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *clock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}
func (c *clock) add(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

func open(t *testing.T, w *world, dir string) (*Cloud, *clock) {
	t.Helper()
	ck := &clock{t: time.Date(2026, 12, 14, 8, 0, 0, 0, time.UTC)}
	c := &Cloud{Scaler: w, Runner: w, Dir: dir, Types: priced, Now: ck.now,
		Poll: time.Millisecond, Retry: time.Millisecond, Drain: 200 * time.Millisecond}
	if err := c.Open(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	return c, ck
}

// until polls a request's delivery until it is ready or refused.
func until(t *testing.T, c *Cloud, id string) provisioner.Delivery {
	t.Helper()
	for i := 0; i < 2000; i++ {
		d, err := c.Delivery(id)
		if err != nil {
			t.Fatal(err)
		}
		if d.Ready || d.Refused {
			return d
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("the request was neither met nor refused")
	return provisioner.Delivery{}
}

func TestOffersAreTheTypesWithAGroupAndAPrice(t *testing.T) {
	c, _ := open(t, newWorld(), t.TempDir())
	got := c.Offers()
	if len(got) != 3 || got[0].Most != 4 || got[2].Type != "c7i.8xlarge" || got[2].Most != 2 {
		t.Fatalf("three types have a group, each with its group's largest size: %+v", got)
	}
	noGroup, noPrice := c.Unmatched()
	if len(noGroup) != 1 || noGroup[0] != "m7i.8xlarge" || len(noPrice) != 0 {
		t.Errorf("m7i has a price and no group: %v %v", noGroup, noPrice)
	}
}

func TestAFleetIsScaledRunBilledAndGivenBack(t *testing.T) {
	w := newWorld()
	dir := t.TempDir()
	c, ck := open(t, w, dir)
	id, err := c.Request(provisioner.Fleet{{Type: "c7a.4xlarge:spot", Count: 3}, {Type: "c7i.8xlarge", Count: 1}})
	if err != nil {
		t.Fatal(err)
	}
	if d := until(t, c, id); !d.Ready || d.Supplied != 4 || d.Asked != 4 {
		t.Fatalf("delivery: %+v", d)
	}
	if w.size["c7a-spot"] != 3 || w.size["c7i"] != 1 || w.size["c7a"] != 0 {
		t.Errorf("the Spot group and the c7i group were scaled, the on-demand one was not: %v", w.size)
	}
	if w.claimed["c7a-spot"] != id || w.claimed["c7i"] != id {
		t.Errorf("the nodes are claimed for the request: %v", w.claimed)
	}
	if err := c.Run(id, []byte(`{}`)); err != nil {
		t.Fatal(err)
	}
	if w.started[id] != 4 {
		t.Errorf("the job is started on four instances: %v", w.started)
	}
	if st, err := c.Job(id); err != nil || st.State != protocol.WorkCompleted {
		t.Fatalf("job: %+v %v", st, err)
	}
	if out, _ := os.ReadFile(filepath.Join(dir, id, "job.out")); string(out) != "the job's output\n" {
		t.Errorf("the job's output is kept: %q", out)
	}
	ck.add(6 * time.Minute)
	bill, err := c.Release(id)
	if err != nil {
		t.Fatal(err)
	}
	// 3 at $0.30 and 1 at $1.40 for a tenth of an hour.
	if bill.Seconds != 360 || bill.Dollars < 0.2299 || bill.Dollars > 0.2301 {
		t.Errorf("bill: %+v", bill)
	}
	if w.size["c7a-spot"] != 0 || w.size["c7i"] != 0 || len(w.stopped) != 1 {
		t.Errorf("given back: sizes %v, stopped %v", w.size, w.stopped)
	}
	ck.add(time.Hour)
	if again, err := c.Release(id); err != nil || again != bill {
		t.Errorf("released again, the same bill: %+v %v", again, err)
	}
}

func TestAGroupIsNotScaledUntilItsOldNodesHaveLeft(t *testing.T) {
	w := newWorld()
	w.nodes["c7a"] = 2 // an earlier fleet's, still going
	c, _ := open(t, w, t.TempDir())
	id, err := c.Request(provisioner.Fleet{{Type: "c7a.4xlarge", Count: 4}})
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(20 * time.Millisecond)
	if d, _ := c.Delivery(id); d.Supplied != 0 || d.Ready || d.Refused || len(w.scaled) != 0 {
		t.Fatalf("nothing is scaled or counted while old nodes are there: %+v %v", d, w.scaled)
	}
	w.set(func() { w.nodes["c7a"] = 0 })
	if d := until(t, c, id); !d.Ready {
		t.Fatalf("delivery: %+v", d)
	}
}

func TestOldNodesThatNeverLeaveAreARefusal(t *testing.T) {
	w := newWorld()
	w.nodes["c7a"] = 1
	c, _ := open(t, w, t.TempDir())
	id, _ := c.Request(provisioner.Fleet{{Type: "c7a.4xlarge", Count: 4}})
	d := until(t, c, id)
	if !d.Refused || !strings.Contains(d.Reason, "did not leave") || len(w.scaled) != 0 {
		t.Fatalf("refused, and nothing scaled: %+v %v", d, w.scaled)
	}
	if bill, err := c.Release(id); err != nil || bill.Dollars != 0 {
		t.Errorf("nothing was had, nothing is billed: %+v %v", bill, err)
	}
}

func TestTheProvidersFailureIsARefusalAndAnOlderOneIsNot(t *testing.T) {
	w := newWorld()
	// On record from a fleet before: not this request's.
	w.fails["c7a-spot"] = []Failure{{ID: "old", Reason: "an older failure"}}
	c, _ := open(t, w, t.TempDir())
	id, _ := c.Request(provisioner.Fleet{{Type: "c7a.4xlarge:spot", Count: 4}})
	if d := until(t, c, id); !d.Ready {
		t.Fatalf("an older failure does not refuse this request: %+v", d)
	}
	if _, err := c.Release(id); err != nil {
		t.Fatal(err)
	}
	w.set(func() {
		w.nodes["c7a-spot"] = 0
		w.refuse["c7a-spot"] = "Could not launch Spot Instances. UnfulfillableCapacity"
	})
	id, _ = c.Request(provisioner.Fleet{{Type: "c7a.4xlarge:spot", Count: 3}, {Type: "c7i.8xlarge", Count: 1}})
	d := until(t, c, id)
	if !d.Refused || d.Supplied != 1 || len(d.Short) != 1 || d.Short[0] != "c7a.4xlarge:spot" ||
		!strings.Contains(d.Reason, "UnfulfillableCapacity") {
		t.Fatalf("refused for the Spot type, in the provider's words, with the c7i that came counted: %+v", d)
	}
}

func TestWhatAGroupCannotGiveIsNotAsked(t *testing.T) {
	c, _ := open(t, newWorld(), t.TempDir())
	if _, err := c.Request(provisioner.Fleet{{Type: "c7i.8xlarge", Count: 3}}); err == nil || !strings.Contains(err.Error(), "2 at most") {
		t.Errorf("more than the group's largest size: %v", err)
	}
	if _, err := c.Request(provisioner.Fleet{{Type: "m7i.8xlarge", Count: 1}}); err == nil {
		t.Error("a type no group sells")
	}
	id, err := c.Request(provisioner.Fleet{{Type: "c7a.4xlarge", Count: 2}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Request(provisioner.Fleet{{Type: "c7a.4xlarge", Count: 1}}); err == nil || !strings.Contains(err.Error(), id) {
		t.Errorf("a group holds one fleet at a time: %v", err)
	}
	if _, err := c.Request(provisioner.Fleet{{Type: "c7i.8xlarge", Count: 1}}); err != nil {
		t.Errorf("another group is free: %v", err)
	}
}

func TestAGroupThatCannotBeScaledIsARefusal(t *testing.T) {
	w := newWorld()
	w.noScale = errors.New("AccessDenied")
	c, _ := open(t, w, t.TempDir())
	id, _ := c.Request(provisioner.Fleet{{Type: "c7a.4xlarge", Count: 4}})
	if d := until(t, c, id); !d.Refused || !strings.Contains(d.Reason, "AccessDenied") {
		t.Fatalf("delivery: %+v", d)
	}
}

func TestAScaleDownThatFailsIsTriedUntilItWorks(t *testing.T) {
	w := newWorld()
	c, _ := open(t, w, t.TempDir())
	id, _ := c.Request(provisioner.Fleet{{Type: "c7a.4xlarge", Count: 4}})
	until(t, c, id)
	w.set(func() { w.downErrs = 3 })
	if _, err := c.Release(id); err == nil || !strings.Contains(err.Error(), "tried again") {
		t.Fatalf("the release says it is not done: %v", err)
	}
	for i := 0; i < 2000; i++ {
		w.mu.Lock()
		n := w.size["c7a"]
		w.mu.Unlock()
		if n == 0 {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("the group was never scaled down")
}

func TestARestartTakesUpWhatWasLeft(t *testing.T) {
	w := newWorld()
	dir := t.TempDir()
	// One request written and never scaled, one let go and not scaled down.
	asked := request{ID: "r1", Fleet: provisioner.Fleet{{Type: "c7a.4xlarge", Count: 2}}, Groups: map[string]string{"c7a.4xlarge": "c7a"},
		Price: map[string]float64{"c7a.4xlarge": 0.8}, RequestedAt: time.Now()}
	going := request{ID: "r2", Fleet: provisioner.Fleet{{Type: "c7i.8xlarge", Count: 2}}, Groups: map[string]string{"c7i.8xlarge": "c7i"},
		Price: map[string]float64{"c7i.8xlarge": 1.4}, RequestedAt: time.Now(), ScaledAt: time.Now(), Releasing: true, Bill: &provisioner.Bill{Seconds: 60, Dollars: 0.05}}
	w.size["c7i"], w.nodes["c7i"] = 2, 2
	for _, r := range []request{asked, going} {
		raw, _ := json.Marshal(r)
		_ = os.MkdirAll(filepath.Join(dir, r.ID), 0o700)
		_ = os.WriteFile(filepath.Join(dir, r.ID, "request.json"), raw, 0o600)
	}
	c, _ := open(t, w, dir)
	if d := until(t, c, "r1"); !d.Ready || w.size["c7a"] != 2 {
		t.Fatalf("the request left unscaled is scaled: %+v %v", d, w.size)
	}
	for i := 0; i < 2000 && func() bool { w.mu.Lock(); defer w.mu.Unlock(); return w.size["c7i"] != 0 }(); i++ {
		time.Sleep(time.Millisecond)
	}
	if w.size["c7i"] != 0 {
		t.Fatal("the fleet let go before the restart is scaled down after it")
	}
	if bill, err := c.Release("r2"); err != nil || bill.Dollars != 0.05 {
		t.Errorf("its bill is the one it was given: %+v %v", bill, err)
	}
}

func TestAJobThatFailsAsANodeGoesFailedForTheNode(t *testing.T) {
	w := newWorld()
	c, _ := open(t, w, t.TempDir())
	id, _ := c.Request(provisioner.Fleet{{Type: "c7a.4xlarge:spot", Count: 4}})
	until(t, c, id)
	_ = c.Run(id, []byte(`{}`))
	w.set(func() {
		w.status = siteagent.JobStatus{State: protocol.WorkFailed, Exit: &protocol.Exit{Code: 1}, Cause: siteagent.CauseExit, Detail: "the job exited 1"}
	})
	if st, _ := c.Job(id); st.Cause != siteagent.CauseExit {
		t.Fatalf("every node there: the job's own failure: %+v", st)
	}
	id2 := id
	w.set(func() { w.nodes["c7a-spot"] = 3 })
	c.mu.Lock()
	c.reqs[id2].EndedAt = time.Time{}
	c.mu.Unlock()
	if st, _ := c.Job(id2); st.Cause != siteagent.CauseNode || !strings.Contains(st.Detail, "3 of 4") {
		t.Fatalf("a node gone: %+v", st)
	}
}

// Seen on AWS, 2026-12-14: a worker node went while the job ran, Flux ended
// the job, and the lead pod still exited 0. What Flux wrote is believed over
// the pod, and the answer is the same when asked again.
func TestAJobFluxEndedIsNotCompletedThoughItsPodExitedZero(t *testing.T) {
	w := newWorld()
	c, _ := open(t, w, t.TempDir())
	id, _ := c.Request(provisioner.Fleet{{Type: "c7a.4xlarge:spot", Count: 4}})
	until(t, c, id)
	_ = c.Run(id, []byte(`{}`))
	w.set(func() {
		w.status = siteagent.JobStatus{State: protocol.WorkCompleted, Exit: &protocol.Exit{}}
		w.log = "Step 100\njob.exception: type=exec severity=0 node failure on r1-1 (rank 1)\nflux-shell[0]:  WARN: exception\n"
	})
	for i := 0; i < 2; i++ {
		st, err := c.Job(id)
		if err != nil || st.State != protocol.WorkFailed || st.Cause != siteagent.CauseNode || !strings.Contains(st.Detail, "node failure on r1-1") {
			t.Fatalf("ask %d: %+v %v", i, st, err)
		}
		w.set(func() { w.log = "" }) // the pod is gone: the kept output answers
	}
	for out, want := range map[string]string{
		"job.exception: type=timeout severity=0 resource allocation expired": siteagent.CauseTimeout,
		"job.exception: type=exec severity=0 task 3 exited 139":              siteagent.CauseExit,
	} {
		if cause, _, ok := endedByFlux(out); !ok || cause != want {
			t.Fatalf("%q: %q %v", out, cause, ok)
		}
	}
	if _, _, ok := endedByFlux("job.exception: type=cancel severity=1 note\nLoop time of 63\n"); ok {
		t.Fatal("an exception that does not end a job is not a failure")
	}
}

// The provisioner itself, on this cloud: the cheapest fleet is refused by
// the provider, the next is had, the job runs, and both are written down.
func TestTheProvisionerOnNodeGroups(t *testing.T) {
	w := newWorld()
	w.refuse["c7a-spot"] = "Could not launch Spot Instances. InsufficientInstanceCapacity"
	c, ck := open(t, w, t.TempDir())
	b := &provisioner.Backend{Cloud: c, Dir: t.TempDir(), Now: ck.now, Strategy: provisioner.Cheapest{},
		Policy: &siteagent.ProvisionPolicy{Types: []string{"c7a.4xlarge", "c7a.4xlarge:spot", "c7i.8xlarge"},
			MaxInstances: 4, MaxPricePerHour: 10, MaxSpendPerJob: 5}}
	job := []byte(`{"version":1,
	 "resources":[{"type":"node","count":4,"with":[{"type":"slot","count":16,"label":"default","with":[{"type":"core","count":1}]}]}],
	 "tasks":[{"command":["lmp"],"slot":"default","count":{"per_slot":1}}],
	 "attributes":{"system":{"duration":600}}}`)
	native, err := b.Render(job, "w", 1)
	if err != nil {
		t.Fatal(err)
	}
	id, err := b.Submit(native)
	if err != nil {
		t.Fatal(err)
	}
	var st siteagent.JobStatus
	for i := 0; i < 2000; i++ {
		if st, err = b.Status(id); err != nil {
			t.Fatal(err)
		}
		if st.Over() {
			break
		}
		time.Sleep(time.Millisecond)
		ck.add(time.Second)
	}
	if st.State != protocol.WorkCompleted {
		t.Fatalf("the job: %+v", st)
	}
	tries := b.Tries()
	if len(tries) != 2 || tries[0].Outcome != "refused" || tries[0].Fleet.String() != "4 x c7a.4xlarge:spot" ||
		tries[1].Outcome != "delivered" || tries[1].Fleet.String() != "4 x c7a.4xlarge" {
		t.Fatalf("Spot refused, then on demand delivered: %+v", tries)
	}
	// What the job wrote is read through the provisioner, from the request
	// that ran it (the second), as the agent reads it to send with the result.
	if out, cut, err := b.Output(id, 1<<10); err != nil || cut || string(out) != "the job's output\n" {
		t.Fatalf("the job's output through the provisioner: %q cut=%v err=%v", out, cut, err)
	}
	// c7i is cheaper for no fleet of four: its group holds two.
	for g, n := range w.size {
		if n != 0 {
			t.Errorf("group %s is left at %d", g, n)
		}
	}
}

func TestAFleetIsGivenAnEndBeforeItIsAskedFor(t *testing.T) {
	w := newWorld()
	c, ck := open(t, w, t.TempDir())
	c.Life = 90 * time.Minute
	id, err := c.Request(provisioner.Fleet{{Type: "c7a.4xlarge", Count: 4}})
	if err != nil {
		t.Fatal(err)
	}
	if d := until(t, c, id); !d.Ready {
		t.Fatalf("delivery: %+v", d)
	}
	if want := ck.now().Add(90 * time.Minute); !w.ends["c7a"].Equal(want) {
		t.Errorf("the provider takes the group back at %v: %v", want, w.ends)
	}
	// A provider that will not take the order is not asked for instances.
	w2 := newWorld()
	w2.noEnd = errors.New("AccessDenied")
	c2, _ := open(t, w2, t.TempDir())
	id, err = c2.Request(provisioner.Fleet{{Type: "c7a.4xlarge", Count: 4}})
	if err != nil {
		t.Fatal(err)
	}
	if d := until(t, c2, id); !d.Refused || !strings.Contains(d.Reason, "AccessDenied") || len(w2.scaled) != 0 {
		t.Errorf("refused, and nothing scaled: %+v %v", d, w2.scaled)
	}
}

func TestWhatAnotherAgentLeftIsSweptAndWhatIsHeldIsNot(t *testing.T) {
	w := newWorld()
	dir := t.TempDir()
	c, _ := open(t, w, dir)
	id, err := c.Request(provisioner.Fleet{{Type: "c7a.4xlarge", Count: 4}})
	if err != nil {
		t.Fatal(err)
	}
	until(t, c, id)
	c.Close()
	// An agent with another directory left c7i up; c7a is this one's, and held.
	w.set(func() { w.size["c7i"], w.nodes["c7i"] = 2, 2 })
	c, _ = open(t, w, dir)
	strays, err := c.Strays(context.Background())
	if err != nil || len(strays) != 1 || strays[0].Group != "c7i" || strays[0].Desired != 2 || w.size["c7i"] != 2 {
		t.Fatalf("looking finds c7i and changes nothing: %+v %v %v", strays, err, w.size)
	}
	if _, err := c.Sweep(context.Background()); err != nil || w.size["c7i"] != 0 || w.size["c7a"] != 4 {
		t.Errorf("c7i to zero, the held fleet untouched: %v %v", w.size, err)
	}
	if strays, _ := c.Strays(context.Background()); len(strays) != 0 {
		t.Errorf("nothing left: %+v", strays)
	}
}

func TestAJobWhoseFleetLosesANodeIsEndedAndNotWaitedFor(t *testing.T) {
	w := newWorld()
	c, _ := open(t, w, t.TempDir())
	id, _ := c.Request(provisioner.Fleet{{Type: "c7a.4xlarge:spot", Count: 4}})
	until(t, c, id)
	if err := c.Run(id, []byte(`{}`)); err != nil {
		t.Fatal(err)
	}
	// What the 13:40 job of 2026-12-14 did: ran, then its lead pod was pending for good.
	w.set(func() { w.status = siteagent.JobStatus{State: protocol.WorkRunning} })
	if st, _ := c.Job(id); st.State != protocol.WorkRunning {
		t.Fatalf("running on a whole fleet: %+v", st)
	}
	w.set(func() {
		w.nodes["c7a-spot"] = 3
		w.status = siteagent.JobStatus{State: protocol.WorkPending, Detail: "pod lead-0 is pending"}
	})
	st, err := c.Job(id)
	if err != nil || st.State != protocol.WorkFailed || st.Cause != siteagent.CauseNode || !strings.Contains(st.Detail, "3 of 4") {
		t.Fatalf("failed for the node, at once: %+v %v", st, err)
	}
	if _, err := c.Release(id); err != nil || w.size["c7a-spot"] != 0 {
		t.Errorf("and given back: %v %v", w.size, err)
	}
}

func TestAJobThatDoesNotRunOnAWholeFleetIsEndedAfterAWhile(t *testing.T) {
	w := newWorld()
	c, ck := open(t, w, t.TempDir())
	id, _ := c.Request(provisioner.Fleet{{Type: "c7a.4xlarge", Count: 4}})
	until(t, c, id)
	if err := c.Run(id, []byte(`{}`)); err != nil {
		t.Fatal(err)
	}
	w.set(func() { w.status = siteagent.JobStatus{State: protocol.WorkPending, Detail: "pod lead-0 is pending"} })
	if st, _ := c.Job(id); st.State != protocol.WorkPending {
		t.Fatalf("starting: %+v", st)
	}
	ck.add(9 * time.Minute)
	w.set(func() { w.status = siteagent.JobStatus{State: protocol.WorkRunning} })
	if st, _ := c.Job(id); st.State != protocol.WorkRunning {
		t.Fatalf("running: %+v", st)
	}
	// Running ends the count; a later pause is counted from its own start.
	w.set(func() { w.status = siteagent.JobStatus{State: protocol.WorkPending, Detail: "pod lead-0 is pending"} })
	c.Job(id)
	ck.add(9 * time.Minute)
	if st, _ := c.Job(id); st.State != protocol.WorkPending {
		t.Fatalf("nine minutes is not yet too long: %+v", st)
	}
	ck.add(2 * time.Minute)
	if st, _ := c.Job(id); st.State != protocol.WorkFailed || st.Cause != siteagent.CauseNode || !strings.Contains(st.Detail, "pod lead-0 is pending") {
		t.Fatalf("eleven is: %+v", st)
	}
}

func TestAGroupThatHoldsAFleetIsNotOffered(t *testing.T) {
	w := newWorld()
	c, _ := open(t, w, t.TempDir())
	id, _ := c.Request(provisioner.Fleet{{Type: "c7a.4xlarge", Count: 4}})
	until(t, c, id)
	for _, o := range c.Offers() {
		if o.Type == "c7a.4xlarge" {
			t.Errorf("c7a holds a fleet and is still offered: %+v", c.Offers())
		}
	}
	if _, err := c.Release(id); err != nil {
		t.Fatal(err)
	}
	if len(c.Offers()) != 3 {
		t.Errorf("offered again once given back: %+v", c.Offers())
	}
}

// When every type that could run a job is held by a job here, the
// provisioner says there is no room now, which the agent passes on as "not
// now"; a job nothing it may create could ever run is refused as before.
// (2026-12-24: two jobs of a burst were refused for good by a cloud whose
// two types were both in use, and failed.)
func TestNoFreeTypeIsNoRoomNowAndNotARefusal(t *testing.T) {
	w := newWorld()
	c, ck := open(t, w, t.TempDir())
	b := &provisioner.Backend{Cloud: c, Dir: t.TempDir(), Now: ck.now, Strategy: provisioner.Cheapest{},
		Policy: &siteagent.ProvisionPolicy{Types: []string{"c7a.4xlarge", "c7i.8xlarge"},
			MaxInstances: 4, MaxPricePerHour: 10, MaxSpendPerJob: 5}}
	job := func(nodes int) []byte {
		return []byte(fmt.Sprintf(`{"version":1,
	 "resources":[{"type":"node","count":%d,"with":[{"type":"slot","count":16,"label":"default","with":[{"type":"core","count":1}]}]}],
	 "tasks":[{"command":["lmp"],"slot":"default","count":{"per_slot":1}}],
	 "attributes":{"system":{"duration":600}}}`, nodes))
	}
	submit := func(work string, nodes int) (string, error) {
		native, err := b.Render(job(nodes), work, 1)
		if err != nil {
			t.Fatal(err)
		}
		return b.Submit(native)
	}
	if most, ok := b.MostJobs(); !ok || most != 2 {
		t.Fatalf("two types it may create, so two jobs at once: got %d, %v", most, ok)
	}
	first, err := submit("w1", 4) // c7a: the one group that holds four
	if err != nil {
		t.Fatal(err)
	}
	var full *siteagent.NoRoom
	if _, err := submit("w2", 4); !errors.As(err, &full) || full.RetryAfterS <= 0 {
		t.Fatalf("c7a is held and c7i holds only two: want no room now with a time to ask again, got %v", err)
	}
	if most, _ := b.MostJobs(); most != 2 {
		t.Errorf("what it can hold at once does not change with what is held: %d", most)
	}
	if _, err := submit("w3", 5); err == nil || errors.As(err, &full) {
		t.Fatalf("no group holds five: want a refusal and not \"no room now\", got %v", err)
	}
	if _, err := submit("w4", 2); err != nil { // c7i is free
		t.Fatalf("two nodes fit the type that is free: %v", err)
	}
	full = nil
	if _, err := submit("w5", 2); !errors.As(err, &full) {
		t.Fatalf("both types held: want no room now, got %v", err)
	}
	// The first job ends and its group is given back: the job turned away
	// is taken when it is offered again.
	for i := 0; i < 2000; i++ {
		st, err := b.Status(first)
		if err != nil {
			t.Fatal(err)
		}
		if st.Over() {
			break
		}
		time.Sleep(time.Millisecond)
		ck.add(time.Second)
	}
	if _, err := submit("w2", 4); err != nil {
		t.Fatalf("offered again once c7a was given back: %v", err)
	}
}
