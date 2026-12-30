package nodegroups

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/converged-computing/fluxq/pkg/provisioner"
)

// ran asks for a fleet, runs a job on it, and releases it after a while.
func ran(t *testing.T, c *Cloud, ck *clock, f provisioner.Fleet, d time.Duration) (string, provisioner.Bill) {
	t.Helper()
	id, err := c.Request(f)
	if err != nil {
		t.Fatal(err)
	}
	if dl := until(t, c, id); !dl.Ready {
		t.Fatalf("delivery: %+v", dl)
	}
	if err := c.Run(id, []byte(`{}`)); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Job(id); err != nil {
		t.Fatal(err)
	}
	ck.add(d)
	bill, err := c.Release(id)
	if err != nil {
		t.Fatal(err)
	}
	return id, bill
}

type warmLine struct {
	Request string
	Group   string
	Count   int
	Seconds float64
	Dollars float64
	Ended   string
}

func warmLines(t *testing.T, dir string) []warmLine {
	t.Helper()
	raw, _ := os.ReadFile(filepath.Join(dir, "warm.jsonl"))
	var out []warmLine
	for _, l := range strings.Split(strings.TrimSpace(string(raw)), "\n") {
		if l == "" {
			continue
		}
		var w warmLine
		if err := json.Unmarshal([]byte(l), &w); err != nil {
			t.Fatal(err)
		}
		out = append(out, w)
	}
	return out
}

func sizeIs(t *testing.T, w *world, group string, n int) {
	t.Helper()
	for i := 0; i < 2000; i++ {
		w.mu.Lock()
		got := w.size[group]
		w.mu.Unlock()
		if got == n {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("%s was not scaled to %d", group, n)
}

func TestWarmNodesAreTakenByTheNextJobOfTheirType(t *testing.T) {
	w := newWorld()
	dir := t.TempDir()
	c, ck := open(t, w, dir)
	c.Warm = 5 * time.Minute
	fleet := provisioner.Fleet{{Type: "c7a.4xlarge", Count: 2}}
	first, bill := ran(t, c, ck, fleet, 3*time.Minute)
	if bill.Seconds != 180 {
		t.Errorf("the job is billed to its end and no further: %+v", bill)
	}
	w.mu.Lock()
	size, stopped, end := w.size["c7a"], len(w.stopped), w.ends["c7a"]
	w.mu.Unlock()
	if size != 2 || stopped != 1 {
		t.Fatalf("the job is removed and its nodes stay: size %d, stopped %d", size, stopped)
	}
	if want := ck.now().Add(7 * time.Minute); !end.Equal(want) {
		t.Errorf("the provider takes them back two minutes after their time: %s, want %s", end, want)
	}
	if len(c.Offers()) != 3 {
		t.Errorf("a warm group is offered: %+v", c.Offers())
	}
	if _, err := c.Delivery(first); err == nil {
		t.Error("a released request still has a delivery")
	}
	ck.add(time.Minute)
	scaled := len(w.scaled)
	second, err := c.Request(fleet)
	if err != nil {
		t.Fatal(err)
	}
	if d := until(t, c, second); !d.Ready {
		t.Fatalf("delivery: %+v", d)
	}
	w.mu.Lock()
	if w.claimed["c7a"] != second || w.size["c7a"] != 2 || len(w.scaled) != scaled+1 {
		t.Errorf("the nodes are the second request's and were never let go: claimed %v size %v scaled %v", w.claimed, w.size, w.scaled[scaled:])
	}
	if want := ck.now().Add(2 * time.Hour); !w.ends["c7a"].Equal(want) {
		t.Errorf("their end is a fleet's life from now, not the warm one's: %s", w.ends["c7a"])
	}
	w.mu.Unlock()
	lines := warmLines(t, dir)
	// 2 at $0.80 for a minute.
	if len(lines) != 1 || lines[0].Request != first || lines[0].Seconds != 60 || lines[0].Dollars < 0.0266 || lines[0].Dollars > 0.0267 ||
		lines[0].Ended != "taken by "+second {
		t.Errorf("what standing warm cost: %+v", lines)
	}
	if err := c.Run(second, []byte(`{}`)); err != nil {
		t.Fatal(err)
	}
	ck.add(6 * time.Minute)
	if b, err := c.Release(second); err != nil || b.Seconds != 360 {
		t.Errorf("billed from when it took them: %+v %v", b, err)
	}
	// Past the first one's time: the second holds them now, warm in its turn.
	sizeIs(t, w, "c7a", 2)
}

func TestWarmNodesGoWhenTheirTimeIsUp(t *testing.T) {
	w := newWorld()
	dir := t.TempDir()
	c, ck := open(t, w, dir)
	c.Warm = 5 * time.Minute
	id, _ := ran(t, c, ck, provisioner.Fleet{{Type: "c7a.4xlarge", Count: 2}}, time.Minute)
	ck.add(4 * time.Minute)
	time.Sleep(20 * time.Millisecond)
	sizeIs(t, w, "c7a", 2)
	ck.add(time.Minute)
	sizeIs(t, w, "c7a", 0)
	if l := warmLines(t, dir); len(l) != 1 || l[0].Request != id || l[0].Seconds != 300 || l[0].Ended != "its time was up" {
		t.Errorf("five minutes warm, and no one came: %+v", l)
	}
	if len(c.Offers()) != 3 {
		t.Errorf("offered: %+v", c.Offers())
	}
}

// Four nodes warm and two asked for: the job keeps two and is ready at
// once. The other two are closed to work and removed by name, and are not
// waited on.
func TestAJobThatAsksForFewerKeepsWhatItNeedsAndTheRestGo(t *testing.T) {
	w := newWorld()
	dir := t.TempDir()
	c, ck := open(t, w, dir)
	c.Warm = 5 * time.Minute
	ran(t, c, ck, provisioner.Fleet{{Type: "c7a.4xlarge", Count: 4}}, time.Minute)
	scaled := len(w.scaled)
	ck.add(time.Minute)
	id, err := c.Request(provisioner.Fleet{{Type: "c7a.4xlarge", Count: 2}})
	if err != nil {
		t.Fatal(err)
	}
	if d := until(t, c, id); !d.Ready || d.Supplied != 2 {
		t.Fatalf("ready on two of the warm nodes: %+v", d)
	}
	if err := c.Run(id, []byte(`{}`)); err != nil {
		t.Fatal(err)
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.nodes["c7a"] != 2 || w.leaving["c7a"] != 2 || len(w.removed) != 2 || w.size["c7a"] != 2 {
		t.Errorf("two kept, two retired and removed by name, the group's size two: %d kept, %d leaving, removed %v, size %d",
			w.nodes["c7a"], w.leaving["c7a"], w.removed, w.size["c7a"])
	}
	for _, g := range w.scaled[scaled:] {
		if g == "c7a" && w.size["c7a"] != 2 {
			t.Errorf("the group was never to be scaled to anything but two: %v", w.scaled)
		}
	}
	if w.started[id] != 2 || w.claimed["c7a"] != id {
		t.Errorf("the job runs on two nodes claimed for it: started %v, claimed %v", w.started, w.claimed)
	}
	if l := warmLines(t, dir); len(l) != 1 || !strings.HasSuffix(l[0].Ended, "which kept 2 of 4") || l[0].Seconds != 60 {
		t.Errorf("warm.jsonl: %+v", l)
	}
	if r := c.reqs[id]; len(r.Kept) != 1 || r.Extra["c7a"] != 2 {
		t.Errorf("the request says what it kept and what it let go: %+v %+v", r.Kept, r.Extra)
	}
}

// The provider is busy with the group for a moment: tried again. It never
// takes the extra nodes: the request is refused and says why, and no job
// is put on a group whose size is not what was asked.
func TestExtraWarmNodesThatCannotBeLetGoAreARefusal(t *testing.T) {
	w := newWorld()
	c, ck := open(t, w, t.TempDir())
	c.Warm = 5 * time.Minute
	ran(t, c, ck, provisioner.Fleet{{Type: "c7a.4xlarge", Count: 4}}, time.Minute)
	w.set(func() { w.noRemove = 2 })
	id, _ := c.Request(provisioner.Fleet{{Type: "c7a.4xlarge", Count: 2}})
	if d := until(t, c, id); !d.Ready {
		t.Fatalf("a provider that is busy twice is asked a third time: %+v", d)
	}
	if _, err := c.Release(id); err != nil {
		t.Fatal(err)
	}
	w.gone("c7a")
	ran(t, c, ck, provisioner.Fleet{{Type: "c7a.4xlarge", Count: 4}}, time.Minute)
	w.set(func() { w.noRemove = 100 })
	id, _ = c.Request(provisioner.Fleet{{Type: "c7a.4xlarge", Count: 2}})
	if d := until(t, c, id); !d.Refused || !strings.Contains(d.Reason, "could not be let go") {
		t.Fatalf("refused, saying why: %+v", d)
	}
}

// With no nodes kept warm, a job's nodes are closed to work and removed by
// name when it ends, and the next job's are asked for at once: it does not
// wait for the old ones to be gone, and is not put on one.
func TestTheNextColdJobDoesNotWaitForTheLastNodesToLeave(t *testing.T) {
	w := newWorld()
	c, ck := open(t, w, t.TempDir())
	ran(t, c, ck, provisioner.Fleet{{Type: "c7a.4xlarge", Count: 4}}, time.Minute)
	w.mu.Lock()
	if w.leaving["c7a"] != 4 || len(w.removed) != 4 || w.nodes["c7a"] != 0 || w.size["c7a"] != 0 {
		t.Errorf("all four retired and removed by name: %d leaving, removed %v, %d left, size %d", w.leaving["c7a"], w.removed, w.nodes["c7a"], w.size["c7a"])
	}
	w.mu.Unlock()
	// The four are still there, leaving. The next request is met all the same.
	id, err := c.Request(provisioner.Fleet{{Type: "c7a.4xlarge", Count: 2}})
	if err != nil {
		t.Fatal(err)
	}
	if d := until(t, c, id); !d.Ready || d.Supplied != 2 {
		t.Fatalf("met while the last fleet's nodes are still leaving: %+v", d)
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.leaving["c7a"] != 4 || w.nodes["c7a"] != 2 || w.size["c7a"] != 2 {
		t.Errorf("two new nodes beside four that are leaving: %d leaving, %d new, size %d", w.leaving["c7a"], w.nodes["c7a"], w.size["c7a"])
	}
}

// Nodes that cannot be retired when a job ends: the group is still taken
// to zero, the release says it is not done and is tried again, and until
// it is the group is not given to another job.
func TestNodesThatCannotBeRetiredHoldTheGroupUntilTheyCan(t *testing.T) {
	w := newWorld()
	c, _ := open(t, w, t.TempDir())
	id, _ := c.Request(provisioner.Fleet{{Type: "c7a.4xlarge", Count: 4}})
	until(t, c, id)
	w.set(func() { w.noRetire = errors.New("the cluster did not answer") })
	if _, err := c.Release(id); err == nil || !strings.Contains(err.Error(), "tried again") {
		t.Fatalf("the release says it is not done: %v", err)
	}
	if w.size["c7a"] != 0 {
		t.Errorf("the group is taken to zero whatever became of retiring: %d", w.size["c7a"])
	}
	if _, err := c.Request(provisioner.Fleet{{Type: "c7a.4xlarge", Count: 2}}); err == nil || !strings.Contains(err.Error(), "held by") {
		t.Fatalf("the group is not another job's until it is given back: %v", err)
	}
	w.set(func() { w.noRetire = nil })
	for i := 0; i < 2000; i++ {
		if _, err := c.Request(provisioner.Fleet{{Type: "c7a.4xlarge", Count: 2}}); err == nil {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("the group was never given back")
}

func TestAJobThatAsksForMoreKeepsTheWarmNodesAndAdds(t *testing.T) {
	w := newWorld()
	c, ck := open(t, w, t.TempDir())
	c.Warm = 5 * time.Minute
	ran(t, c, ck, provisioner.Fleet{{Type: "c7a.4xlarge", Count: 2}}, time.Minute)
	n := len(w.scaled)
	id, err := c.Request(provisioner.Fleet{{Type: "c7a.4xlarge", Count: 4}})
	if err != nil {
		t.Fatal(err)
	}
	if d := until(t, c, id); !d.Ready || d.Supplied != 4 {
		t.Fatalf("delivery: %+v", d)
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.size["c7a"] != 4 || len(w.scaled) != n+1 {
		t.Errorf("scaled once, from two to four: %v", w.scaled[n:])
	}
}

func TestOnlyAFleetOfOneTypeThatIsAllThereIsKeptWarm(t *testing.T) {
	w := newWorld()
	c, ck := open(t, w, t.TempDir())
	c.Warm = 5 * time.Minute
	ran(t, c, ck, provisioner.Fleet{{Type: "c7a.4xlarge", Count: 2}, {Type: "c7i.8xlarge", Count: 1}}, time.Minute)
	if w.size["c7a"] != 0 || w.size["c7i"] != 0 {
		t.Errorf("two types: given back at once: %v", w.size)
	}
	// One that never came whole.
	w.set(func() { w.refuse["c7a-spot"] = "no capacity" })
	id, _ := c.Request(provisioner.Fleet{{Type: "c7a.4xlarge:spot", Count: 2}})
	until(t, c, id)
	if _, err := c.Release(id); err != nil {
		t.Fatal(err)
	}
	if w.size["c7a-spot"] != 0 {
		t.Errorf("a fleet that did not come is not kept: %v", w.size)
	}
}

func TestWarmNodesOutliveARestartAndNotGiveBack(t *testing.T) {
	w := newWorld()
	dir := t.TempDir()
	c, ck := open(t, w, dir)
	c.Warm = 5 * time.Minute
	ran(t, c, ck, provisioner.Fleet{{Type: "c7a.4xlarge", Count: 2}}, time.Minute)
	c.Close()
	sizeIs(t, w, "c7a", 2)
	again := &Cloud{Scaler: w, Runner: w, Dir: dir, Types: priced, Now: ck.now, Warm: c.Warm,
		Poll: time.Millisecond, Retry: time.Millisecond, Drain: 200 * time.Millisecond}
	if err := again.Open(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(again.Close)
	if s, _ := again.Strays(context.Background()); len(s) != 0 {
		t.Errorf("warm nodes are held, not strays: %+v", s)
	}
	if len(again.Offers()) != 3 {
		t.Errorf("still offered after a restart: %+v", again.Offers())
	}
	if n, err := again.LetGoWarm(); n != 1 || err != nil {
		t.Fatalf("let go: %d %v", n, err)
	}
	if w.size["c7a"] != 0 {
		t.Errorf("given back: %v", w.size)
	}
	// And one whose time passed while no agent ran goes when one starts.
	ran(t, again, ck, provisioner.Fleet{{Type: "c7i.8xlarge", Count: 1}}, time.Minute)
	again.Close()
	ck.add(10 * time.Minute)
	third := &Cloud{Scaler: w, Runner: w, Dir: dir, Types: priced, Now: ck.now, Warm: c.Warm,
		Poll: time.Millisecond, Retry: time.Millisecond, Drain: 200 * time.Millisecond}
	if err := third.Open(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(third.Close)
	sizeIs(t, w, "c7i", 0)
}
