package siteagent

// The Flux backend, against Flux. Every test here starts a real Flux instance
// (internal/fluxtest) and checks what the backend did by asking that instance.

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/converged-computing/fluxq/internal/fluxtest"
	"github.com/converged-computing/fluxq/pkg/protocol"
)

// fluxJob is a one-node jobspec running cmd for at most duration seconds.
func fluxJob(t *testing.T, duration int, cmd ...string) []byte {
	t.Helper()
	raw, err := json.Marshal(map[string]any{
		"version": 1,
		"resources": []any{map[string]any{"type": "node", "count": 1, "with": []any{
			map[string]any{"type": "slot", "count": 1, "label": "task", "with": []any{
				map[string]any{"type": "core", "count": 1}}}}}},
		"tasks":      []any{map[string]any{"command": cmd, "slot": "task", "count": map[string]int{"per_slot": 1}}},
		"attributes": map[string]any{"system": map[string]any{"duration": duration, "job": map[string]string{"name": "t"}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func realFlux(t *testing.T, nodes int) (Flux, *fluxtest.Instance) {
	t.Helper()
	inst := fluxtest.Start(t, nodes)
	return Flux{URI: inst.URI, Timeout: 30 * time.Second}, inst
}

func TestFluxBackendRunsJobs(t *testing.T) {
	f, inst := realFlux(t, 4)
	if f.Name() != "flux" {
		t.Errorf("name: %q", f.Name())
	}
	g, err := f.Resources("hazel")
	if err != nil {
		t.Fatal(err)
	}
	if n := len(g.VerticesOfTypeExported("node")); n != 4 {
		t.Errorf("the instance has 4 nodes, the graph has %d", n)
	}

	// The job reaches flux as a jobspec on stdin. Nothing in it is ever on a
	// command line where a shell could read it as something else: the
	// argument below is printed, not run.
	marker := filepath.Join(t.TempDir(), "ran")
	arg := "$HOME; touch " + marker + " `id` && echo no"
	id, err := f.Submit(fluxJob(t, 60, "echo", arg))
	if err != nil {
		t.Fatal(err)
	}
	if got := inst.Output(id); got != arg {
		t.Errorf("the job printed %q, want its argument untouched: %q", got, arg)
	}
	if _, err := os.Stat(marker); err == nil {
		t.Error("an argument of the job was run as a command")
	}
	var held struct {
		Tasks []struct{ Command []string }
	}
	if err := json.Unmarshal(inst.Jobspec(id), &held); err != nil || len(held.Tasks) != 1 || held.Tasks[0].Command[1] != arg {
		t.Errorf("the jobspec flux holds is not the one submitted: %s", inst.Jobspec(id))
	}
	if res := inst.WaitResult(id); res != "COMPLETED" {
		t.Fatalf("the job ended %s", res)
	}
	if st, err := f.Status(id); err != nil || st.State != protocol.WorkCompleted || !st.Over() || st.Exit == nil || st.Exit.Code != 0 {
		t.Fatalf("status of a finished job: %+v %v", st, err)
	}
	// Cancelling a job that is already over is not a failure.
	if err := f.Cancel(id); err != nil {
		t.Errorf("cancelling a finished job must succeed: %v", err)
	}

	// Pending, running, cancelled: each as flux reports it.
	inst.Hold()
	id, err = f.Submit(fluxJob(t, 300, "sleep", "300"))
	if err != nil {
		t.Fatal(err)
	}
	inst.WaitState(id, "SCHED")
	if st, err := f.Status(id); err != nil || st.State != protocol.WorkPending || st.Over() {
		t.Fatalf("status of a job waiting for resources: %+v %v", st, err)
	}
	inst.Release()
	inst.WaitState(id, "RUN")
	if st, err := f.Status(id); err != nil || st.State != protocol.WorkRunning || st.Over() {
		t.Fatalf("status of a running job: %+v %v", st, err)
	}
	if err := f.Cancel(id); err != nil {
		t.Fatal(err)
	}
	if res := inst.WaitResult(id); res != "CANCELED" {
		t.Fatalf("the cancelled job ended %s", res)
	}
	if st, err := f.Status(id); err != nil || st.State != protocol.WorkCancelled || !st.Over() {
		t.Fatalf("status of a cancelled job: %+v %v", st, err)
	}

	// A job that fails carries its exit code; one that runs out of time says so.
	failed, err := f.Submit(fluxJob(t, 60, "sh", "-c", "exit 3"))
	if err != nil {
		t.Fatal(err)
	}
	late, err := f.Submit(fluxJob(t, 1, "sleep", "300"))
	if err != nil {
		t.Fatal(err)
	}
	inst.WaitResult(failed)
	if st, err := f.Status(failed); err != nil || st.State != protocol.WorkFailed || st.Exit == nil || st.Exit.Code != 3 {
		t.Fatalf("status of a failed job: %+v %v", st, err)
	}
	if res := inst.WaitResult(late); res != "TIMEOUT" {
		t.Fatalf("the job with one second to run ended %s", res)
	}
	if st, err := f.Status(late); err != nil || st.State != protocol.WorkFailed || st.Detail != "walltime exceeded" {
		t.Fatalf("status of a job that ran out of time: %+v %v", st, err)
	}
	if n := inst.Count(); n != 4 {
		t.Errorf("four jobs were submitted, flux has %d", n)
	}
}

func TestFluxBackendReportsWhatFluxSays(t *testing.T) {
	f, inst := realFlux(t, 1)

	// A refused submit carries flux's own words.
	if _, err := f.Submit([]byte(`{}`)); err == nil || !strings.Contains(err.Error(), "Missing key") {
		t.Errorf("flux refuses an empty jobspec, and the error must carry its words: %v", err)
	}
	if _, err := f.Submit([]byte(`not a jobspec`)); err == nil {
		t.Error("a submit flux refused must be an error")
	}
	if n := inst.Count(); n != 0 {
		t.Errorf("refused jobs are in the queue: %d", n)
	}
	if _, err := f.Status("ƒzzzzzzz"); err == nil {
		t.Error("the status of a job flux does not know must be an error")
	}
	if err := f.Cancel("ƒzzzzzzz"); err == nil {
		t.Error("cancelling a job flux does not know must be an error")
	}
	if _, err := f.Within("ƒzzzzzzz"); err == nil {
		t.Error("an allocation flux does not know has no instance")
	}
	if _, err := f.Allocation("ƒzzzzzzz"); err == nil {
		t.Error("an allocation flux does not know has no status")
	}

	// No flux at all, an instance that is not there, and a flux too slow for
	// the time it is given.
	if _, err := (Flux{Bin: filepath.Join(t.TempDir(), "missing")}).Resources("hazel"); err == nil {
		t.Error("a missing flux binary must be an error")
	}
	if _, err := (Flux{URI: "local://" + filepath.Join(t.TempDir(), "nothing-here")}).Resources("hazel"); err == nil {
		t.Error("an instance that cannot be reached must be an error")
	}
	started := time.Now()
	if _, err := (Flux{URI: inst.URI, Timeout: time.Nanosecond}).Resources("hazel"); err == nil {
		t.Error("a command that outlives its timeout must be an error")
	}
	if time.Since(started) > 10*time.Second {
		t.Error("a command was not cut off at its timeout")
	}
}

// An allocation is a batch job holding nodes, with a Flux instance of its own
// running on them.
func TestFluxAllocations(t *testing.T) {
	f, inst := realFlux(t, 4)

	inst.Hold()
	native, err := f.Allocate(AllocRequest{Name: "a1", Nodes: 2, Walltime: 2 * time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	inst.WaitState(native, "SCHED")
	if st, err := f.Allocation(native); err != nil || st.State != protocol.AllocPending {
		t.Fatalf("an allocation the site has not started: %+v %v", st, err)
	}
	// What flux was asked for is the request: two nodes, two hours, the name.
	var spec struct {
		Resources []struct {
			Type  string
			Count int
		}
		Attributes struct {
			System struct {
				Duration float64
				Job      struct{ Name string }
			}
		}
	}
	if err := json.Unmarshal(inst.Jobspec(native), &spec); err != nil {
		t.Fatal(err)
	}
	if len(spec.Resources) != 1 || spec.Resources[0].Type != "node" || spec.Resources[0].Count != 2 ||
		spec.Attributes.System.Duration != 7200 || spec.Attributes.System.Job.Name != "fluxq-a1" {
		t.Errorf("the batch job is not what was asked for: %s", inst.Jobspec(native))
	}

	inst.Release()
	inst.WaitState(native, "RUN")
	st, err := f.Allocation(native)
	if err != nil || st.State != protocol.AllocActive {
		t.Fatalf("a running allocation: %+v %v", st, err)
	}
	if left := time.Until(st.ExpiresAt); left < 110*time.Minute || left > 121*time.Minute {
		t.Errorf("a two hour allocation expires in %s", left)
	}

	// The allocation's instance is on this host, so it is reached by its
	// local socket; a job sent into it is in that instance and not the site's.
	in := within(t, f, native)
	inner, ok := in.(Flux)
	if !ok || !strings.HasPrefix(inner.URI, "local://") || inner.URI == f.URI {
		t.Fatalf("the allocation's instance: %+v", in)
	}
	g, err := in.Resources("hazel.a1")
	if err != nil {
		t.Fatal(err)
	}
	if n := len(g.VerticesOfTypeExported("node")); n != 2 {
		t.Errorf("the allocation has 2 nodes, its graph has %d", n)
	}
	id, err := in.Submit(fluxJob(t, 60, "hostname"))
	if err != nil {
		t.Fatal(err)
	}
	inside := fluxtest.At(t, inner.URI)
	if res := inside.WaitResult(id); res != "COMPLETED" {
		t.Fatalf("the job in the allocation ended %s", res)
	}
	if n := inst.Count(); n != 1 {
		t.Errorf("the site's own queue should hold only the allocation, it holds %d jobs", n)
	}

	// Releasing an allocation ends its batch job.
	if err := f.Release(native); err != nil {
		t.Fatal(err)
	}
	if res := inst.WaitResult(native); res != "CANCELED" {
		t.Fatalf("the released allocation ended %s", res)
	}
	if st, err := f.Allocation(native); err != nil || st.State != "" {
		t.Fatalf("an allocation that is over: %+v %v", st, err)
	}
}

// within waits for a running allocation's own instance to answer: the batch
// job is running a moment before the instance inside it is up.
func within(t *testing.T, f Flux, native string) Backend {
	t.Helper()
	deadline := time.Now().Add(60 * time.Second)
	for {
		in, err := f.Within(native)
		if err == nil {
			if _, err = in.Resources("probe"); err == nil {
				return in
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("the allocation's instance never answered: %v", err)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// ---- allocations kept in an agent directory ----

func TestAllocationRecords(t *testing.T) {
	f, inst := realFlux(t, 4)
	dir := t.TempDir()
	now := time.Now()

	if list, err := LoadAllocations(dir); err != nil || list != nil {
		t.Fatalf("a directory with no allocations: %v %v", list, err)
	}
	for name, req := range map[string]AllocRequest{
		"bad name":       {Name: "Not Valid", Nodes: 1, Walltime: time.Hour},
		"dotted name":    {Name: "a.b", Nodes: 1, Walltime: time.Hour},
		"no nodes":       {Name: "a1", Nodes: 0, Walltime: time.Hour},
		"short walltime": {Name: "a1", Nodes: 1, Walltime: time.Second},
	} {
		if _, err := NewAllocation(dir, f, req, now); err == nil {
			t.Errorf("%s: must be refused", name)
		}
	}
	if n := inst.Count(); n != 0 {
		t.Fatalf("a refused request must not reach the site; flux has %d jobs", n)
	}

	a, err := NewAllocation(dir, f, AllocRequest{Name: "a1", Nodes: 2, Walltime: time.Hour}, now)
	if err != nil || a.Native == "" || a.Nodes != 2 || a.WalltimeS != 3600 {
		t.Fatalf("new allocation: %+v %v", a, err)
	}
	inst.WaitState(a.Native, "RUN")
	if info, err := os.Stat(allocsPath(dir)); err != nil || info.Mode().Perm()&0o077 != 0 {
		t.Errorf("the allocation record must be private: %v %v", info.Mode().Perm(), err)
	}
	if _, err := NewAllocation(dir, f, AllocRequest{Name: "a1", Nodes: 1, Walltime: time.Hour}, now); err == nil {
		t.Error("a name in use must be refused")
	}
	// Once the site says it is over, the name is free again and the old
	// record is dropped.
	inst.Flux("cancel", a.Native)
	inst.WaitResult(a.Native)
	b, err := NewAllocation(dir, f, AllocRequest{Name: "a1", Nodes: 3, Walltime: time.Hour}, now)
	if err != nil {
		t.Fatalf("a name whose allocation is over must be reusable: %v", err)
	}
	list, err := LoadAllocations(dir)
	if err != nil || len(list) != 1 || list[0].Nodes != 3 || list[0].Native != b.Native {
		t.Fatalf("records after reuse: %+v %v", list, err)
	}

	if err := ReleaseAllocation(dir, f, "nope"); err == nil {
		t.Error("releasing an unknown allocation must be an error")
	}
	if err := ReleaseAllocation(dir, f, "a1"); err != nil {
		t.Fatal(err)
	}
	if res := inst.WaitResult(b.Native); res != "CANCELED" {
		t.Errorf("releasing the allocation should end its batch job; it ended %s", res)
	}
	if list, _ := LoadAllocations(dir); len(list) != 0 {
		t.Errorf("a released allocation must be forgotten: %+v", list)
	}

	if err := os.WriteFile(allocsPath(dir), []byte("{ not a list"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadAllocations(dir); err == nil {
		t.Error("a damaged record must be an error")
	}
	if _, err := NewAllocation(dir, f, AllocRequest{Name: "a2", Nodes: 1, Walltime: time.Hour}, now); err == nil {
		t.Error("a damaged record must stop a new allocation, not be overwritten")
	}
}

// A site with queues: the queue a job or an allocation names is the queue
// Flux puts it in, and a queue the site does not have is refused by Flux.
func TestFluxQueues(t *testing.T) {
	inst := fluxtest.StartQueues(t, 2, "pdebug", "pbatch")
	f := Flux{URI: inst.URI, Timeout: 30 * time.Second}
	queueOf := func(id string) string {
		t.Helper()
		return inst.Flux("jobs", "-a", "--no-header", "--format={queue}", id)
	}

	native, err := f.Allocate(AllocRequest{Name: "a1", Nodes: 1, Walltime: time.Hour, Queue: "pbatch"})
	if err != nil {
		t.Fatal(err)
	}
	inst.WaitState(native, "RUN")
	if q := queueOf(native); q != "pbatch" {
		t.Errorf("the allocation was asked for in pbatch and is in %q", q)
	}
	if _, err := f.Allocate(AllocRequest{Name: "a2", Nodes: 1, Walltime: time.Hour, Queue: "nope"}); err == nil || !strings.Contains(err.Error(), "nope") {
		t.Errorf("an allocation in a queue the site does not have must be refused in flux's words: %v", err)
	}
	if err := f.Release(native); err != nil {
		t.Fatal(err)
	}
	inst.WaitResult(native)

	// A job that names a queue: site policy must list it, and then Flux runs
	// the job there. The jobspec is the one the user signed, so the queue is
	// read by policy and by Flux from the same bytes.
	var doc map[string]any
	_ = json.Unmarshal(fluxJob(t, 60, "hostname"), &doc)
	doc["attributes"].(map[string]any)["system"].(map[string]any)["queue"] = "pbatch"
	signed, _ := json.Marshal(doc)

	policy := DefaultPolicy("ed25519:x")
	if err := policy.Check(signed, 0); err == nil {
		t.Fatal("a queue the site policy does not list must be refused")
	}
	policy.Queues = []string{"pbatch"}
	if err := policy.Check(signed, 0); err != nil {
		t.Fatalf("a listed queue: %v", err)
	}
	rendered, err := RenderFlux(signed, "job-1", 1)
	if err != nil {
		t.Fatal(err)
	}
	id, err := f.Submit(rendered)
	if err != nil {
		t.Fatal(err)
	}
	if res := inst.WaitResult(id); res != "COMPLETED" || queueOf(id) != "pbatch" {
		t.Errorf("the job ended %s in queue %q, want COMPLETED in pbatch", res, queueOf(id))
	}
	// One that names no queue goes to the site's default.
	id, err = f.Submit(fluxJob(t, 60, "hostname"))
	if err != nil {
		t.Fatal(err)
	}
	if res := inst.WaitResult(id); res != "COMPLETED" || queueOf(id) != "pdebug" {
		t.Errorf("the job ended %s in queue %q, want COMPLETED in the default queue", res, queueOf(id))
	}
}

// What the backend reads of the queue, from a real instance holding real
// jobs that the agent did not submit: other users' work, as far as it knows.
func TestFluxQueueAndTheWaitItImplies(t *testing.T) {
	f, inst := realFlux(t, 4)
	q, err := f.Queue()
	if err != nil {
		t.Fatal(err)
	}
	if q.Nodes != 4 || q.Free != 4 || len(q.Jobs) != 0 {
		t.Fatalf("an idle 4-node instance: %+v", q)
	}
	for _, b := range WaitBuckets(q) {
		if b.EstWaitS != 0 {
			t.Fatalf("an idle instance reported a wait: %+v", b)
		}
	}

	// One job holds every node for up to five minutes; behind it wait a
	// two-node job with a two-minute limit and one that asks for cores only
	// and has no limit at all.
	running := inst.Flux("submit", "-N4", "-t", "5m", "sleep", "300")
	inst.WaitState(running, "RUN")
	inst.Flux("submit", "-N2", "-t", "2m", "hostname")
	inst.Flux("submit", "-n1", "hostname")
	inst.WaitFor("three jobs to be listed", func(jobs []fluxtest.Job) bool { return len(jobs) == 3 })

	q, err = f.Queue()
	if err != nil {
		t.Fatal(err)
	}
	if q.Nodes != 4 || q.Free != 0 || len(q.Jobs) != 3 {
		t.Fatalf("a full instance with two jobs waiting: %+v", q)
	}
	run, two, cores := q.Jobs[0], q.Jobs[1], q.Jobs[2]
	if !run.Running || run.Nodes != 4 || run.Seconds < 240 || run.Seconds > 300 {
		t.Errorf("the running job: %+v", run)
	}
	if two.Running || two.Nodes != 2 || two.Seconds != 120 {
		t.Errorf("the waiting two-node job: %+v", two)
	}
	if cores.Running || cores.Nodes != 1 || cores.Seconds != 0 {
		t.Errorf("the waiting job with cores only and no limit: %+v", cores)
	}
	// A one-node job submitted now starts when the running job ends, beside
	// the two waiting; all four nodes are not free again until the two-node
	// job's limit has passed too.
	waits := map[int]int{}
	for _, b := range WaitBuckets(q) {
		waits[b.Nodes] = b.EstWaitS
	}
	if w := waits[1]; w < 240 || w > 300 {
		t.Errorf("wait for one node: %ds, want the running job's time left", w)
	}
	if w := waits[4]; w < waits[1]+120 {
		t.Errorf("wait for four nodes: %ds, want at least 120s more than one node's %ds", w, waits[1])
	}
	inst.Flux("cancel", "--all")
}

// The site's own choice of queue, on real Flux: a job that names no queue is
// put in the one the site chose and not the scheduler's default, and a job
// that names one keeps it.
func TestFluxPutsAJobInTheQueueTheSiteChose(t *testing.T) {
	inst := fluxtest.StartQueues(t, 2, "pbatch", "pdebug") // pbatch is Flux's default
	f := Flux{URI: inst.URI, Timeout: 30 * time.Second}
	submit := func(signed []byte, work string) string {
		t.Helper()
		spec, err := withSiteDefaults(signed, "pdebug", "")
		if err != nil {
			t.Fatal(err)
		}
		native, err := f.Render(spec, work, 1)
		if err != nil {
			t.Fatal(err)
		}
		id, err := f.Submit(native)
		if err != nil {
			t.Fatal(err)
		}
		inst.WaitResult(id)
		return inst.Flux("jobs", "-a", "--no-header", "--format={queue}", id)
	}
	plain := fluxJob(t, 60, "hostname")
	if q := submit(plain, "w1"); q != "pdebug" {
		t.Errorf("a job that names no queue went to %q, not the queue the site chose", q)
	}
	var doc map[string]any
	_ = json.Unmarshal(plain, &doc)
	doc["attributes"].(map[string]any)["system"].(map[string]any)["queue"] = "pbatch"
	named, _ := json.Marshal(doc)
	if q := submit(named, "w2"); q != "pbatch" {
		t.Errorf("a job that names pbatch went to %q", q)
	}
}
