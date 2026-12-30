package siteagent

// The Slurm backend, against Slurm. These tests use the Slurm this machine's
// commands reach, and are skipped where there is none; FLUXQ_REQUIRE_SLURM=1
// turns the skip into a failure (`make slurm-test`). They submit short jobs
// of one node to the default partition and cancel what they leave.

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/converged-computing/fluxq/pkg/protocol"
)

func realSlurm(t *testing.T) Slurm {
	t.Helper()
	why := ""
	if _, err := exec.LookPath("sbatch"); err != nil {
		why = "there is no sbatch here"
	} else if err := exec.Command("sinfo", "--noheader").Run(); err != nil {
		why = "sinfo does not answer: " + err.Error()
	}
	if why != "" {
		if os.Getenv("FLUXQ_REQUIRE_SLURM") != "" {
			t.Fatalf("FLUXQ_REQUIRE_SLURM is set and %s", why)
		}
		t.Skip(why)
	}
	// Slurm writes a job's output to slurm-<id>.out where sbatch was run.
	t.Chdir(t.TempDir())
	return Slurm{StepDir: t.TempDir()}
}

// slurmSpec is a one-node jobspec of one task on so many cores.
func slurmSpec(t *testing.T, cores, duration int, cmd ...string) []byte {
	t.Helper()
	raw, err := json.Marshal(map[string]any{
		"version": 1,
		"resources": []any{map[string]any{"type": "node", "count": 1, "with": []any{
			map[string]any{"type": "slot", "count": 1, "label": "task", "with": []any{
				map[string]any{"type": "core", "count": cores}}}}}},
		"tasks":      []any{map[string]any{"command": cmd, "slot": "task", "count": map[string]int{"per_slot": 1}}},
		"attributes": map[string]any{"system": map[string]any{"duration": duration, "cwd": os.TempDir()}},
	})
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

// slurmStart renders and submits, and cancels at the end of the test.
func slurmStart(t *testing.T, be Backend, work string, spec []byte) string {
	t.Helper()
	native, err := be.Render(spec, work, 1)
	if err != nil {
		t.Fatal(err)
	}
	id, err := be.Submit(native)
	if err != nil {
		t.Fatalf("submit %s: %v\n%s", work, err, native)
	}
	t.Cleanup(func() { _ = be.Cancel(id) })
	return id
}

func slurmUntil(t *testing.T, be Backend, id string, states ...string) JobStatus {
	t.Helper()
	var last JobStatus
	for deadline := time.Now().Add(90 * time.Second); time.Now().Before(deadline); time.Sleep(300 * time.Millisecond) {
		st, err := be.Status(id)
		if err != nil {
			t.Fatalf("status of %s: %v", id, err)
		}
		last = st
		for _, want := range states {
			if st.State == want {
				return st
			}
		}
	}
	t.Fatalf("%s never reached %v; last %+v", id, states, last)
	return last
}

func TestSlurmBackendRunsJobs(t *testing.T) {
	s := realSlurm(t)
	g, err := s.Resources("hazel")
	if err != nil {
		t.Fatal(err)
	}
	if n := len(g.VerticesOfTypeExported("node")); n < 1 {
		t.Fatalf("no nodes in the graph")
	}
	// The command is quoted into the script: the argument is written to the
	// file as it is, and nothing in it runs.
	dir := t.TempDir()
	arg := "$HOME; touch " + filepath.Join(dir, "ran") + " `id` && echo no"
	ok := slurmStart(t, s, "ok", slurmSpec(t, 1, 60, "sh", "-c", `printf %s "$1" > "$2"`, "sh", arg, filepath.Join(dir, "out")))
	if st := slurmUntil(t, s, ok, protocol.WorkCompleted, protocol.WorkFailed); st.State != protocol.WorkCompleted || st.Exit == nil || st.Exit.Code != 0 {
		t.Fatalf("a job that exits 0: %+v", st)
	}
	if got, _ := os.ReadFile(filepath.Join(dir, "out")); string(got) != arg {
		t.Errorf("the argument arrived as %q", got)
	}
	if _, err := os.Stat(filepath.Join(dir, "ran")); err == nil {
		t.Error("text in an argument was run")
	}
	bad := slurmStart(t, s, "bad", slurmSpec(t, 1, 60, "sh", "-c", "exit 7"))
	if st := slurmUntil(t, s, bad, protocol.WorkCompleted, protocol.WorkFailed); st.State != protocol.WorkFailed || st.Exit == nil || st.Exit.Code != 7 {
		t.Errorf("a job that exits 7: %+v", st)
	}
	long := slurmStart(t, s, "long", slurmSpec(t, 1, 120, "sleep", "100"))
	slurmUntil(t, s, long, protocol.WorkRunning)
	q, err := s.Queue()
	if err != nil || q.Nodes < 1 || len(q.Jobs) < 1 || !q.Jobs[0].Running || q.Jobs[0].Seconds <= 0 {
		t.Errorf("the queue with a job running: %+v %v", q, err)
	}
	if err := s.Cancel(long); err != nil {
		t.Fatal(err)
	}
	slurmUntil(t, s, long, protocol.WorkCancelled)
}

func TestSlurmAllocationRunsSteps(t *testing.T) {
	s := realSlurm(t)
	id, err := s.Allocate(AllocRequest{Name: "t", Nodes: 1, Walltime: 5 * time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Release(id) })
	var st AllocStatus
	for deadline := time.Now().Add(60 * time.Second); time.Now().Before(deadline); time.Sleep(300 * time.Millisecond) {
		if st, err = s.Allocation(id); err != nil {
			t.Fatal(err)
		} else if st.State == protocol.AllocActive {
			break
		}
	}
	if st.State != protocol.AllocActive {
		t.Fatalf("the allocation did not start: %+v", st)
	}
	if left := time.Until(st.ExpiresAt); left < 3*time.Minute || left > 6*time.Minute {
		t.Errorf("a five-minute allocation ends in %s", left)
	}
	in, err := s.Within(id)
	if err != nil {
		t.Fatal(err)
	}
	g, err := in.Resources("hazel-t")
	if err != nil {
		t.Fatal(err)
	}
	if n := len(g.VerticesOfTypeExported("node")); n != 1 {
		t.Errorf("an allocation of one node has %d in its graph", n)
	}
	cores := len(g.VerticesOfTypeExported("core"))
	if cores < 1 {
		t.Fatal("no cores in the allocation's graph")
	}

	// A step runs in the job, not beside it.
	out := filepath.Join(t.TempDir(), "job")
	ok := slurmStart(t, in, "ok", slurmSpec(t, 1, 60, "sh", "-c", `echo $SLURM_JOB_ID > "$1"`, "sh", out))
	if st := slurmUntil(t, in, ok, protocol.WorkCompleted, protocol.WorkFailed); st.State != protocol.WorkCompleted {
		t.Fatalf("a step that exits 0: %+v", st)
	}
	if got, _ := os.ReadFile(out); strings.TrimSpace(string(got)) != id {
		t.Errorf("the step ran in job %q, the allocation is %s", got, id)
	}
	bad := slurmStart(t, in, "bad", slurmSpec(t, 1, 60, "sh", "-c", "exit 3"))
	if st := slurmUntil(t, in, bad, protocol.WorkCompleted, protocol.WorkFailed); st.State != protocol.WorkFailed || st.Exit == nil || st.Exit.Code != 3 {
		t.Errorf("a step that exits 3: %+v", st)
	}

	// Two steps that each want every core: the second waits for the first,
	// and starts when the first is cancelled.
	first := slurmStart(t, in, "first", slurmSpec(t, cores, 120, "sleep", "100"))
	slurmUntil(t, in, first, protocol.WorkRunning)
	second := slurmStart(t, in, "second", slurmSpec(t, cores, 120, "sleep", "100"))
	time.Sleep(3 * time.Second)
	if st, _ := in.Status(second); st.State != protocol.WorkPending {
		t.Errorf("a step with no cores to run on: %+v", st)
	}
	if err := in.Cancel(first); err != nil {
		t.Fatal(err)
	}
	slurmUntil(t, in, first, protocol.WorkCancelled)
	slurmUntil(t, in, second, protocol.WorkRunning)

	// A step is not started twice, and one never started is not known.
	native, _ := in.Render(slurmSpec(t, cores, 120, "sleep", "100"), "second", 1)
	if again, err := in.Submit(native); err != nil || again != second {
		t.Errorf("submitting a step again: %q %v", again, err)
	}
	if _, err := in.Status("fluxq-nobody.1"); err == nil {
		t.Error("a step that was never started has no status")
	}

	// The allocation ends, and what ran in it ends with it.
	if err := s.Release(id); err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(60 * time.Second); time.Now().Before(deadline); time.Sleep(300 * time.Millisecond) {
		if st, err = s.Allocation(id); err == nil && st.State == "" {
			break
		}
	}
	if st.State != "" {
		t.Errorf("a released allocation is still %+v", st)
	}
	slurmUntil(t, in, second, protocol.WorkFailed, protocol.WorkCancelled)
}
