// Package fluxtest gives a test a real Flux instance of its own.
//
// Nothing here imitates Flux. Start runs `flux start --test-size=N`, which is
// N real brokers on this machine with a real scheduler, and the test talks to
// it the way anything else does: through the flux command line, at the
// instance's URI. Each test gets a fresh instance, so one test's jobs are
// never in another's queue, and the instance is shut down when the test ends.
//
// The tests are driven with what Flux itself offers. To see a job pending,
// scheduling is stopped (`flux queue stop`) and started again when the job
// should run; to see one running, it sleeps; to see one fail, it runs `false`.
//
// A machine with no `flux` on the PATH skips these tests. Where Flux is
// expected (CI in the base image, `make flux-test`), FLUXQ_REQUIRE_FLUX=1
// turns the skip into a failure, so they cannot be silently left out.
package fluxtest

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// Instance is a running Flux instance.
type Instance struct {
	URI string

	t testing.TB
}

// Job is one line of `flux jobs -a`.
type Job struct {
	ID     string // f58 form, as `flux job submit` printed it
	Name   string
	State  string // NEW, DEPEND, PRIORITY, SCHED, RUN, CLEANUP, INACTIVE
	Result string // COMPLETED, FAILED, CANCELED, TIMEOUT; empty until it is over
}

const (
	startTimeout = 60 * time.Second
	waitTimeout  = 60 * time.Second
	callTimeout  = 30 * time.Second
)

// Available reports whether there is a flux to start, skipping the test (or
// failing it, under FLUXQ_REQUIRE_FLUX) when there is not.
func Available(t testing.TB) {
	t.Helper()
	if _, err := exec.LookPath("flux"); err != nil {
		if os.Getenv("FLUXQ_REQUIRE_FLUX") != "" {
			t.Fatalf("FLUXQ_REQUIRE_FLUX is set and there is no flux on the PATH: %v", err)
		}
		t.Skip("no flux on the PATH: this test needs a real Flux instance (see `make flux-test`)")
	}
}

// Start brings up a Flux instance of the given number of nodes for this test.
func Start(t testing.TB, nodes int) *Instance { return StartQueues(t, nodes) }

// StartQueues brings up an instance configured with the named queues, as a
// site with queues is (the first is the default for a job that names none).
// With no names the instance has the single anonymous queue.
func StartQueues(t testing.TB, nodes int, queues ...string) *Instance {
	t.Helper()
	var conf strings.Builder
	if len(queues) > 0 {
		for _, q := range queues {
			fmt.Fprintf(&conf, "[queues.%s]\n", q)
		}
		fmt.Fprintf(&conf, "[policy.jobspec.defaults.system]\nqueue = %q\n", queues[0])
	}
	i := start(t, nodes, conf.String())
	if len(queues) > 0 {
		i.Release() // named queues begin stopped
	}
	return i
}

// StartProlog brings up an instance that runs the command before each job's
// program, as a site's prolog does: the job has its nodes, and Flux calls it
// running, but its program is not started until the command ends, and is
// never started if the command fails.
func StartProlog(t testing.TB, nodes int, command ...string) *Instance {
	t.Helper()
	quoted := make([]string, len(command))
	for k, c := range command {
		quoted[k] = fmt.Sprintf("%q", c)
	}
	return start(t, nodes, "[job-manager]\nplugins = [ { load = \"perilog.so\" } ]\n[job-manager.prolog]\ncommand = ["+strings.Join(quoted, ", ")+"]\n")
}

// start brings up an instance with the configuration given (TOML; "" for none).
func start(t testing.TB, nodes int, conf string) *Instance {
	t.Helper()
	Available(t)
	dir := t.TempDir()
	uriFile := filepath.Join(dir, "uri")
	args := []string{"start", fmt.Sprintf("--test-size=%d", nodes)}
	if conf != "" {
		confFile := filepath.Join(dir, "conf.toml")
		if err := os.WriteFile(confFile, []byte(conf), 0o644); err != nil {
			t.Fatal(err)
		}
		args = append(args, "--config-path="+confFile)
	}
	// The instance lives as long as its first program. That program writes
	// down where the instance is and then waits to be shut down.
	cmd := exec.Command("flux", append(args,
		"sh", "-c", `echo "$FLUX_URI" > "$1"; exec sleep 86400`, "sh", uriFile)...)
	cmd.Env = without(os.Environ(), "FLUX_URI") // a new instance, not a child of one we may be inside
	cmd.Dir = dir
	var log bytes.Buffer
	cmd.Stdout, cmd.Stderr = &log, &log
	if err := cmd.Start(); err != nil {
		t.Fatalf("flux start: %v", err)
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()

	i := &Instance{t: t}
	deadline := time.Now().Add(startTimeout)
	for i.URI == "" {
		if blob, err := os.ReadFile(uriFile); err == nil && bytes.HasSuffix(blob, []byte("\n")) {
			i.URI = strings.TrimSpace(string(blob))
			break
		}
		select {
		case err := <-done:
			t.Fatalf("flux start exited before the instance was up: %v\n%s", err, log.String())
		default:
		}
		if time.Now().After(deadline) {
			_ = cmd.Process.Kill()
			t.Fatalf("the Flux instance was not up after %s\n%s", startTimeout, log.String())
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Cleanup(func() {
		// Ask it to stop, as an administrator would; kill it only if it will not.
		_, _ = i.try("shutdown", "--quiet")
		select {
		case <-done:
		case <-time.After(30 * time.Second):
			_ = cmd.Process.Kill()
			<-done
		}
	})
	return i
}

// At is a handle on an instance that something else started: an allocation's
// own instance, found by its URI.
func At(t testing.TB, uri string) *Instance { return &Instance{URI: uri, t: t} }

func without(env []string, name string) []string {
	out := env[:0:0]
	for _, kv := range env {
		if !strings.HasPrefix(kv, name+"=") {
			out = append(out, kv)
		}
	}
	return out
}

func (i *Instance) try(args ...string) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), callTimeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, "flux", args...)
	cmd.Env = append(without(os.Environ(), "FLUX_URI"), "FLUX_URI="+i.URI)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		return "", fmt.Errorf("flux %s: %v: %s", strings.Join(args, " "), err, strings.TrimSpace(stderr.String()))
	}
	return strings.TrimSpace(string(out)), nil
}

// Flux runs `flux <args>` against the instance and returns what it printed.
func (i *Instance) Flux(args ...string) string {
	i.t.Helper()
	out, err := i.try(args...)
	if err != nil {
		i.t.Fatal(err)
	}
	return out
}

// Hold stops scheduling: jobs submitted from now on stay pending.
func (i *Instance) Hold() { i.t.Helper(); i.Flux("queue", "stop", "--all") }

// Release starts scheduling again: pending jobs run.
func (i *Instance) Release() { i.t.Helper(); i.Flux("queue", "start", "--all") }

// Jobs lists every job the instance has seen, oldest first.
func (i *Instance) Jobs() []Job {
	i.t.Helper()
	out := i.Flux("jobs", "-a", "--no-header", "--sort=t_submit", "--format={id.f58}|{name}|{state}|{result}")
	var jobs []Job
	for _, line := range strings.Split(out, "\n") {
		f := strings.Split(strings.TrimSpace(line), "|")
		if len(f) != 4 {
			continue
		}
		jobs = append(jobs, Job{ID: f[0], Name: f[1], State: f[2], Result: f[3]})
	}
	return jobs
}

// Count is how many jobs the instance has been given. Flux's job listing
// trails submission by a moment, so the count is read until it stops changing.
func (i *Instance) Count() int {
	i.t.Helper()
	n := len(i.Jobs())
	for same := 0; same < 3; {
		time.Sleep(50 * time.Millisecond)
		if m := len(i.Jobs()); m == n {
			same++
		} else {
			n, same = m, 0
		}
	}
	return n
}

// until polls until ok returns true, failing the test with what() if it never does.
func (i *Instance) until(what func() string, ok func() bool) {
	i.t.Helper()
	deadline := time.Now().Add(waitTimeout)
	for !ok() {
		if time.Now().After(deadline) {
			i.t.Fatalf("after %s: %s", waitTimeout, what())
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// WaitCount waits until the instance has been given at least n jobs and
// returns them.
func (i *Instance) WaitCount(n int) []Job {
	i.t.Helper()
	var jobs []Job
	i.until(func() string { return fmt.Sprintf("flux has %d jobs, want %d: %+v", len(jobs), n, jobs) },
		func() bool { jobs = i.Jobs(); return len(jobs) >= n })
	return jobs
}

// Job is one job's current line.
func (i *Instance) Job(id string) (Job, bool) {
	i.t.Helper()
	for _, j := range i.Jobs() {
		if j.ID == id {
			return j, true
		}
	}
	return Job{}, false
}

// WaitState waits until the job is in one of the given states (RUN, SCHED, ...).
// A job found in RUN is waited on until its program has started as well:
// Flux calls a job running once it has its nodes, a moment (or, with a
// prolog, much longer) before that. InProlog waits for a job that has not.
func (i *Instance) WaitState(id string, states ...string) Job {
	i.t.Helper()
	j := i.waitState(id, states...)
	if j.State == "RUN" {
		_, _ = i.try("job", "wait-event", "--timeout=30", id, "start") // it may be over already
	}
	return j
}

// InProlog waits until the job has its nodes and its program has not been
// started: the instance's prolog (StartProlog) is running for it.
func (i *Instance) InProlog(id string) {
	i.t.Helper()
	i.waitState(id, "RUN")
	if _, err := i.try("job", "wait-event", "--timeout=30", id, "prolog-start"); err != nil {
		i.t.Fatalf("job %s: no prolog started for it: %v", id, err)
	}
}

func (i *Instance) waitState(id string, states ...string) Job {
	i.t.Helper()
	var j Job
	i.until(func() string { return fmt.Sprintf("job %s is %+v, want state %v", id, j, states) },
		func() bool {
			j, _ = i.Job(id)
			for _, s := range states {
				if j.State == s {
					return true
				}
			}
			return false
		})
	return j
}

// WaitResult waits until the job is over and returns how it ended.
func (i *Instance) WaitResult(id string) string {
	i.t.Helper()
	return i.WaitState(id, "INACTIVE").Result
}

// Jobspec is the jobspec Flux holds for a job: what was really submitted.
func (i *Instance) Jobspec(id string) []byte {
	i.t.Helper()
	return []byte(i.Flux("job", "info", id, "jobspec"))
}

// Output is what the job wrote; it waits for the job to end.
func (i *Instance) Output(id string) string {
	i.t.Helper()
	out, err := i.try("job", "attach", id)
	if err != nil && out == "" {
		// attach exits non-zero for a failed job; its output is still wanted
		i.t.Logf("%v", err)
	}
	return out
}

// Nodes is how many nodes the instance has.
func (i *Instance) Nodes() int {
	i.t.Helper()
	var n int
	if _, err := fmt.Sscan(i.Flux("resource", "list", "-n", "-s", "all", "-o", "{nnodes}"), &n); err != nil {
		i.t.Fatalf("flux resource list: %v", err)
	}
	return n
}

// WaitFor waits until the instance's jobs satisfy ok, and returns them.
func (i *Instance) WaitFor(what string, ok func([]Job) bool) []Job {
	i.t.Helper()
	var jobs []Job
	i.until(func() string { return fmt.Sprintf("waiting for %s; flux has %+v", what, jobs) },
		func() bool { jobs = i.Jobs(); return ok(jobs) })
	return jobs
}
