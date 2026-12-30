package siteagent

// Allocations on a Slurm site.
//
// An allocation is a batch job that holds whole nodes and runs nothing. Work
// sent into it runs as a step of that job: `srun --jobid`, which needs only
// Slurm. Slurm has no command that starts a step and returns, so each step's
// srun is left running on the node the agent runs on, in a session of its
// own, and writes its exit code to a file when it ends. The agent can stop
// and start again without losing a step; a reboot of that node loses the
// steps it was running, and they are reported failed.
//
// A step that finds the job's cores in use waits for them, in the order the
// steps were started. That is all the scheduling there is inside a Slurm
// allocation, and the control plane, which knows what it has placed there,
// does not normally send more than fits.
//
// Run against a real Slurm on one node (slurm_real_test.go). CHECK ON A REAL
// CLUSTER: that the login node lets a process outlive the command that
// started it; that scontrol prints EndTime in the node's own time zone; and
// --exclusive on sbatch, which some sites forbid or charge differently.

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/converged-computing/fluxq/pkg/graph"
	"github.com/converged-computing/fluxq/pkg/protocol"
)

func (s Slurm) Allocate(req AllocRequest) (string, error) {
	args := []string{"--parsable", "--exclusive",
		"--nodes=" + strconv.Itoa(req.Nodes),
		"--time=" + strconv.Itoa(int((req.Walltime+time.Minute-1)/time.Minute)),
		"--job-name=fluxq-" + req.Name, "--output=/dev/null"}
	for _, opt := range [][2]string{{req.Queue, "--partition="}, {req.Bank, "--account="}} {
		if opt[0] == "" {
			continue
		}
		if !slurmWord.MatchString(opt[0]) {
			return "", fmt.Errorf("%q cannot be written as a Slurm option", protocol.Clean(opt[0], 40))
		}
		args = append(args, opt[1]+opt[0])
	}
	// The script holds the nodes until the time limit or scancel.
	out, err := s.run([]byte("#!/bin/sh\nexec sleep infinity\n"), "sbatch", args...)
	if err != nil {
		return "", err
	}
	id := strings.TrimSpace(strings.SplitN(strings.TrimSpace(string(out)), ";", 2)[0])
	if !slurmJobID.MatchString(id) {
		return "", fmt.Errorf("sbatch printed no job id: %q", protocol.Clean(string(out), 80))
	}
	return id, nil
}

// Allocation asks the controller only. A job it has forgotten ended more than
// MinJobAge ago, which for an allocation is all there is to know.
func (s Slurm) Allocation(native string) (AllocStatus, error) {
	if !slurmJobID.MatchString(native) {
		return AllocStatus{}, fmt.Errorf("not a Slurm job id: %q", protocol.Clean(native, 40))
	}
	out, err := s.run(nil, "scontrol", "show", "job", "--oneliner", native)
	if err != nil {
		if strings.Contains(err.Error(), "Invalid job id") {
			return AllocStatus{}, nil
		}
		return AllocStatus{}, err
	}
	f := slurmFields(string(out))
	st, err := slurmStatus(f["JobState"], "", "")
	if err != nil {
		return AllocStatus{}, err
	}
	switch st.State {
	case protocol.WorkPending:
		return AllocStatus{State: protocol.AllocPending}, nil
	case protocol.WorkRunning:
		if strings.EqualFold(f["JobState"], "COMPLETING") {
			return AllocStatus{}, nil
		}
		a := AllocStatus{State: protocol.AllocActive}
		if t, err := time.ParseInLocation("2006-01-02T15:04:05", f["EndTime"], time.Local); err == nil {
			a.ExpiresAt = t.UTC()
		}
		return a, nil
	}
	return AllocStatus{}, nil
}

func (s Slurm) Release(native string) error { return s.Cancel(native) }

// Within is the allocation as a place to run steps.
func (s Slurm) Within(native string) (Backend, error) {
	if !slurmJobID.MatchString(native) {
		return nil, fmt.Errorf("not a Slurm job id: %q", protocol.Clean(native, 40))
	}
	dir := s.StepDir
	if dir == "" {
		home, err := os.UserHomeDir()
		if err != nil {
			return nil, err
		}
		// Home is usually shared between login nodes, and a step's srun is a
		// process on one of them.
		host, _ := os.Hostname()
		dir = filepath.Join(home, ".fluxq", "steps", host)
	}
	dir = filepath.Join(dir, native)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	return slurmHeld{Slurm: s, job: native, dir: dir}, nil
}

// slurmHeld runs work as steps of one running job.
type slurmHeld struct {
	Slurm
	job, dir string
}

const stepMark = "# fluxq-step "

var slurmHosts = regexp.MustCompile(`^[A-Za-z0-9\[\],._-]+$`)

// stepKey names a step, in Slurm and in the step directory. validWork has
// already limited work to letters, digits, '.', '_' and '-'.
func stepKey(work string, attempt int) string { return fmt.Sprintf("fluxq-%s.%d", work, attempt) }

var stepKeyOK = regexp.MustCompile(`^fluxq-[A-Za-z0-9._-]+\.[0-9]+$`)

func (j slurmHeld) Resources(cluster string) (*graph.JGF, error) {
	out, err := j.run(nil, "scontrol", "show", "job", "--oneliner", j.job)
	if err != nil {
		return nil, err
	}
	list := slurmFields(string(out))["NodeList"]
	if !slurmHosts.MatchString(list) || list == "(null)" {
		return nil, fmt.Errorf("job %s has no nodes yet", j.job)
	}
	nodes, err := j.nodesOf(list)
	if err != nil {
		return nil, err
	}
	return slurmGraph(cluster, nodes)
}

func (j slurmHeld) Render(signed []byte, work string, attempt int) ([]byte, error) {
	return renderSlurm(signed, work, attempt, j.job)
}

func (j slurmHeld) file(key, ext string) string { return filepath.Join(j.dir, key+ext) }

// Submit starts the step's srun and returns. The id is the step's name.
func (j slurmHeld) Submit(native []byte) (string, error) {
	lines := bytes.SplitN(native, []byte("\n"), 3)
	if len(lines) < 3 || !bytes.HasPrefix(lines[1], []byte(stepMark)) {
		return "", errors.New("not a step script")
	}
	key := string(lines[1][len(stepMark):])
	if !stepKeyOK.MatchString(key) {
		return "", errors.New("not a step script")
	}
	if _, err := os.Stat(j.file(key, ".pid")); err == nil {
		return key, nil // already started; a second srun would run it twice
	}
	script := j.file(key, ".sh")
	if err := os.WriteFile(script, native, 0o700); err != nil {
		return "", err
	}
	// The exit code is written under another name and moved into place, so
	// it is never read half written. The paths are arguments, not text.
	cmd := exec.Command("/bin/sh", "-c", `/bin/sh "$1"; echo $? > "$2.tmp" && mv "$2.tmp" "$2"`,
		"fluxq-step", script, j.file(key, ".exit"))
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	if err := cmd.Start(); err != nil {
		return "", err
	}
	pid := cmd.Process.Pid
	go func() { _ = cmd.Wait() }()
	if err := os.WriteFile(j.file(key, ".pid"), []byte(strconv.Itoa(pid)), 0o600); err != nil {
		_ = syscall.Kill(-pid, syscall.SIGTERM)
		return "", err
	}
	return key, nil
}

func (j slurmHeld) pid(key string) (int, error) {
	raw, err := os.ReadFile(j.file(key, ".pid"))
	if err != nil {
		return 0, fmt.Errorf("no step %s in job %s", key, j.job)
	}
	pid, err := strconv.Atoi(strings.TrimSpace(string(raw)))
	if err != nil || pid < 2 {
		return 0, fmt.Errorf("step %s: bad record", key)
	}
	return pid, nil
}

func (j slurmHeld) exit(key string) (int, bool) {
	raw, err := os.ReadFile(j.file(key, ".exit"))
	if err != nil {
		return 0, false
	}
	code, err := strconv.Atoi(strings.TrimSpace(string(raw)))
	return code, err == nil
}

// steps lists the job's running steps: name -> "job.step".
func (j slurmHeld) steps() (map[string]string, error) {
	out, err := j.run(nil, "squeue", "--steps", "--noheader", "--jobs="+j.job, "--format=%i|%j")
	if err != nil {
		return nil, err
	}
	found := map[string]string{}
	for _, line := range strings.Split(string(out), "\n") {
		if id, name, ok := strings.Cut(strings.TrimSpace(line), "|"); ok {
			found[name] = id
		}
	}
	return found, nil
}

func (j slurmHeld) Status(key string) (JobStatus, error) {
	if !stepKeyOK.MatchString(key) {
		return JobStatus{}, fmt.Errorf("not a step: %q", protocol.Clean(key, 40))
	}
	pid, err := j.pid(key)
	if err != nil {
		return JobStatus{}, err
	}
	ended := func(code int) JobStatus {
		if _, err := os.Stat(j.file(key, ".cancelled")); err == nil {
			return JobStatus{State: protocol.WorkCancelled}
		}
		if code == 0 {
			return JobStatus{State: protocol.WorkCompleted, Exit: &protocol.Exit{Code: 0}}
		}
		return JobStatus{State: protocol.WorkFailed, Exit: &protocol.Exit{Code: code}}
	}
	if code, ok := j.exit(key); ok {
		return ended(code), nil
	}
	if syscall.Kill(pid, 0) != nil {
		if code, ok := j.exit(key); ok { // it ended between the two looks
			return ended(code), nil
		}
		if _, err := os.Stat(j.file(key, ".cancelled")); err == nil {
			return JobStatus{State: protocol.WorkCancelled}, nil // Cancel ends it before it can write one
		}
		return JobStatus{State: protocol.WorkFailed, Detail: "the step's srun is gone and left no exit code"}, nil
	}
	if steps, err := j.steps(); err == nil && steps[key] != "" {
		return JobStatus{State: protocol.WorkRunning}, nil
	}
	return JobStatus{State: protocol.WorkPending}, nil // waiting for cores in the job
}

// Cancel ends the step in Slurm if it has started, and its srun either way:
// one that is still waiting for cores has no step to cancel.
func (j slurmHeld) Cancel(key string) error {
	if !stepKeyOK.MatchString(key) {
		return fmt.Errorf("not a step: %q", protocol.Clean(key, 40))
	}
	pid, err := j.pid(key)
	if err != nil {
		return err
	}
	if _, over := j.exit(key); over {
		return nil
	}
	if err := os.WriteFile(j.file(key, ".cancelled"), nil, 0o600); err != nil {
		return err
	}
	if steps, err := j.steps(); err == nil && steps[key] != "" {
		_, _ = j.run(nil, "scancel", steps[key])
	}
	if err := syscall.Kill(-pid, syscall.SIGTERM); err != nil && !errors.Is(err, syscall.ESRCH) {
		return err
	}
	return nil
}
