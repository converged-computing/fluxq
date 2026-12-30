package siteagent

// A Slurm site.
//
// Tested against canned output (slurm_test.go) and against a real Slurm on
// one node without accounting (slurm_real_test.go, Slurm 22.05). It has not
// run at a production site: what one node cannot show (GPUs, partitions, the
// accounting database, flagged node states) is still marked "CHECK ON A REAL
// CLUSTER" at each step.
//
// Like the Flux backend it only ever runs Slurm's own commands, each as an
// argument vector. The one place text is composed is the batch script, and
// that is built by quoting, never by pasting (see RenderSlurm).

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os/exec"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/converged-computing/fluxq/pkg/graph"
	"github.com/converged-computing/fluxq/pkg/jobspec"
	"github.com/converged-computing/fluxq/pkg/protocol"
)

// Slurm drives a Slurm cluster through sinfo, sbatch, scontrol, sacct, squeue
// and scancel.
type Slurm struct {
	Timeout time.Duration // per command; default 30s
	// Run, when set, is called in place of running a command. It is how the
	// tests supply Slurm's output; nothing else should set it.
	Run func(stdin []byte, name string, args ...string) ([]byte, error)
	// StepDir is where the steps run in allocations are recorded (see
	// slurm_alloc.go). Empty is a directory under the user's home.
	StepDir string
}

func (s Slurm) Name() string { return "slurm" }

func (s Slurm) run(stdin []byte, name string, args ...string) ([]byte, error) {
	if s.Run != nil {
		return s.Run(stdin, name, args...)
	}
	timeout := s.Timeout
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, name, args...)
	if stdin != nil {
		cmd.Stdin = bytes.NewReader(stdin)
	}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		msg := strings.TrimSpace(stderr.String())
		if msg == "" {
			msg = err.Error()
		}
		return nil, fmt.Errorf("%s: %s", name, msg)
	}
	return out, nil
}

// slurmNode is one line of `sinfo -N`.
type slurmNode struct {
	cores, gpus int
	up, idle    bool
}

// nodes lists the cluster's nodes once each (sinfo repeats a node for every
// partition it is in).
//
// CHECK ON A REAL CLUSTER: the %G (generic resources) text, for instance
// "gpu:2", "gpu:a100:4(S:0-1)", "gpu:a100:2,gpu:v100:2", "(null)"; and the
// short state names, which carry a suffix for flags ("idle~", "down*").
func (s Slurm) nodes() (map[string]slurmNode, error) { return s.nodesOf("") }

// nodesOf lists only the nodes in a Slurm host list ("n[01-04],g02") when one
// is given.
func (s Slurm) nodesOf(list string) (map[string]slurmNode, error) {
	args := []string{"--noheader", "--Node", "--format=%N|%c|%G|%t"}
	if list != "" {
		args = append(args, "--nodes="+list)
	}
	out, err := s.run(nil, "sinfo", args...)
	if err != nil {
		return nil, err
	}
	nodes := map[string]slurmNode{}
	for _, line := range strings.Split(strings.TrimSpace(string(out)), "\n") {
		f := strings.Split(strings.TrimSpace(line), "|")
		if len(f) != 4 || f[0] == "" {
			continue
		}
		cores, _ := strconv.Atoi(strings.TrimSpace(f[1]))
		state := strings.TrimRight(strings.ToLower(strings.TrimSpace(f[3])), "*~#!%$@^-+")
		n := slurmNode{cores: cores, gpus: slurmGPUs(f[2])}
		switch state {
		case "idle":
			n.up, n.idle = true, true
		case "mix", "mixed", "alloc", "allocated", "comp", "completing", "resv", "reserved", "plnd", "planned":
			n.up = true
		}
		nodes[f[0]] = n
	}
	if len(nodes) == 0 {
		return nil, errors.New("sinfo listed no nodes")
	}
	return nodes, nil
}

// slurmGPUs counts the GPUs in a node's generic-resource text.
func slurmGPUs(gres string) int {
	total := 0
	for _, part := range strings.Split(gres, ",") {
		part = strings.TrimSpace(part)
		if i := strings.IndexByte(part, '('); i >= 0 {
			part = part[:i] // "(S:0-1)": which sockets, not how many
		}
		f := strings.Split(part, ":")
		if len(f) < 2 || f[0] != "gpu" {
			continue
		}
		if n, err := strconv.Atoi(f[len(f)-1]); err == nil && n > 0 {
			total += n
		}
	}
	return total
}

// Resources describes the nodes that are up, grouped by shape.
func (s Slurm) Resources(cluster string) (*graph.JGF, error) {
	nodes, err := s.nodes()
	if err != nil {
		return nil, err
	}
	return slurmGraph(cluster, nodes)
}

func slurmGraph(cluster string, nodes map[string]slurmNode) (*graph.JGF, error) {
	type sig struct{ cores, gpus int }
	count := map[sig]int{}
	for _, n := range nodes {
		if n.up {
			count[sig{n.cores, n.gpus}]++
		}
	}
	if len(count) == 0 {
		return nil, errors.New("no Slurm node is up")
	}
	sigs := make([]sig, 0, len(count))
	for k := range count {
		sigs = append(sigs, k)
	}
	// A fixed order, so the same cluster always gives the same graph and the
	// control plane is not sent it again on every pull.
	sort.Slice(sigs, func(i, j int) bool {
		if sigs[i].cores != sigs[j].cores {
			return sigs[i].cores > sigs[j].cores
		}
		return sigs[i].gpus > sigs[j].gpus
	})
	groups := make([]graph.NodeSpec, 0, len(sigs))
	for _, k := range sigs {
		groups = append(groups, graph.NodeSpec{Count: count[k], Cores: k.cores, GPUs: k.gpus})
	}
	return graph.BuildContainment(cluster, "slurm", "agent://"+cluster, groups, nil), nil
}

// Submit hands a batch script to sbatch on its standard input.
func (s Slurm) Submit(native []byte) (string, error) {
	out, err := s.run(native, "sbatch", "--parsable")
	if err != nil {
		return "", err
	}
	// --parsable prints "jobid" or "jobid;cluster".
	id := strings.TrimSpace(strings.SplitN(strings.TrimSpace(string(out)), ";", 2)[0])
	if !slurmJobID.MatchString(id) {
		return "", fmt.Errorf("sbatch printed no job id: %q", protocol.Clean(string(out), 80))
	}
	return id, nil
}

var slurmJobID = regexp.MustCompile(`^[0-9]+$`)

// Status asks the controller, which knows running jobs and those that ended
// a few minutes ago, and then the accounting database for older ones.
//
// CHECK ON A REAL CLUSTER: that scontrol's error for a job it has forgotten
// is told apart from a real failure well enough (any scontrol error falls
// through to sacct here), and that sites without accounting behave sensibly:
// there a job that ended more than MinJobAge ago can only be reported as an
// error.
func (s Slurm) Status(id string) (JobStatus, error) {
	if !slurmJobID.MatchString(id) {
		return JobStatus{}, fmt.Errorf("not a Slurm job id: %q", protocol.Clean(id, 40))
	}
	if out, err := s.run(nil, "scontrol", "show", "job", "--oneliner", id); err == nil {
		f := slurmFields(string(out))
		if st := f["JobState"]; st != "" {
			js, err := slurmStatus(st, f["ExitCode"], f["Reason"])
			// For a waiting job, StartTime is when Slurm's scheduler has
			// planned to start it ("Unknown" until it has).
			if err == nil && js.State == protocol.WorkPending {
				if t, ok := slurmTime(f["StartTime"]); ok {
					js.StartAt = &t
				}
			}
			if err == nil && (js.State == protocol.WorkRunning || js.State == protocol.WorkCompleted || js.State == protocol.WorkFailed) {
				// Once a job has started, StartTime is when it did.
				submit, ok1 := slurmTime(f["SubmitTime"])
				began, ok2 := slurmTime(f["StartTime"])
				if ok1 && ok2 && !began.Before(submit) {
					w := began.Sub(submit).Seconds()
					js.WaitedS = &w
				}
			}
			if err == nil && js.State == protocol.WorkCancelled {
				// Only the accounting record says who: "CANCELLED by 1000".
				if acct, err := s.run(nil, "sacct", "--noheader", "--allocations", "--parsable2", "--jobs", id, "--format=State"); err == nil {
					js.CancelledBy, js.Detail = slurmCancelledBy(strings.SplitN(strings.TrimSpace(string(acct)), "\n", 2)[0])
				}
			}
			return js, err
		}
	}
	out, err := s.run(nil, "sacct", "--noheader", "--allocations", "--parsable2", "--jobs", id, "--format=State,ExitCode")
	if err != nil {
		return JobStatus{}, err
	}
	line := strings.TrimSpace(strings.SplitN(strings.TrimSpace(string(out)), "\n", 2)[0])
	f := strings.Split(line, "|")
	if len(f) != 2 || f[0] == "" {
		return JobStatus{}, fmt.Errorf("Slurm does not know job %s", id)
	}
	return slurmStatus(f[0], f[1], "")
}

// slurmFields reads scontrol's "Key=Value Key=Value" line.
func slurmFields(line string) map[string]string {
	out := map[string]string{}
	for _, kv := range strings.Fields(line) {
		if i := strings.IndexByte(kv, '='); i > 0 {
			if _, seen := out[kv[:i]]; !seen {
				out[kv[:i]] = kv[i+1:]
			}
		}
	}
	return out
}

// slurmCancelledBy reads who cancelled a job out of sacct's state,
// "CANCELLED by 1000". Anything else says nothing.
func slurmCancelledBy(state string) (by, detail string) {
	f := strings.Fields(state)
	if len(f) != 3 || !strings.EqualFold(f[0], "CANCELLED") || f[1] != "by" {
		return "", ""
	}
	uid, err := strconv.Atoi(f[2])
	if err != nil {
		return "", ""
	}
	return cancelledBy(uid)
}

// slurmStatus maps a Slurm job state. exit is "code:signal".
func slurmStatus(state, exit, reason string) (JobStatus, error) {
	// sacct writes "CANCELLED by 1000".
	by, byDetail := slurmCancelledBy(state)
	state = strings.ToUpper(strings.Fields(state + " x")[0])
	var e *protocol.Exit
	if f := strings.Split(exit, ":"); len(f) == 2 {
		code, err1 := strconv.Atoi(f[0])
		sig, err2 := strconv.Atoi(f[1])
		if err1 == nil && err2 == nil {
			if sig != 0 && code == 0 {
				code = 128 + sig
			}
			e = &protocol.Exit{Code: code}
		}
	}
	switch state {
	case "PENDING", "CONFIGURING", "REQUEUED", "REQUEUE_HOLD", "REQUEUE_FED", "RESV_DEL_HOLD", "SPECIAL_EXIT":
		return JobStatus{State: protocol.WorkPending}, nil
	case "RUNNING", "COMPLETING", "SUSPENDED", "STOPPED", "RESIZING", "SIGNALING", "STAGE_OUT":
		return JobStatus{State: protocol.WorkRunning}, nil
	case "COMPLETED":
		return JobStatus{State: protocol.WorkCompleted, Exit: e}, nil
	case "CANCELLED", "REVOKED":
		return JobStatus{State: protocol.WorkCancelled, CancelledBy: by, Detail: byDetail}, nil
	case "TIMEOUT":
		return JobStatus{State: protocol.WorkFailed, Exit: e, Detail: "walltime exceeded"}, nil
	case "FAILED", "NODE_FAIL", "BOOT_FAIL", "DEADLINE", "OUT_OF_MEMORY", "PREEMPTED":
		detail := strings.ToLower(strings.ReplaceAll(state, "_", " "))
		if state == "FAILED" {
			detail = ""
		}
		return JobStatus{State: protocol.WorkFailed, Exit: e, Detail: detail}, nil
	}
	return JobStatus{}, fmt.Errorf("unknown Slurm job state %q", protocol.Clean(state, 40))
}

func (s Slurm) Cancel(id string) error {
	if !slurmJobID.MatchString(id) {
		return fmt.Errorf("not a Slurm job id: %q", protocol.Clean(id, 40))
	}
	_, err := s.run(nil, "scancel", id)
	return err // scancel of a job that is already over succeeds
}

// Queue reads every user's running and pending jobs, the pending in priority
// order, for the same wait estimate the Flux backend feeds.
//
// Slurm's own scheduler estimates start times (`squeue --start`), and that
// would be a better answer than playing the queue forward first come, first
// served. It is not used yet: it only covers jobs the backfill scheduler has
// planned, and how complete it is needs seeing on a real cluster first.
//
// CHECK ON A REAL CLUSTER: the time fields ("1-02:03:04", "2:03:04", "3:04",
// "UNLIMITED", "NOT_SET", "INVALID"), and that --sort=-p,i is the order the
// scheduler considers pending jobs in closely enough.
func (s Slurm) Queue() (QueueState, error) {
	var q QueueState
	nodes, err := s.nodes()
	if err != nil {
		return q, err
	}
	for _, n := range nodes {
		if n.up {
			q.Nodes++
		}
		if n.idle {
			q.Free++
		}
	}
	out, err := s.run(nil, "squeue", "--noheader", "--all", "--states=PENDING,RUNNING",
		"--sort=-p,i", "--format=%T|%D|%l|%L")
	if err != nil {
		return q, err
	}
	var pending []QueueJob
	for _, line := range strings.Split(strings.TrimSpace(string(out)), "\n") {
		f := strings.Split(strings.TrimSpace(line), "|")
		if len(f) != 4 {
			continue
		}
		j := QueueJob{Running: strings.TrimSpace(f[0]) == "RUNNING", Nodes: 1}
		if n, err := strconv.Atoi(strings.TrimSpace(f[1])); err == nil && n > 0 {
			j.Nodes = n
		}
		if j.Running {
			if left, ok := slurmSeconds(f[3]); ok {
				j.Seconds = math.Max(left, 1)
			}
			q.Jobs = append(q.Jobs, j)
		} else {
			j.Seconds, _ = slurmSeconds(f[2])
			pending = append(pending, j)
			if len(pending) >= maxQueueJobs {
				break
			}
		}
	}
	q.Jobs = append(q.Jobs, pending...)
	return q, nil
}

// slurmSeconds reads a Slurm duration: [days-]hours:minutes:seconds,
// minutes:seconds, or minutes. It reports false for a job with no limit.
func slurmSeconds(text string) (float64, bool) {
	text = strings.TrimSpace(text)
	days := 0
	if i := strings.IndexByte(text, '-'); i > 0 {
		d, err := strconv.Atoi(text[:i])
		if err != nil {
			return 0, false
		}
		days, text = d, text[i+1:]
	}
	parts := strings.Split(text, ":")
	if len(parts) > 3 {
		return 0, false
	}
	n := make([]int, len(parts))
	for i, p := range parts {
		v, err := strconv.Atoi(p)
		if err != nil || v < 0 {
			return 0, false // UNLIMITED, NOT_SET, INVALID
		}
		n[i] = v
	}
	var secs int
	switch {
	case len(n) == 3:
		secs = n[0]*3600 + n[1]*60 + n[2]
	case len(n) == 2 && days > 0: // days-hours:minutes
		secs = n[0]*3600 + n[1]*60
	case len(n) == 2:
		secs = n[0]*60 + n[1]
	case days > 0: // days-hours
		secs = n[0] * 3600
	default:
		secs = n[0] * 60
	}
	return float64(days*86400 + secs), true
}

// Render turns the signed jobspec into a batch script.
func (s Slurm) Render(signed []byte, work string, attempt int) ([]byte, error) {
	return RenderSlurm(signed, work, attempt)
}

var (
	slurmWord = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`)
	shellName = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)
)

// shellQuote makes one shell word of any text: single quotes, inside which
// the shell reads nothing specially, with each single quote in the text
// written as '\”. A NUL cannot be carried in an argument at all.
func shellQuote(text string) (string, error) {
	if strings.ContainsRune(text, 0) {
		return "", errors.New("a NUL byte cannot be passed to a command")
	}
	return "'" + strings.ReplaceAll(text, "'", `'\''`) + "'", nil
}

// RenderSlurm turns the jobspec the user signed into an sbatch script.
//
// A Flux jobspec and a batch script are different things, so unlike
// RenderFlux this is a translation, and a narrow one. It carries: the number
// of nodes, tasks, cores per task and GPUs per node; the time limit; the
// queue (as a partition) and bank (as an account); the job name; the working
// directory and environment; and the first task's command, run with srun.
// Anything else in the jobspec is not expressed, and a jobspec this cannot
// express faithfully is refused rather than approximated.
//
// The script has two kinds of line and each is made safe its own way.
// "#SBATCH" lines are read by sbatch, not by the shell, so quoting does not
// protect them: a value goes on one only if it is a number or matches a
// strict pattern. Everything the shell reads (the environment, the directory,
// the command) is single-quoted by shellQuote.
//
// CHECK ON A REAL CLUSTER: that these options mean what is intended at the
// site (--gpus-per-node needs a GPU plugin; some sites require --mem or
// --qos), and that --ntasks with --cpus-per-task lays the job out as the
// jobspec's slots would.
func RenderSlurm(signed []byte, work string, attempt int) ([]byte, error) {
	return renderSlurm(signed, work, attempt, "")
}

// renderSlurm writes the batch script, or, when inJob names a running job,
// the script of a step in it: the same translation with the options on srun's
// own command line, since nothing reads "#SBATCH" lines there. A step takes
// no partition or account; it runs on what the job already holds.
func renderSlurm(signed []byte, work string, attempt int, inJob string) ([]byte, error) {
	if !validWork(work, attempt) {
		return nil, errors.New("work id is not valid")
	}
	var js jobspec.Jobspec
	if err := json.Unmarshal(signed, &js); err != nil {
		return nil, err
	}
	command := js.Command()
	if len(command) == 0 {
		return nil, errors.New("jobspec has no command")
	}
	if len(js.Tasks) > 1 {
		return nil, errors.New("a jobspec with more than one task cannot be written as one srun")
	}
	nodes := js.Nodes()
	slots, coresPerSlot := slurmSlots(js.Resources)
	tasks := slots
	if n := js.Tasks[0].Count["total"]; n > 0 {
		tasks = n
	} else if n := js.Tasks[0].Count["per_slot"]; n > 1 {
		tasks = satMulInt(slots, n)
	}
	seconds := int64(js.Duration() / time.Second)
	if nodes < 1 || tasks < 1 || seconds < 1 {
		return nil, errors.New("jobspec needs nodes, a slot to run tasks in, and a duration")
	}
	var b strings.Builder
	b.WriteString("#!/bin/sh\n")
	var step []string
	directive := func(format string, args ...any) {
		if inJob != "" {
			step = append(step, fmt.Sprintf(format, args...))
			return
		}
		fmt.Fprintf(&b, "#SBATCH "+format+"\n", args...)
	}
	name := js.Name()
	if !slurmWord.MatchString(name) {
		name = "fluxq"
	}
	if inJob != "" {
		// The step is found again by this name (stepKey), and the first line
		// after the interpreter tells Submit which piece of work this is.
		name = stepKey(work, attempt)
		fmt.Fprintf(&b, "%s%s\n", stepMark, name)
		directive("--jobid=%s", inJob)
		directive("--exclusive") // cores of its own, also where that is not the default
	}
	directive("--job-name=%s", name)
	if inJob == "" {
		directive("--comment=fluxq:%s/%d", work, attempt) // validWork: letters, digits, . _ -
	}
	directive("--nodes=%d", nodes)
	directive("--ntasks=%d", tasks)
	if coresPerSlot > 1 {
		directive("--cpus-per-task=%d", coresPerSlot)
	}
	if g := js.GPUsPerNode(); g > 0 {
		directive("--gpus-per-node=%d", g)
	}
	directive("--time=%d", (seconds+59)/60) // minutes, rounded up
	sys := map[string]any{}
	if js.Attributes != nil && js.Attributes.System != nil {
		sys = js.Attributes.System
	}
	for _, opt := range [][2]string{{"queue", "--partition"}, {"bank", "--account"}} {
		key, flag := opt[0], opt[1]
		v, present := sys[key]
		if !present {
			continue
		}
		text, ok := v.(string)
		if !ok || !slurmWord.MatchString(text) {
			return nil, fmt.Errorf("attributes.system.%s cannot be written as a Slurm option", key)
		}
		if inJob == "" {
			directive("%s=%s", flag, text)
		}
	}
	if env, present := sys["environment"]; present {
		vars, ok := env.(map[string]any)
		if !ok {
			return nil, errors.New("attributes.system.environment must be an object")
		}
		keys := make([]string, 0, len(vars))
		for k := range vars {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			text, ok := vars[k].(string)
			if !ok || !shellName.MatchString(k) {
				return nil, fmt.Errorf("environment variable %q cannot be set in a batch script", protocol.Clean(k, 40))
			}
			q, err := shellQuote(text)
			if err != nil {
				return nil, fmt.Errorf("environment variable %s: %w", k, err)
			}
			fmt.Fprintf(&b, "export %s=%s\n", k, q)
		}
	}
	if cwd, present := sys["cwd"]; present {
		text, ok := cwd.(string)
		if !ok || text == "" {
			return nil, errors.New("attributes.system.cwd must be a path")
		}
		q, err := shellQuote(text)
		if err != nil {
			return nil, fmt.Errorf("cwd: %w", err)
		}
		fmt.Fprintf(&b, "cd -- %s || exit 1\n", q)
	}
	// "--" ends srun's own options: the command is never read as one.
	b.WriteString("exec srun")
	for _, opt := range step {
		b.WriteString(" " + opt) // numbers and names matched above, never free text
	}
	b.WriteString(" --")
	for _, arg := range command {
		q, err := shellQuote(arg)
		if err != nil {
			return nil, fmt.Errorf("command: %w", err)
		}
		b.WriteString(" " + q)
	}
	b.WriteString("\n")
	return []byte(b.String()), nil
}

const slurmMax = math.MaxInt32

func satMulInt(a, b int) int {
	if a <= 0 || b <= 0 {
		return 0
	}
	if a > slurmMax/b {
		return slurmMax
	}
	return a * b
}

// slurmSlots counts the task slots a jobspec asks for in all, and the cores
// in one of them. A slot is where one task runs (unless the task says more),
// so the first is Slurm's --ntasks and the second its --cpus-per-task.
func slurmSlots(rs []jobspec.Resource) (slots, coresPerSlot int) {
	var cores func(rs []jobspec.Resource, mult int) int
	cores = func(rs []jobspec.Resource, mult int) int {
		n := 0
		for _, r := range rs {
			m := satMulInt(mult, max(r.Count, 1))
			if r.Type == "core" {
				n = min(n+m, slurmMax)
			}
			n = min(n+cores(r.With, m), slurmMax)
		}
		return n
	}
	var walk func(rs []jobspec.Resource, mult int)
	walk = func(rs []jobspec.Resource, mult int) {
		for _, r := range rs {
			m := satMulInt(mult, max(r.Count, 1))
			if r.Type == "slot" {
				slots = min(slots+m, slurmMax)
				if c := cores(r.With, 1); c > coresPerSlot {
					coresPerSlot = c
				}
				continue
			}
			walk(r.With, m)
		}
	}
	walk(rs, 1)
	return slots, coresPerSlot
}

// slurmTime reads a time as Slurm prints it: local to the site, no zone.
func slurmTime(v string) (time.Time, bool) {
	t, err := time.ParseInLocation("2006-01-02T15:04:05", v, time.Local)
	if err != nil {
		return time.Time{}, false
	}
	return t.UTC(), true
}

var slurmWouldStart = regexp.MustCompile(`to start at (\S+)`)

// WouldStart asks Slurm itself when a job of this size and time limit would
// start if it were submitted now (`sbatch --test-only`, which submits
// nothing). The answer is the scheduler's; nothing is worked out here.
func (s Slurm) WouldStart(nodes, limitS int, queue, bank string) (time.Time, bool, error) {
	args := []string{"--test-only", "--exclusive", fmt.Sprintf("--nodes=%d", nodes)}
	if queue != "" {
		args = append(args, "--partition="+queue)
	}
	if bank != "" {
		args = append(args, "--account="+bank)
	}
	if limitS > 0 {
		args = append(args, fmt.Sprintf("--time=%d", (limitS+59)/60))
	}
	args = append(args, "--wrap", "true")
	// Slurm answers on standard error, and with a failing status on some
	// versions, so both streams are read whatever the status.
	text, err := s.both("sbatch", args...)
	if m := slurmWouldStart.FindStringSubmatch(text); m != nil {
		if t, ok := slurmTime(m[1]); ok {
			return t, true, nil
		}
	}
	if err != nil {
		return time.Time{}, false, fmt.Errorf("sbatch --test-only: %s", protocol.Clean(strings.TrimSpace(text), 200))
	}
	return time.Time{}, false, nil
}

// both runs a command and returns what it wrote to either stream.
func (s Slurm) both(name string, args ...string) (string, error) {
	if s.Run != nil {
		out, err := s.Run(nil, name, args...)
		if err != nil {
			return string(out) + err.Error(), err
		}
		return string(out), nil
	}
	timeout := s.Timeout
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	out, err := exec.CommandContext(ctx, name, args...).CombinedOutput()
	return string(out), err
}
