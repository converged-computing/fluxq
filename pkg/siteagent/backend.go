package siteagent

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"time"

	"github.com/converged-computing/fluxq/pkg/graph"
	"github.com/converged-computing/fluxq/pkg/protocol"
)

// Backend is the site's own scheduler, as the agent uses it. It is the only
// thing in fluxq that acts with the user's site credentials.
type Backend interface {
	Name() string
	// Resources describes what the user can reach here, as containment JGF.
	Resources(cluster string) (*graph.JGF, error)
	// Render turns the jobspec the user signed into what Submit takes here,
	// tagged with the piece of work it is. It decides nothing: the job has
	// already passed the signature and policy checks.
	Render(signed []byte, work string, attempt int) (native []byte, err error)
	// Submit hands a rendered native job to the scheduler.
	Submit(native []byte) (id string, err error)
	Status(id string) (JobStatus, error)
	Cancel(id string) error
}

// Managers are the schedulers an agent can drive, by the name a site is
// enrolled with (`fluxq enroll --manager`).
var Managers = []string{"flux", "slurm", "kubernetes"}

// BackendFor is the backend for a scheduler, set up from the agent's options.
func BackendFor(manager string, opt Resolved) (Backend, error) {
	switch manager {
	case "flux":
		return Flux{}, nil
	case "slurm":
		return Slurm{}, nil
	case "kubernetes":
		return Kubernetes{Options: opt.Kubernetes}, nil
	}
	return nil, fmt.Errorf("this agent drives %s; no backend for manager %q", strings.Join(Managers, ", "), manager)
}

// BackendOf is the backend for an enrolled agent directory, with the options
// in its options file.
func BackendOf(dir string) (Backend, error) {
	cfg, err := ReadConfig(dir)
	if err != nil {
		return nil, err
	}
	opt, err := LoadOptions(OptionsPath(dir))
	if err != nil {
		return nil, err
	}
	resolved, err := opt.Resolve()
	if err != nil {
		return nil, err
	}
	return BackendFor(cfg.Manager, resolved)
}

type JobStatus struct {
	State  string // protocol.Work*
	Exit   *protocol.Exit
	Detail string
	// RetryAfterS goes with protocol.WorkReturned: how long the backend
	// suggests leaving the site before the job is offered to it again.
	RetryAfterS int
	// Cause goes with protocol.WorkFailed: why, as far as the scheduler
	// knows. One of the Cause* values; empty is not known.
	Cause string
}

// Why a job failed, as a scheduler can tell.
const (
	// CauseExit: the job's own program ended badly.
	CauseExit = "exit"
	// CauseTimeout: it ran out of the time it asked for.
	CauseTimeout = "timeout"
	// CauseNode: the scheduler ended it because of something under it: a
	// node or a broker lost, the execution system failing.
	CauseNode = "node"
	// CauseAlloc: the scheduler could not give it, or keep for it, the
	// resources it was granted.
	CauseAlloc = "alloc"
)

// Failure is a job that started and failed, as the site saw it.
type Failure struct {
	Status JobStatus
	// Started counts the times this signature has started a job at this
	// site, this one included.
	Started int
}

// OnFailure decides what a site advises when a job fails: a protocol.Next*
// value and a few words of why.
type OnFailure func(Failure) (next, why string)

// DefaultOnFailure is the advice of a site that has been told nothing else.
// A program that exited badly or ran out of time is the job's own failure
// and running it again would only repeat it. A job the scheduler ended
// because a node was lost under it is worth one more go at the same site;
// if that has already been tried, or the site could not hold the job's
// resources at all, it should go somewhere else.
func DefaultOnFailure(f Failure) (string, string) {
	switch f.Status.Cause {
	case CauseNode:
		if f.Started <= 1 {
			return protocol.NextHere, "the site lost a node under the job"
		}
		return protocol.NextElsewhere, "the site lost a node under the job again"
	case CauseAlloc:
		return protocol.NextElsewhere, "the site could not keep the job's resources"
	}
	return protocol.NextStop, ""
}

// A backend whose resources are made on demand (a cloud) may answer Status
// with protocol.WorkReturned: the job was taken, what it needed could not be
// had, and the backend has cleaned up after it. The agent passes that on and
// the control plane places the job again. The schedulers here never say it;
// for them the agent's own limit (Agent.ReturnAfter) does the same job.

// Over reports a state no further report will follow.
func (s JobStatus) Over() bool {
	return s.State == protocol.WorkCompleted || s.State == protocol.WorkFailed ||
		s.State == protocol.WorkCancelled || s.State == protocol.WorkReturned
}

// Flux drives a Flux instance through the flux command line. It never builds a
// shell command: every call is an argument vector, and the job reaches flux as
// a jobspec on stdin. Using the CLI rather than libflux keeps the agent a
// static binary that runs on any login node with `flux` on the PATH.
type Flux struct {
	Bin     string        // default "flux"
	Timeout time.Duration // per command; default 30s
	// URI, when set, is the Flux instance to talk to (an allocation's own
	// instance). Empty is the instance the agent runs in.
	URI string
}

func (f Flux) Name() string { return "flux" }

func (f Flux) run(stdin []byte, args ...string) ([]byte, error) {
	bin, timeout := f.Bin, f.Timeout
	if bin == "" {
		bin = "flux"
	}
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, bin, args...)
	if f.URI != "" {
		cmd.Env = append(os.Environ(), "FLUX_URI="+f.URI)
	}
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
		return nil, fmt.Errorf("flux %s: %s", args[0], msg)
	}
	return out, nil
}

func (f Flux) Resources(cluster string) (*graph.JGF, error) {
	out, err := f.run(nil, "resource", "R")
	if err != nil {
		return nil, err
	}
	groups, err := ParseRV1(out)
	if err != nil {
		return nil, err
	}
	return graph.BuildContainment(cluster, "flux", "agent://"+cluster, groups, nil), nil
}

func (f Flux) Render(signed []byte, work string, attempt int) ([]byte, error) {
	return RenderFlux(signed, work, attempt)
}

func (f Flux) Submit(native []byte) (string, error) {
	out, err := f.run(native, "job", "submit")
	if err != nil {
		return "", err
	}
	id := strings.TrimSpace(string(out))
	if id == "" {
		return "", errors.New("flux job submit printed no job id")
	}
	return id, nil
}

func (f Flux) Status(id string) (JobStatus, error) {
	out, err := f.run(nil, "jobs", "--no-header", "--format={state}|{result}|{returncode}|{exception.type}", id)
	if err != nil {
		return JobStatus{}, err
	}
	return parseFluxStatus(strings.TrimSpace(string(out)))
}

// parseFluxStatus maps one "{state}|{result}|{returncode}|{exception.type}"
// line. The last field may be absent.
func parseFluxStatus(line string) (JobStatus, error) {
	parts := strings.Split(line, "|")
	if len(parts) == 3 {
		parts = append(parts, "")
	}
	if len(parts) != 4 {
		return JobStatus{}, fmt.Errorf("unexpected flux jobs output %q", line)
	}
	switch parts[0] {
	case "NEW", "DEPEND", "PRIORITY", "SCHED":
		return JobStatus{State: protocol.WorkPending}, nil
	case "RUN", "CLEANUP":
		return JobStatus{State: protocol.WorkRunning}, nil
	case "INACTIVE":
		code, _ := strconv.Atoi(parts[2])
		exit := &protocol.Exit{Code: code}
		switch parts[1] {
		case "COMPLETED":
			return JobStatus{State: protocol.WorkCompleted, Exit: exit}, nil
		case "CANCELED":
			return JobStatus{State: protocol.WorkCancelled}, nil
		case "TIMEOUT":
			return JobStatus{State: protocol.WorkFailed, Exit: exit, Detail: "walltime exceeded", Cause: CauseTimeout}, nil
		}
		// A job Flux itself ended carries an exception, and its type says
		// what went wrong under the job. With none, the program exited.
		switch parts[3] {
		case "exec":
			return JobStatus{State: protocol.WorkFailed, Exit: exit, Detail: "ended by the scheduler (exec exception)", Cause: CauseNode}, nil
		case "alloc":
			return JobStatus{State: protocol.WorkFailed, Exit: exit, Detail: "ended by the scheduler (alloc exception)", Cause: CauseAlloc}, nil
		case "", "-", "None", "timeout", "cancel":
			return JobStatus{State: protocol.WorkFailed, Exit: exit, Cause: CauseExit}, nil
		}
		return JobStatus{State: protocol.WorkFailed, Exit: exit, Detail: "ended by the scheduler (" + protocol.Clean(parts[3], 32) + " exception)"}, nil
	}
	return JobStatus{}, fmt.Errorf("unknown flux job state %q", parts[0])
}

func (f Flux) Cancel(id string) error {
	_, err := f.run(nil, "cancel", id)
	if err != nil && strings.Contains(err.Error(), "inactive") {
		return nil // already over
	}
	return err
}

// rv1 is the part of an RFC 20 resource set the agent reads.
type rv1 struct {
	Execution struct {
		RLite []struct {
			Rank     string `json:"rank"`
			Children struct {
				Core string `json:"core"`
				GPU  string `json:"gpu"`
			} `json:"children"`
		} `json:"R_lite"`
	} `json:"execution"`
}

// IdsetCount counts the members of a flux idset ("0", "0-7", "0-3,8-11").
func IdsetCount(s string) int {
	n := 0
	for _, part := range strings.Split(strings.TrimSpace(s), ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		if i := strings.IndexByte(part, '-'); i >= 0 {
			lo, e1 := strconv.Atoi(strings.TrimSpace(part[:i]))
			hi, e2 := strconv.Atoi(strings.TrimSpace(part[i+1:]))
			if e1 == nil && e2 == nil && hi >= lo {
				n += hi - lo + 1
			}
		} else if _, err := strconv.Atoi(part); err == nil {
			n++
		}
	}
	return n
}

// ParseRV1 folds `flux resource R` output into groups of same-shaped nodes.
func ParseRV1(out []byte) ([]graph.NodeSpec, error) {
	var r rv1
	if err := json.Unmarshal(out, &r); err != nil {
		return nil, fmt.Errorf("parse RV1 from `flux resource R`: %w", err)
	}
	type sig struct{ cores, gpus int }
	var order []sig
	count := map[sig]int{}
	for _, e := range r.Execution.RLite {
		nodes := IdsetCount(e.Rank)
		if nodes == 0 {
			nodes = 1
		}
		s := sig{IdsetCount(e.Children.Core), IdsetCount(e.Children.GPU)}
		if _, ok := count[s]; !ok {
			order = append(order, s)
		}
		count[s] += nodes
	}
	if len(order) == 0 {
		return nil, errors.New("no resources found in RV1 (empty R_lite)")
	}
	groups := make([]graph.NodeSpec, 0, len(order))
	for _, s := range order {
		groups = append(groups, graph.NodeSpec{Count: count[s], Cores: s.cores, GPUs: s.gpus})
	}
	return groups, nil
}

// RenderFlux turns the jobspec the user signed into what `flux job submit`
// takes. The resources, tasks and system attributes are the user's, byte for
// byte. Two things change, neither of which affects what runs:
//
//   - `requires` is removed. It is fluxq's selection vocabulary, already spent
//     choosing this site, and Flux rejects a jobspec with keys it does not
//     know.
//   - attributes.user.fluxq records which piece of work this is, so the job
//     can be traced back from `flux jobs` at the site.
func RenderFlux(signed []byte, work string, attempt int) ([]byte, error) {
	var doc map[string]json.RawMessage
	if err := json.Unmarshal(signed, &doc); err != nil {
		return nil, err
	}
	delete(doc, "requires")
	if _, ok := doc["version"]; !ok {
		doc["version"] = json.RawMessage("1")
	}
	attrs := map[string]json.RawMessage{}
	if raw, ok := doc["attributes"]; ok {
		if err := json.Unmarshal(raw, &attrs); err != nil {
			return nil, fmt.Errorf("attributes: %w", err)
		}
	}
	user := map[string]json.RawMessage{}
	if raw, ok := attrs["user"]; ok {
		if err := json.Unmarshal(raw, &user); err != nil {
			return nil, fmt.Errorf("attributes.user: %w", err)
		}
	}
	tag, _ := json.Marshal(map[string]any{"work": work, "attempt": attempt})
	user["fluxq"] = tag
	attrs["user"], _ = json.Marshal(user)
	doc["attributes"], _ = json.Marshal(attrs)
	return json.Marshal(doc)
}

// ---- allocations: a Flux instance of our own, as a batch job ----

// Allocate submits a batch job that does nothing but hold its nodes. Flux
// starts a new instance on them, which is the allocation: jobs sent into it
// are scheduled by that instance, on resources nobody else can take.
func (f Flux) Allocate(req AllocRequest) (string, error) {
	args := []string{"batch", "-N", strconv.Itoa(req.Nodes),
		"-t", strconv.Itoa(int(req.Walltime.Seconds())) + "s",
		"--job-name", "fluxq-" + req.Name}
	if req.Queue != "" {
		args = append(args, "--queue="+req.Queue)
	}
	if req.Bank != "" {
		args = append(args, "--bank="+req.Bank)
	}
	// The batch script only holds the nodes and prints nothing. Without
	// this flux would leave a flux-<id>.out for every allocation in whatever
	// directory the agent was started from.
	args = append(args, "--output=/dev/null", "--wrap", "sleep", "inf")
	out, err := f.run(nil, args...)
	if err != nil {
		return "", err
	}
	id := strings.TrimSpace(string(out))
	if id == "" {
		return "", errors.New("flux batch printed no job id")
	}
	return id, nil
}

func (f Flux) Allocation(native string) (AllocStatus, error) {
	out, err := f.run(nil, "jobs", "--no-header", "--format={state}|{expiration}", native)
	if err != nil {
		return AllocStatus{}, err
	}
	return parseAllocStatus(strings.TrimSpace(string(out)))
}

func parseAllocStatus(line string) (AllocStatus, error) {
	state, exp, _ := strings.Cut(line, "|")
	switch state {
	case "DEPEND", "PRIORITY", "SCHED", "NEW":
		return AllocStatus{State: protocol.AllocPending}, nil
	case "RUN":
		st := AllocStatus{State: protocol.AllocActive}
		if secs, err := strconv.ParseFloat(strings.TrimSpace(exp), 64); err == nil && secs > 0 {
			st.ExpiresAt = time.Unix(int64(secs), 0).UTC()
		}
		return st, nil
	case "CLEANUP", "INACTIVE":
		return AllocStatus{}, nil
	}
	return AllocStatus{}, fmt.Errorf("unexpected `flux jobs` state %q", line)
}

// Within finds the allocation's own Flux instance. `flux uri` names it by
// ssh, which is how another node reaches it; from the node it runs on, the
// local socket is used and no ssh is needed.
func (f Flux) Within(native string) (Backend, error) {
	out, err := f.run(nil, "uri", native)
	if err != nil {
		return nil, err
	}
	uri := strings.TrimSpace(string(out))
	if rest, ok := strings.CutPrefix(uri, "ssh://"); ok {
		host, path, _ := strings.Cut(rest, "/")
		if at := strings.LastIndexByte(host, '@'); at >= 0 {
			host = host[at+1:]
		}
		if self, err := os.Hostname(); err == nil && host == self {
			uri = "local:///" + path
		}
	}
	if uri == "" {
		return nil, errors.New("flux uri printed nothing")
	}
	in := f
	in.URI = uri
	return in, nil
}

func (f Flux) Release(native string) error { return f.Cancel(native) }
