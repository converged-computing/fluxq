package siteagent

// A Kubernetes cluster as a site.
//
// Like the other backends this runs the system's own command, kubectl, as an
// argument vector, and reads its JSON. It is tested two ways: against canned
// kubectl output (kubernetes_test.go), and against a real cluster when one is
// reachable (kubernetes_real_test.go), which CI provides with kind.
//
// What a job is here is narrow on purpose. A jobspec for one node and one
// task becomes one batch/v1 Job with one pod and one container that runs the
// jobspec's command, with the cores and GPUs it asked for and its time limit
// as the Job's deadline. A jobspec for several nodes or several tasks is
// refused: on an HPC scheduler that is one parallel program across nodes, and
// here it would silently become independent copies. Running it properly needs
// an operator (the Flux Operator's MiniCluster, say), which is not built into
// the agent.
//
// Not built: an estimate of how long a job would wait (a cluster that reports
// none is not marked down for it, so against a busy HPC site a Kubernetes
// site looks like no wait), and allocations.

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os/exec"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/api/resource"

	"github.com/converged-computing/fluxq/pkg/graph"
	"github.com/converged-computing/fluxq/pkg/jobspec"
	"github.com/converged-computing/fluxq/pkg/protocol"
)

// Kubernetes drives a cluster through kubectl.
type Kubernetes struct {
	Options KubernetesOptions
	Timeout time.Duration // per command; default 30s
	// Run, when set, is called in place of running kubectl. It is how the
	// canned tests supply output; nothing else should set it.
	Run func(stdin []byte, name string, args ...string) ([]byte, error)
}

func (k Kubernetes) Name() string { return "kubernetes" }

func (k Kubernetes) namespace() string {
	if k.Options.Namespace == "" {
		return "default"
	}
	return k.Options.Namespace
}

// kubectl runs one kubectl command against the configured cluster.
func (k Kubernetes) kubectl(stdin []byte, namespaced bool, args ...string) ([]byte, error) {
	var full []string
	if k.Options.Kubeconfig != "" {
		full = append(full, "--kubeconfig", k.Options.Kubeconfig)
	}
	if k.Options.Context != "" {
		full = append(full, "--context", k.Options.Context)
	}
	if namespaced {
		full = append(full, "--namespace", k.namespace())
	}
	full = append(full, args...)
	if k.Run != nil {
		return k.Run(stdin, "kubectl", full...)
	}
	timeout := k.Timeout
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, "kubectl", full...)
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
		return nil, fmt.Errorf("kubectl %s: %s", args[0], msg)
	}
	return out, nil
}

// kubeNodes is the part of `kubectl get nodes -o json` the agent reads.
type kubeNodes struct {
	Items []struct {
		Spec struct {
			Unschedulable bool `json:"unschedulable"`
		} `json:"spec"`
		Status struct {
			Allocatable map[string]string `json:"allocatable"`
			Conditions  []struct {
				Type   string `json:"type"`
				Status string `json:"status"`
			} `json:"conditions"`
		} `json:"status"`
	} `json:"items"`
}

// Resources describes the nodes that are ready and schedulable, by what each
// can give to pods (its allocatable CPUs and GPUs).
func (k Kubernetes) Resources(cluster string) (*graph.JGF, error) {
	out, err := k.kubectl(nil, false, "get", "nodes", "--output", "json")
	if err != nil {
		return nil, err
	}
	var nodes kubeNodes
	if err := json.Unmarshal(out, &nodes); err != nil {
		return nil, fmt.Errorf("kubectl get nodes: %w", err)
	}
	type sig struct{ cores, gpus int }
	count := map[sig]int{}
	for _, n := range nodes.Items {
		ready := false
		for _, c := range n.Status.Conditions {
			ready = ready || (c.Type == "Ready" && c.Status == "True")
		}
		if !ready || n.Spec.Unschedulable {
			continue
		}
		s := sig{cores: kubeCount(n.Status.Allocatable["cpu"])}
		for name, v := range n.Status.Allocatable {
			if strings.HasSuffix(name, "/gpu") { // nvidia.com/gpu, amd.com/gpu, ...
				s.gpus += kubeCount(v)
			}
		}
		if s.cores < 1 {
			continue
		}
		count[s]++
	}
	if len(count) == 0 {
		return nil, errors.New("no Kubernetes node is ready and schedulable")
	}
	sigs := make([]sig, 0, len(count))
	for s := range count {
		sigs = append(sigs, s)
	}
	sort.Slice(sigs, func(i, j int) bool {
		if sigs[i].cores != sigs[j].cores {
			return sigs[i].cores > sigs[j].cores
		}
		return sigs[i].gpus > sigs[j].gpus
	})
	groups := make([]graph.NodeSpec, 0, len(sigs))
	for _, s := range sigs {
		groups = append(groups, graph.NodeSpec{Count: count[s], Cores: s.cores, GPUs: s.gpus})
	}
	return graph.BuildContainment(cluster, "kubernetes", "agent://"+cluster, groups, nil), nil
}

// kubeCount is a Kubernetes quantity ("8", "7910m") as a whole number,
// rounded down: 7910m of CPU is seven cores a job can have to itself.
func kubeCount(text string) int {
	if text == "" {
		return 0
	}
	q, err := resource.ParseQuantity(text)
	if err != nil {
		return 0
	}
	n := q.MilliValue() / 1000
	if n < 0 || n > 1<<20 {
		return 0
	}
	return int(n)
}

// kubeName is a name Kubernetes accepts for a Job, and nothing else: the
// only form of id this backend will put on a command line.
var kubeName = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$`)

// kubeJobName names the Job for a piece of work. It is the same every time
// for the same work and attempt, so submitting twice cannot make two Jobs.
func kubeJobName(work string, attempt int) string {
	sum := sha256.Sum256([]byte(work + "\x00" + strconv.Itoa(attempt)))
	return "fluxq-" + hex.EncodeToString(sum[:10])
}

// Render turns the signed jobspec into a Job manifest.
func (k Kubernetes) Render(signed []byte, work string, attempt int) ([]byte, error) {
	return RenderKubernetes(signed, work, attempt, k.Options.Image)
}

var kubeEnvName = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// RenderKubernetes turns the jobspec the user signed into a batch/v1 Job, as
// JSON. The manifest is built as data and encoded, never written as text, so
// nothing in a jobspec can become a field it was not meant to be. The command
// is the container's command, run directly and not through a shell.
//
// defaultImage is used for a jobspec that names no image
// (attributes.user.image); with neither, the job is refused.
func RenderKubernetes(signed []byte, work string, attempt int, defaultImage string) ([]byte, error) {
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
	for _, arg := range command {
		if strings.ContainsRune(arg, 0) {
			return nil, errors.New("command: a NUL byte cannot be passed to a command")
		}
	}
	if len(js.Tasks) > 1 {
		return nil, errors.New("a jobspec with more than one task cannot be run as one container")
	}
	slots, coresPerSlot := slurmSlots(js.Resources)
	tasks := slots
	if n := js.Tasks[0].Count["total"]; n > 0 {
		tasks = n
	} else if n := js.Tasks[0].Count["per_slot"]; n > 1 {
		tasks = satMulInt(slots, n)
	}
	if js.Nodes() != 1 || tasks != 1 {
		return nil, fmt.Errorf("this Kubernetes site runs a job of one node and one task as one pod; a job of %d node(s) and %d task(s) needs an operator to run as one parallel program, which is not built", js.Nodes(), tasks)
	}
	seconds := int64(js.Duration() / time.Second)
	if seconds < 1 {
		return nil, errors.New("jobspec needs a duration")
	}
	image := js.Image()
	if image == "" {
		image = defaultImage
	}
	if image == "" || strings.ContainsAny(image, " \t\r\n\x00") {
		return nil, errors.New("no container image: name one in attributes.user.image, or set kubernetes.image in the agent's options")
	}
	sys := map[string]any{}
	if js.Attributes != nil && js.Attributes.System != nil {
		sys = js.Attributes.System
	}
	for _, key := range []string{"queue", "bank"} {
		if _, present := sys[key]; present {
			return nil, fmt.Errorf("attributes.system.%s has no meaning at a Kubernetes site", key)
		}
	}
	container := map[string]any{
		"name":    "job",
		"image":   image,
		"command": command,
	}
	limits := map[string]string{}
	if coresPerSlot > 0 {
		limits["cpu"] = strconv.Itoa(coresPerSlot)
	}
	if g := js.GPUsPerNode(); g > 0 {
		limits["nvidia.com/gpu"] = strconv.Itoa(g)
	}
	if len(limits) > 0 {
		// Requests equal to limits: the pod is given what the job asked for
		// and held to it.
		container["resources"] = map[string]any{"requests": limits, "limits": limits}
	}
	if env, present := sys["environment"]; present {
		vars, ok := env.(map[string]any)
		if !ok {
			return nil, errors.New("attributes.system.environment must be an object")
		}
		names := make([]string, 0, len(vars))
		for name := range vars {
			names = append(names, name)
		}
		sort.Strings(names)
		list := make([]map[string]string, 0, len(names))
		for _, name := range names {
			value, ok := vars[name].(string)
			if !ok || !kubeEnvName.MatchString(name) || strings.ContainsRune(value, 0) {
				return nil, fmt.Errorf("environment variable %q cannot be set", protocol.Clean(name, 40))
			}
			list = append(list, map[string]string{"name": name, "value": value})
		}
		container["env"] = list
	}
	if cwd, present := sys["cwd"]; present {
		dir, ok := cwd.(string)
		if !ok || !strings.HasPrefix(dir, "/") || strings.ContainsRune(dir, 0) {
			return nil, errors.New("attributes.system.cwd must be an absolute path")
		}
		container["workingDir"] = dir
	}
	labels := map[string]string{"app.kubernetes.io/managed-by": "fluxq"}
	manifest := map[string]any{
		"apiVersion": "batch/v1",
		"kind":       "Job",
		"metadata": map[string]any{
			"name":   kubeJobName(work, attempt),
			"labels": labels,
			"annotations": map[string]string{
				"fluxq.converged-computing.org/work":    work,
				"fluxq.converged-computing.org/attempt": strconv.Itoa(attempt),
			},
		},
		"spec": map[string]any{
			"completions":  1,
			"parallelism":  1,
			"backoffLimit": 0, // a job that fails has failed; the control plane decides about another attempt
			// The time limit. Kubernetes ends the pod and fails the Job.
			"activeDeadlineSeconds": seconds,
			// Kept for a day after it ends, so its result can still be read.
			"ttlSecondsAfterFinished": 86400,
			"template": map[string]any{
				"metadata": map[string]any{"labels": labels},
				"spec": map[string]any{
					"restartPolicy": "Never",
					"containers":    []any{container},
				},
			},
		},
	}
	return json.Marshal(manifest)
}

// Submit creates the Job and returns its name.
func (k Kubernetes) Submit(native []byte) (string, error) {
	out, err := k.kubectl(native, true, "create", "--filename", "-", "--output", "name")
	if err != nil {
		return "", err
	}
	// "job.batch/fluxq-0123..."
	name := strings.TrimSpace(string(out))
	if i := strings.LastIndexByte(name, '/'); i >= 0 {
		name = name[i+1:]
	}
	if !kubeName.MatchString(name) {
		return "", fmt.Errorf("kubectl create printed no Job name: %q", protocol.Clean(string(out), 80))
	}
	return name, nil
}

// kubeJob is the part of a Job the agent reads.
type kubeJob struct {
	Metadata struct {
		DeletionTimestamp string `json:"deletionTimestamp"`
	} `json:"metadata"`
	Status struct {
		Active     int `json:"active"`
		Ready      int `json:"ready"`
		Succeeded  int `json:"succeeded"`
		Failed     int `json:"failed"`
		Conditions []struct {
			Type    string `json:"type"`
			Status  string `json:"status"`
			Reason  string `json:"reason"`
			Message string `json:"message"`
		} `json:"conditions"`
	} `json:"status"`
}

func (k Kubernetes) Status(id string) (JobStatus, error) {
	if !kubeName.MatchString(id) {
		return JobStatus{}, fmt.Errorf("not a Kubernetes Job name: %q", protocol.Clean(id, 80))
	}
	// A Job that is gone was deleted: by Cancel, by whoever runs the cluster,
	// or a day after it ended. Whichever, it is not running and will not be.
	gone := JobStatus{State: protocol.WorkCancelled, Detail: "the Job no longer exists in the cluster"}
	out, err := k.kubectl(nil, true, "get", "job", id, "--output", "json")
	if err != nil {
		if strings.Contains(err.Error(), "NotFound") {
			return gone, nil
		}
		return JobStatus{}, err
	}
	var job kubeJob
	if err := json.Unmarshal(out, &job); err != nil {
		return JobStatus{}, fmt.Errorf("kubectl get job: %w", err)
	}
	for _, c := range job.Status.Conditions {
		if c.Status != "True" {
			continue
		}
		switch c.Type {
		case "Complete":
			return JobStatus{State: protocol.WorkCompleted, Exit: &protocol.Exit{Code: 0}}, nil
		case "Failed":
			st := JobStatus{State: protocol.WorkFailed, Exit: k.exitOf(id)}
			if c.Reason == "DeadlineExceeded" {
				st.Detail = "walltime exceeded"
			} else if c.Reason != "" && c.Reason != "BackoffLimitExceeded" {
				st.Detail = protocol.Clean(c.Reason, 80)
			}
			return st, nil
		}
	}
	if job.Metadata.DeletionTimestamp != "" {
		return gone, nil
	}
	// No verdict yet. A pod that is ready is running; one that is not has
	// still to be scheduled, pull its image, or start.
	if job.Status.Ready > 0 {
		return JobStatus{State: protocol.WorkRunning}, nil
	}
	return JobStatus{State: protocol.WorkPending}, nil
}

// exitOf is the exit code of the Job's container, when its pod can still be
// read. Nil when it cannot: the Job's own verdict stands without it.
func (k Kubernetes) exitOf(id string) *protocol.Exit {
	out, err := k.kubectl(nil, true, "get", "pods", "--selector", "batch.kubernetes.io/job-name="+id, "--output", "json")
	if err != nil {
		return nil
	}
	var pods struct {
		Items []struct {
			Status struct {
				ContainerStatuses []struct {
					State struct {
						Terminated *struct {
							ExitCode int `json:"exitCode"`
						} `json:"terminated"`
					} `json:"state"`
				} `json:"containerStatuses"`
			} `json:"status"`
		} `json:"items"`
	}
	if json.Unmarshal(out, &pods) != nil {
		return nil
	}
	for _, p := range pods.Items {
		for _, c := range p.Status.ContainerStatuses {
			if t := c.State.Terminated; t != nil {
				return &protocol.Exit{Code: t.ExitCode}
			}
		}
	}
	return nil
}

// Cancel deletes the Job; Kubernetes then removes its pod.
func (k Kubernetes) Cancel(id string) error {
	if !kubeName.MatchString(id) {
		return fmt.Errorf("not a Kubernetes Job name: %q", protocol.Clean(id, 80))
	}
	_, err := k.kubectl(nil, true, "delete", "job", id, "--ignore-not-found", "--wait=false")
	return err
}
