package siteagent

// These tests give the backend canned kubectl output. They check what it
// asks and how it reads the answers. kubernetes_real_test.go runs the same
// backend against a real cluster.

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/converged-computing/fluxq/pkg/protocol"
)

// cannedKubectl answers kubectl by the first of its patterns found in the
// command line, and records every command line.
type cannedKubectl struct {
	t       *testing.T
	answers [][2]string // {substring of the arguments, output}
	fail    [][2]string // {substring of the arguments, error text}
	calls   []string
	stdin   string
}

func (c *cannedKubectl) backend(opt KubernetesOptions) Kubernetes {
	return Kubernetes{Options: opt, Run: func(stdin []byte, name string, args ...string) ([]byte, error) {
		line := name + " " + strings.Join(args, " ")
		c.calls = append(c.calls, line)
		if stdin != nil {
			c.stdin = string(stdin)
		}
		for _, f := range c.fail {
			if strings.Contains(line, f[0]) {
				return nil, errors.New("kubectl: " + f[1])
			}
		}
		for _, a := range c.answers {
			if strings.Contains(line, a[0]) {
				return []byte(a[1]), nil
			}
		}
		c.t.Fatalf("the backend ran %q, which this test did not expect", line)
		return nil, nil
	}}
}

const kubeNodesJSON = `{"items":[
 {"spec":{},"status":{"allocatable":{"cpu":"8","memory":"32Gi","pods":"110"},"conditions":[{"type":"MemoryPressure","status":"False"},{"type":"Ready","status":"True"}]}},
 {"spec":{},"status":{"allocatable":{"cpu":"7910m"},"conditions":[{"type":"Ready","status":"True"}]}},
 {"spec":{},"status":{"allocatable":{"cpu":"16","nvidia.com/gpu":"2"},"conditions":[{"type":"Ready","status":"True"}]}},
 {"spec":{"unschedulable":true},"status":{"allocatable":{"cpu":"8"},"conditions":[{"type":"Ready","status":"True"}]}},
 {"spec":{},"status":{"allocatable":{"cpu":"8"},"conditions":[{"type":"Ready","status":"False"}]}},
 {"spec":{},"status":{"allocatable":{"cpu":"8"},"conditions":[{"type":"Ready","status":"Unknown"}]}}
]}`

func TestKubernetesResources(t *testing.T) {
	c := &cannedKubectl{t: t, answers: [][2]string{{"get nodes", kubeNodesJSON}}}
	g, err := c.backend(KubernetesOptions{}).Resources("kube")
	if err != nil {
		t.Fatal(err)
	}
	// Three nodes are ready and schedulable: 8 cores, 7 (7910m rounded
	// down), and 16 with two GPUs. The cordoned one and the two that are
	// not ready are left out.
	if n := len(g.VerticesOfTypeExported("node")); n != 3 {
		t.Errorf("nodes: %d, want 3", n)
	}
	if n := len(g.VerticesOfTypeExported("core")); n != 8+7+16 {
		t.Errorf("cores: %d, want 31", n)
	}
	if n := len(g.VerticesOfTypeExported("gpu")); n != 2 {
		t.Errorf("GPUs: %d, want 2", n)
	}
	if c.calls[0] != "kubectl get nodes --output json" {
		t.Errorf("nodes are not in a namespace: %q", c.calls[0])
	}
	c = &cannedKubectl{t: t, answers: [][2]string{{"get nodes", `{"items":[]}`}}}
	if _, err := c.backend(KubernetesOptions{}).Resources("kube"); err == nil {
		t.Error("a cluster with no ready node has no resources to report")
	}
	for text, want := range map[string]int{"8": 8, "7910m": 7, "500m": 0, "": 0, "lots": 0, "-4": 0, "1e3": 1000} {
		if got := kubeCount(text); got != want {
			t.Errorf("kubeCount(%q) = %d, want %d", text, got, want)
		}
	}
}

const kubeJobSpec = `{"version":1,
 "resources":[{"type":"node","count":1,"with":[{"type":"slot","count":1,"label":"s","with":[{"type":"core","count":4},{"type":"gpu","count":1}]}]}],
 "tasks":[{"command":["python","-c","print('a b'); import os"],"slot":"s","count":{"per_slot":1}}],
 "attributes":{"system":{"duration":90,"cwd":"/work","environment":{"B":"2","A":"x y $HOME"},"job":{"name":"sim"}},
               "user":{"image":"python:3.12-slim"}}}`

func TestRenderKubernetes(t *testing.T) {
	out, err := RenderKubernetes([]byte(kubeJobSpec), "job-7", 2, "")
	if err != nil {
		t.Fatal(err)
	}
	var m struct {
		APIVersion string
		Kind       string
		Metadata   struct {
			Name        string
			Labels      map[string]string
			Annotations map[string]string
		}
		Spec struct {
			Completions, Parallelism, BackoffLimit *int
			ActiveDeadlineSeconds                  int
			TTLSecondsAfterFinished                int
			Template                               struct {
				Spec struct {
					RestartPolicy string
					Containers    []struct {
						Image      string
						Command    []string
						WorkingDir string
						Env        []struct{ Name, Value string }
						Resources  struct{ Requests, Limits map[string]string }
					}
				}
			}
		}
	}
	if err := json.Unmarshal(out, &m); err != nil {
		t.Fatalf("the manifest is not JSON: %v\n%s", err, out)
	}
	if m.APIVersion != "batch/v1" || m.Kind != "Job" || !kubeName.MatchString(m.Metadata.Name) {
		t.Errorf("not a Job with a valid name: %s %s %q", m.APIVersion, m.Kind, m.Metadata.Name)
	}
	if m.Metadata.Annotations["fluxq.converged-computing.org/work"] != "job-7" ||
		m.Metadata.Annotations["fluxq.converged-computing.org/attempt"] != "2" ||
		m.Metadata.Labels["app.kubernetes.io/managed-by"] != "fluxq" {
		t.Errorf("the Job must say which work it is: %+v %+v", m.Metadata.Annotations, m.Metadata.Labels)
	}
	s := m.Spec
	if s.Completions == nil || *s.Completions != 1 || s.Parallelism == nil || *s.Parallelism != 1 ||
		s.BackoffLimit == nil || *s.BackoffLimit != 0 || s.ActiveDeadlineSeconds != 90 || s.TTLSecondsAfterFinished != 86400 {
		t.Errorf("one pod, no retries, the time limit as the deadline: %s", out)
	}
	if len(s.Template.Spec.Containers) != 1 || s.Template.Spec.RestartPolicy != "Never" {
		t.Fatalf("one container that is not restarted: %s", out)
	}
	c := s.Template.Spec.Containers[0]
	if c.Image != "python:3.12-slim" || c.WorkingDir != "/work" ||
		strings.Join(c.Command, "|") != "python|-c|print('a b'); import os" {
		t.Errorf("image, directory and the command exactly as signed: %+v", c)
	}
	if len(c.Env) != 2 || c.Env[0].Name != "A" || c.Env[0].Value != "x y $HOME" || c.Env[1].Name != "B" {
		t.Errorf("environment, in a fixed order, values untouched: %+v", c.Env)
	}
	if c.Resources.Limits["cpu"] != "4" || c.Resources.Limits["nvidia.com/gpu"] != "1" ||
		c.Resources.Requests["cpu"] != "4" || c.Resources.Requests["nvidia.com/gpu"] != "1" {
		t.Errorf("the cores and GPUs asked for, as requests and limits: %+v", c.Resources)
	}

	// The same work is the same Job; different work is not.
	again, _ := RenderKubernetes([]byte(kubeJobSpec), "job-7", 2, "")
	if string(again) != string(out) {
		t.Error("rendering must be the same every time")
	}
	if kubeJobName("job-7", 2) == kubeJobName("job-7", 3) || kubeJobName("job-7", 2) == kubeJobName("job-72", 0) ||
		kubeJobName("a", 12) == kubeJobName("a1", 2) {
		t.Error("different work must be a different Job")
	}

	// The image: the jobspec's, else the site's default, else refused.
	noImage := strings.Replace(kubeJobSpec, `"user":{"image":"python:3.12-slim"}`, `"user":{}`, 1)
	if out, err := RenderKubernetes([]byte(noImage), "w", 1, "busybox:1.36"); err != nil || !strings.Contains(string(out), `"image":"busybox:1.36"`) {
		t.Errorf("the site's default image: %v", err)
	}
	change := func(old, new string) string {
		if !strings.Contains(kubeJobSpec, old) {
			t.Fatalf("test is out of step with kubeJobSpec: %q", old)
		}
		return strings.Replace(kubeJobSpec, old, new, 1)
	}
	for name, js := range map[string]string{
		"no image anywhere":               noImage,
		"an image with a space":           change(`"python:3.12-slim"`, `"python --privileged"`),
		"two nodes":                       change(`"type":"node","count":1`, `"type":"node","count":2`),
		"two slots on the node":           change(`"type":"slot","count":1`, `"type":"slot","count":2`),
		"two tasks in the slot":           change(`"per_slot":1`, `"per_slot":2`),
		"a second task":                   change(`"tasks":[`, `"tasks":[{"command":["x"],"slot":"s","count":{"per_slot":1}},`),
		"no command":                      change(`"command":["python","-c","print('a b'); import os"]`, `"command":[]`),
		"no duration":                     change(`"duration":90,`, ``),
		"a queue":                         change(`"duration":90,`, `"duration":90,"queue":"batch",`),
		"a bank":                          change(`"duration":90,`, `"duration":90,"bank":"proj",`),
		"a relative directory":            change(`"cwd":"/work"`, `"cwd":"work"`),
		"a variable name that is not one": change(`"B":"2"`, `"B=1 C":"2"`),
		"a variable that is not text":     change(`"B":"2"`, `"B":2`),
		"a NUL in the command":            change(`"-c"`, `"-c\u0000"`),
	} {
		if out, err := RenderKubernetes([]byte(js), "w", 1, ""); err == nil {
			t.Errorf("%s was rendered:\n%s", name, out)
		}
	}
	if _, err := RenderKubernetes([]byte(kubeJobSpec), "not an id", 1, ""); err == nil {
		t.Error("a work id that is not an id must be refused")
	}
	// Text in a jobspec stays text: it cannot add a field to the manifest.
	hostile := change(`"sim"`, `"x\"},\"spec\":{\"hostNetwork\":true"`)
	out, err = RenderKubernetes([]byte(hostile), "w", 1, "")
	if err != nil || strings.Contains(string(out), "hostNetwork") {
		t.Errorf("a hostile job name reached the manifest: %v\n%s", err, out)
	}
}

func TestKubernetesSubmitStatusCancel(t *testing.T) {
	opt := KubernetesOptions{Kubeconfig: "/k/config", Context: "kind-fluxq", Namespace: "work"}
	const where = "kubectl --kubeconfig /k/config --context kind-fluxq --namespace work "
	c := &cannedKubectl{t: t, answers: [][2]string{{"create", "job.batch/fluxq-0123456789abcdef0123\n"}, {"delete", ""}}}
	k := c.backend(opt)
	id, err := k.Submit([]byte(`{"kind":"Job"}`))
	if err != nil || id != "fluxq-0123456789abcdef0123" {
		t.Fatalf("submit: %q %v", id, err)
	}
	if c.calls[0] != where+"create --filename - --output name" || c.stdin != `{"kind":"Job"}` {
		t.Errorf("the manifest must reach kubectl on its standard input, in the configured place: %q", c.calls[0])
	}
	if err := k.Cancel(id); err != nil || c.calls[1] != where+"delete job "+id+" --ignore-not-found --wait=false" {
		t.Errorf("cancel: %v %q", err, c.calls[1])
	}
	for _, out := range []string{"", "job.batch/\n", "job.batch/Not_A_Name\n", "created\nsomething else\n"} {
		c := &cannedKubectl{t: t, answers: [][2]string{{"create", out}}}
		if id, err := c.backend(opt).Submit(nil); err == nil {
			t.Errorf("kubectl printing %q was read as Job %q", out, id)
		}
	}
	// Only a Job name is ever put on a command line.
	for _, bad := range []string{"", "-A", "--all", "x y", "a/b", "job;rm", "UPPER", strings.Repeat("a", 64)} {
		c := &cannedKubectl{t: t}
		if _, err := c.backend(opt).Status(bad); err == nil {
			t.Errorf("Status(%q) must be refused", bad)
		}
		if err := c.backend(opt).Cancel(bad); err == nil {
			t.Errorf("Cancel(%q) must be refused", bad)
		}
		if len(c.calls) != 0 {
			t.Errorf("%q reached kubectl: %v", bad, c.calls)
		}
	}

	pods := func(code string) string {
		return `{"items":[{"status":{"containerStatuses":[{"state":{"terminated":{"exitCode":` + code + `}}}]}}]}`
	}
	for _, tc := range []struct {
		name, job, pods, want string
		code                  int // -1: no exit code expected
		detail                string
	}{
		{"just created", `{"status":{}}`, "", protocol.WorkPending, -1, ""},
		{"pod not ready yet", `{"status":{"active":1,"ready":0}}`, "", protocol.WorkPending, -1, ""},
		{"pod running", `{"status":{"active":1,"ready":1}}`, "", protocol.WorkRunning, -1, ""},
		{"complete", `{"status":{"succeeded":1,"conditions":[{"type":"SuccessCriteriaMet","status":"True"},{"type":"Complete","status":"True"}]}}`, "", protocol.WorkCompleted, 0, ""},
		{"failed with an exit code", `{"status":{"failed":1,"conditions":[{"type":"Failed","status":"True","reason":"BackoffLimitExceeded"}]}}`, pods("3"), protocol.WorkFailed, 3, ""},
		{"failed and the pod is gone", `{"status":{"failed":1,"conditions":[{"type":"Failed","status":"True","reason":"BackoffLimitExceeded"}]}}`, `{"items":[]}`, protocol.WorkFailed, -1, ""},
		{"ran out of time", `{"status":{"conditions":[{"type":"Failed","status":"True","reason":"DeadlineExceeded"}]}}`, pods("137"), protocol.WorkFailed, 137, "walltime exceeded"},
		{"a condition that is not true is not a verdict", `{"status":{"ready":1,"conditions":[{"type":"Failed","status":"False"},{"type":"Complete","status":"False"}]}}`, "", protocol.WorkRunning, -1, ""},
		{"being deleted", `{"metadata":{"deletionTimestamp":"2026-12-08T00:00:00Z"},"status":{"active":1,"ready":1}}`, "", protocol.WorkCancelled, -1, "the Job no longer exists in the cluster"},
	} {
		c := &cannedKubectl{t: t, answers: [][2]string{{"get job", tc.job}, {"get pods", tc.pods}}}
		st, err := c.backend(opt).Status(id)
		if err != nil || st.State != tc.want || st.Detail != tc.detail {
			t.Errorf("%s: %+v %v", tc.name, st, err)
			continue
		}
		if tc.code >= 0 && (st.Exit == nil || st.Exit.Code != tc.code) {
			t.Errorf("%s: exit %+v, want %d", tc.name, st.Exit, tc.code)
		}
		if tc.code < 0 && st.Exit != nil && tc.want != protocol.WorkCompleted {
			t.Errorf("%s: an exit code was invented: %+v", tc.name, st.Exit)
		}
	}
	// A Job that is gone will never run again: cancelled, not an error that
	// would be retried for ever.
	c = &cannedKubectl{t: t, fail: [][2]string{{"get job", `Error from server (NotFound): jobs.batch "x" not found`}}}
	if st, err := c.backend(opt).Status(id); err != nil || st.State != protocol.WorkCancelled {
		t.Errorf("a Job that no longer exists: %+v %v", st, err)
	}
	// A cluster that cannot be reached is an error, never a verdict.
	c = &cannedKubectl{t: t, fail: [][2]string{{"get job", "Unable to connect to the server: dial tcp: i/o timeout"}}}
	if st, err := c.backend(opt).Status(id); err == nil {
		t.Errorf("an unreachable cluster was read as %+v", st)
	}
}
