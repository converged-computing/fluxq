package nodegroups

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynfake "k8s.io/client-go/dynamic/fake"
	kfake "k8s.io/client-go/kubernetes/fake"

	"github.com/converged-computing/fluxq/pkg/protocol"
	"github.com/converged-computing/fluxq/pkg/siteagent"
)

const template = `apiVersion: flux-framework.org/v1alpha2
kind: MiniCluster
metadata:
  name: anything
spec:
  size: 1
  interactive: true
  logging:
    quiet: true
  pod:
    nodeSelector:
      pool: hpc
  containers:
    - image: example.org/lammps:1
      workingDir: /opt/lammps
      launcher: true
`

const job = `{"version":1,
 "resources":[{"type":"node","count":4,"with":[{"type":"slot","count":16,"label":"default","with":[{"type":"core","count":1}]}]}],
 "tasks":[{"command":["env","OMPI_MCA_btl=^ofi,openib","lmp","-v","x","16","-in","in file"],"slot":"default","count":{"per_slot":1}}],
 "attributes":{"system":{"duration":1800}}}`

func node(name, group string, isReady bool) *corev1.Node {
	st := corev1.ConditionFalse
	if isReady {
		st = corev1.ConditionTrue
	}
	return &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{"group": group}},
		Status: corev1.NodeStatus{Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: st}}}}
}

func kube(objs ...runtime.Object) *Kube {
	scheme := runtime.NewScheme()
	dyn := dynfake.NewSimpleDynamicClientWithCustomListKinds(scheme,
		map[schema.GroupVersionResource]string{miniClusters: "MiniClusterList"})
	return &Kube{Typed: kfake.NewSimpleClientset(objs...), Dyn: dyn, Namespace: "work", Template: []byte(template)}
}

func TestNodesAreCountedAndClaimed(t *testing.T) {
	gone := node("c", "a", true)
	now := metav1.Now()
	gone.DeletionTimestamp, gone.Finalizers = &now, []string{"x"}
	k := kube(node("a", "a", true), node("b", "a", false), gone, node("d", "other", true))
	ctx := context.Background()
	n, err := k.Nodes(ctx, "group=a")
	if err != nil || n.Present != 3 || n.Ready != 1 {
		t.Fatalf("three of the group, one that can take work: %+v %v", n, err)
	}
	if err := k.Claim(ctx, "group=a", "r1"); err != nil {
		t.Fatal(err)
	}
	list, _ := k.Typed.CoreV1().Nodes().List(ctx, metav1.ListOptions{LabelSelector: ClaimLabel + "=r1"})
	if len(list.Items) != 1 || list.Items[0].Name != "a" {
		t.Fatalf("only the ready node of the group is claimed: %d", len(list.Items))
	}
}

func TestTheJobIsWrittenOverTheTemplate(t *testing.T) {
	k := kube()
	// Two instances for a job of four nodes of 16 cores: the same cores,
	// repacked.
	u, err := k.render("r1", []byte(job), 2, 32)
	if err != nil {
		t.Fatal(err)
	}
	get := func(path ...string) any {
		v, _, _ := unstructured.NestedFieldNoCopy(u.Object, path...)
		return v
	}
	if u.GetName() != "r1" || u.GetNamespace() != "work" {
		t.Errorf("named for the request, in the namespace: %s/%s", u.GetNamespace(), u.GetName())
	}
	if get("spec", "size") != int64(2) || get("spec", "tasks") != int64(64) || get("spec", "interactive") != false ||
		get("spec", "deadlineSeconds") != int64(1800) {
		t.Errorf("size, tasks, not interactive, the time allowed: %v", u.Object["spec"])
	}
	sel := get("spec", "pod", "nodeSelector").(map[string]any)
	if sel[ClaimLabel] != "r1" || sel["pool"] != "hpc" {
		t.Errorf("placed on the request's nodes, the template's selector kept: %v", sel)
	}
	app := get("spec", "containers").([]any)[0].(map[string]any)
	// A word with a space in it: the command goes as a script.
	script, _ := app["commands"].(map[string]any)["script"].(string)
	if !strings.HasSuffix(script, "\nexec env OMPI_MCA_btl=^ofi,openib lmp -v x 16 -in 'in file'\n") {
		t.Errorf("script: %q", script)
	}
	if c, has := app["command"]; has {
		t.Errorf("a script goes with no command (the operator takes one of the two): %q", c)
	}
	if _, has := app["launcher"]; has || app["image"] != "example.org/lammps:1" || app["workingDir"] != "/opt/lammps" {
		t.Errorf("the operator submits the command; the template's image and directory are kept: %v", app)
	}
	if get("spec", "logging", "quiet") != true {
		t.Error("the rest of the template is kept")
	}
	if _, err := k.render("r1", []byte(`{"version":1}`), 2, 0); err == nil {
		t.Error("a job with no command is not run")
	}
}

func lead(name string, phase corev1.PodPhase, code int32, reason string, made time.Time) *corev1.Pod {
	p := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "work", CreationTimestamp: metav1.NewTime(made),
		Labels: map[string]string{"job-name": "r1", "batch.kubernetes.io/job-completion-index": "0"}},
		Status: corev1.PodStatus{Phase: phase, Reason: reason}}
	if phase == corev1.PodSucceeded || (phase == corev1.PodFailed && reason == "") {
		p.Status.ContainerStatuses = []corev1.ContainerStatus{{State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
			ExitCode: code, StartedAt: metav1.NewTime(made), FinishedAt: metav1.NewTime(made.Add(95 * time.Second))}}}}
	}
	return p
}

func TestTheJobIsFollowedByItsLeadPod(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 12, 14, 8, 0, 0, 0, time.UTC)
	worker := lead("w", corev1.PodFailed, 1, "", t0)
	worker.Labels["batch.kubernetes.io/job-completion-index"] = "1"

	k := kube()
	if st, _ := k.Status(ctx, "r1"); st.State != protocol.WorkFailed || st.Cause != siteagent.CauseAlloc {
		t.Errorf("no MiniCluster and no pod: gone: %+v", st)
	}
	if err := k.Start(ctx, "r1", []byte(job), 4, 16); err != nil {
		t.Fatal(err)
	}
	if err := k.Start(ctx, "r1", []byte(job), 4, 16); err != nil {
		t.Fatalf("started again is no error: %v", err)
	}
	if st, _ := k.Status(ctx, "r1"); st.State != protocol.WorkPending {
		t.Errorf("a MiniCluster and no pod yet: %+v", st)
	}
	for _, tc := range []struct {
		name  string
		pods  []runtime.Object
		state string
		cause string
		code  int
	}{
		{"running", []runtime.Object{lead("a", corev1.PodRunning, 0, "", t0), worker}, protocol.WorkRunning, "", 0},
		{"done", []runtime.Object{lead("a", corev1.PodSucceeded, 0, "", t0)}, protocol.WorkCompleted, "", 0},
		{"the program failed", []runtime.Object{lead("a", corev1.PodFailed, 3, "", t0)}, protocol.WorkFailed, siteagent.CauseExit, 3},
		{"out of time", []runtime.Object{lead("a", corev1.PodFailed, 0, "DeadlineExceeded", t0)}, protocol.WorkFailed, siteagent.CauseTimeout, 1},
		{"its node went", []runtime.Object{lead("a", corev1.PodFailed, 0, "Terminated", t0)}, protocol.WorkFailed, siteagent.CauseNode, 1},
		// Kubernetes made the lead pod again after it failed: the job is the first run.
		{"made again", []runtime.Object{lead("a", corev1.PodFailed, 3, "", t0), lead("b", corev1.PodRunning, 0, "", t0.Add(time.Minute))}, protocol.WorkFailed, siteagent.CauseExit, 3},
	} {
		k := kube(tc.pods...)
		st, err := k.Status(ctx, "r1")
		if err != nil || st.State != tc.state || st.Cause != tc.cause || (st.Exit != nil && st.Exit.Code != tc.code) {
			t.Errorf("%s: %+v (exit %+v) %v", tc.name, st, st.Exit, err)
		}
	}
	if err := k.Stop(ctx, "r1"); err != nil {
		t.Fatal(err)
	}
	if err := k.Stop(ctx, "r1"); err != nil {
		t.Errorf("stopped again is no error: %v", err)
	}
}

// Retiring closes all but so many of a group's nodes to work for good and
// takes the claim off them. The ones kept can take work. What comes back
// names every retired node that is still there, however often it is asked.
func TestNodesAreRetiredAndNamedToTheProvider(t *testing.T) {
	ctx := context.Background()
	mk := func(name string, isReady bool) *corev1.Node {
		n := node(name, "a", isReady)
		n.Spec.ProviderID = "aws:///us-east-2a/i-" + name
		n.Labels[ClaimLabel] = "r1"
		return n
	}
	k := kube(mk("a", true), mk("b", true), mk("c", false), mk("d", true), node("z", "other", true))
	ids, err := k.Retire(ctx, "group=a", 2)
	if err != nil {
		t.Fatal(err)
	}
	// a and b are kept (ready, first by name); c is not ready and d is one too many.
	if len(ids) != 2 || ids[0] != "aws:///us-east-2a/i-d" || ids[1] != "aws:///us-east-2a/i-c" {
		t.Fatalf("the two retired, as the provider knows them: %v", ids)
	}
	n, _ := k.Nodes(ctx, "group=a")
	if n.Present != 4 || n.Ready != 2 || n.Leaving != 2 {
		t.Fatalf("four there, two that take work, two leaving: %+v", n)
	}
	list, _ := k.Typed.CoreV1().Nodes().List(ctx, metav1.ListOptions{LabelSelector: ClaimLabel + "=r1"})
	if len(list.Items) != 2 {
		t.Errorf("a retired node is no request's: %d still claimed", len(list.Items))
	}
	// A claim does not take a retired node back.
	if err := k.Claim(ctx, "group=a", "r2"); err != nil {
		t.Fatal(err)
	}
	if list, _ = k.Typed.CoreV1().Nodes().List(ctx, metav1.ListOptions{LabelSelector: ClaimLabel + "=r2"}); len(list.Items) != 2 {
		t.Errorf("only the nodes kept are claimed by the next request: %d", len(list.Items))
	}
	// Asked again: the same nodes are kept, and the retired are named again.
	if again, err := k.Retire(ctx, "group=a", 2); err != nil || len(again) != 2 {
		t.Errorf("asked again: %v %v", again, err)
	}
	// All of them, when a job is over and nothing is kept.
	if all, err := k.Retire(ctx, "group=a", 0); err != nil || len(all) != 4 {
		t.Errorf("all four retired: %v %v", all, err)
	}
	if z, _ := k.Nodes(ctx, "group=other"); z.Ready != 1 || z.Leaving != 0 {
		t.Errorf("another group's nodes are not touched: %+v", z)
	}
	// A node that does not say which instance it is cannot be removed by name.
	bare := kube(node("x", "a", true))
	if _, err := bare.Retire(ctx, "group=a", 0); err == nil {
		t.Error("a node with no provider ID is said, not passed over")
	}
}

// asTheOperatorRuns is what a task of the job is started with, done as the
// Flux Operator's entrypoint does it (wait.sh): the script, if there is one,
// copied out through a quoted here-document and run with bash; otherwise the
// command put in a variable between double quotes and used unquoted.
func asTheOperatorRuns(t *testing.T, app map[string]any, dir string, env ...string) string {
	t.Helper()
	command, _ := app["command"].(string)
	batch, _ := app["batch"].(string)
	c, _ := app["commands"].(map[string]any)
	// The operator's own rule (MiniCluster.Validate): at most one of command,
	// script and batch for the container Flux runs in. With two it makes no
	// pods at all.
	ways := 0
	for _, set := range []bool{command != "", c != nil && c["script"] != nil || app["script"] != nil, batch != ""} {
		if set {
			ways++
		}
	}
	if ways != 1 {
		t.Fatalf("the operator would not run this: %d of command, script and batch are set (%v)", ways, app)
	}
	entry := "command=\"" + command + "\"\n"
	if c != nil && c["script"] != nil {
		file := filepath.Join(dir, "custom-entrypoint.sh")
		entry += "cat <<'CUSTOMSCRIPTEOF' > " + file + "\n" + c["script"].(string) + "\nCUSTOMSCRIPTEOF\ncommand=\"/bin/bash " + file + "\"\n"
	}
	entry += "${command}\n"
	run := exec.Command("/bin/bash", "-c", entry)
	run.Dir = dir
	run.Env = append([]string{"PATH=" + dir + ":" + os.Getenv("PATH")}, env...)
	out, err := run.CombinedOutput()
	if err != nil {
		t.Fatalf("%v: %s\n%s", err, out, entry)
	}
	return string(out)
}

// The words of a command reach the program as they were signed, whatever is
// in them. Run for real, the way the operator runs it.
func TestACommandReachesTheProgramWordForWord(t *testing.T) {
	dir := t.TempDir()
	// A stand-in program that prints each of its arguments on a line.
	if err := os.WriteFile(filepath.Join(dir, "lmp"), []byte("#!/bin/sh\necho \"btl=$OMPI_MCA_btl\"\nfor a in \"$@\"; do echo \"[$a]\"; done\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	spec := func(words ...string) []byte {
		b, _ := json.Marshal(map[string]any{"version": 1,
			"resources":  []any{map[string]any{"type": "node", "count": 1, "with": []any{map[string]any{"type": "slot", "count": 1, "label": "default", "with": []any{map[string]any{"type": "core", "count": 1}}}}}},
			"tasks":      []any{map[string]any{"command": words, "slot": "default", "count": map[string]int{"per_slot": 1}}},
			"attributes": map[string]any{"system": map[string]any{"duration": 60}}})
		return b
	}
	app := func(words ...string) map[string]any {
		u, err := kube().render("r1", spec(words...), 1, 0)
		if err != nil {
			t.Fatal(err)
		}
		c, _, _ := unstructured.NestedSlice(u.Object, "spec", "containers")
		return c[0].(map[string]any)
	}

	// Plain words go as the command, with nothing added: this one was sent
	// with quotes around the setting once, and the quotes reached `env`.
	a := app("env", "OMPI_MCA_pml=ob1", "OMPI_MCA_btl=^ofi,openib", "lmp", "-v", "x", "16", "-in", "in.reaxff.hns")
	if a["command"] != "env OMPI_MCA_pml=ob1 OMPI_MCA_btl=^ofi,openib lmp -v x 16 -in in.reaxff.hns" || a["commands"] != nil {
		t.Errorf("a plain command is sent as it is: %q %v", a["command"], a["commands"])
	}
	if out := asTheOperatorRuns(t, a, dir); out != "btl=^ofi,openib\n[-v]\n[x]\n[16]\n[-in]\n[in.reaxff.hns]\n" {
		t.Errorf("the plain command, run: %q", out)
	}

	// Words a shell would read: they arrive as they are.
	hard := []string{"lmp", "two words", "it's", `"$HOME"`, "a;b", "*", "", "line\nline", "`id`", `back\slash`}
	want := "btl=\n"
	for _, w := range hard[1:] {
		want += "[" + w + "]\n"
	}
	if out := asTheOperatorRuns(t, app(hard...), dir); out != want {
		t.Errorf("words a shell would read:\n got %q\nwant %q", out, want)
	}

	// The experiment's job: one line of shell that runs the site's own build
	// where there is one, and here, where there is none, the program found.
	script := `case "${FLUXQ_CLUSTER:-}" in hazel) b=/builds/hazel;; *) b=;; esac; if [ -n "$b" ]; then cd "$b/in" || exit 94; exec "$b/run" "$b/bin/lmp" "$@"; fi; export OMPI_MCA_pml=ob1 OMPI_MCA_btl=^ofi,openib; exec lmp "$@"`
	if out := asTheOperatorRuns(t, app("/bin/bash", "-c", script, "lmp", "-v", "x", "16"), dir); out != "btl=^ofi,openib\n[-v]\n[x]\n[16]\n" {
		t.Errorf("the experiment's job at a cloud: %q", out)
	}

	if _, err := kube().render("r1", spec("echo", "a\nCUSTOMSCRIPTEOF\nb"), 1, 0); err == nil {
		t.Error("a command that would end the operator's script early is refused")
	}
}

func TestAPodAsksForTheCPUsOfTheInstanceItRunsOn(t *testing.T) {
	// The template was written for nodes of 16 cores: a pod asks for 12.
	asks := strings.Replace(template, "      launcher: true\n", "      launcher: true\n      resources:\n        requests:\n          cpu: 12\n", 1)
	cpu := func(tmpl string, cores int) any {
		k := kube()
		k.Template = []byte(tmpl)
		u, err := k.render("r1", []byte(job), 2, cores)
		if err != nil {
			t.Fatal(err)
		}
		v, _, _ := unstructured.NestedFieldNoCopy(u.Object["spec"].(map[string]any)["containers"].([]any)[0].(map[string]any), "resources", "requests", "cpu")
		return v
	}
	// On nodes of 16 that is as it was. On two of 96 cores a pod asks for
	// 72, so the two pods cannot share one node; on nodes of 8, for 6, so
	// that a pod fits at all.
	for cores, want := range map[int]int64{16: 12, 96: 72, 8: 6, 1: 1} {
		if got := cpu(asks, cores); got != want {
			t.Errorf("%d cores: a pod asks for %v CPUs, want %d", cores, got, want)
		}
	}
	// Cores not known: the template's own. A template that asks for none
	// is given none.
	if got := cpu(asks, 0); fmt.Sprint(got) != "12" {
		t.Errorf("cores not known: %v", got)
	}
	if got := cpu(template, 96); got != nil {
		t.Errorf("a template with no request: %v", got)
	}
}

func TestAPodIsSizedByTheCPUsKubernetesCountsOnItsNodes(t *testing.T) {
	// Two nodes of 48 cores with two threads a core: Kubernetes counts 96
	// CPUs on each (a little less can be given to pods). Sized by the
	// cores, a pod would ask for 36 and two would fit one node.
	asks := strings.Replace(template, "      launcher: true\n", "      launcher: true\n      resources:\n        requests:\n          cpu: 12\n", 1)
	var nodes []runtime.Object
	for _, name := range []string{"n1", "n2"} {
		n := node(name, "g", true)
		n.Labels[ClaimLabel] = "r1"
		n.Status.Allocatable = corev1.ResourceList{"cpu": resource.MustParse("95600m")}
		nodes = append(nodes, n)
	}
	other := node("n3", "g", true) // another request's, and smaller
	other.Labels[ClaimLabel] = "r2"
	other.Status.Allocatable = corev1.ResourceList{"cpu": resource.MustParse("16")}
	k := kube(append(nodes, other)...)
	k.Template = []byte(asks)
	if got := k.claimedCPUs(context.Background(), "r1"); got != 96 {
		t.Fatalf("CPUs on the request's nodes: %d, want 96", got)
	}
	if err := k.Start(context.Background(), "r1", []byte(job), 2, 48); err != nil {
		t.Fatal(err)
	}
	u, err := k.Dyn.Resource(miniClusters).Namespace("work").Get(context.Background(), "r1", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	cpu, _, _ := unstructured.NestedFieldNoCopy(u.Object["spec"].(map[string]any)["containers"].([]any)[0].(map[string]any), "resources", "requests", "cpu")
	if fmt.Sprint(cpu) != "72" {
		t.Errorf("a pod asks for %v CPUs, want 72 (three quarters of a node)", cpu)
	}
	// No node says: the cores the provisioner knows are used.
	if got := kube().claimedCPUs(context.Background(), "r1"); got != 0 {
		t.Errorf("no nodes: %d", got)
	}
}
