package nodegroups

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"sort"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/clientcmd"
	"sigs.k8s.io/yaml"

	"github.com/converged-computing/fluxq/pkg/jobspec"
	"github.com/converged-computing/fluxq/pkg/protocol"
	"github.com/converged-computing/fluxq/pkg/siteagent"
)

// ClaimLabel is put on the nodes of a request, with the request's name: its
// job is placed by it.
const ClaimLabel = "fluxq.io/request"

var miniClusters = schema.GroupVersionResource{Group: "flux-framework.org", Version: "v1alpha2", Resource: "miniclusters"}

// Kube is a Runner on a Kubernetes cluster with the Flux Operator: a job is
// a MiniCluster, one pod a node, whose lead broker submits the job's command
// to Flux and ends when it does.
//
// How a job runs on this cluster (the image, its working directory, its
// volumes) is the owner's to say, in a MiniCluster that is the Template.
// What the job itself decides is written over it: the name, the size, the
// tasks, the command, the time allowed, the image if the job names one, and
// the nodes it may be placed on.
//
// The job is followed by its lead pod alone. Nothing is run inside a pod and
// no stream is held open, so a connection that drops loses nothing.
type Kube struct {
	Typed     kubernetes.Interface
	Dyn       dynamic.Interface
	Namespace string
	Template  []byte
}

// NewKube connects with a kubeconfig file, or the default one (KUBECONFIG,
// ~/.kube/config) when the path is empty, and with a context of it if one is
// named.
func NewKube(kubeconfig, kubecontext, namespace, template string) (*Kube, error) {
	rules := clientcmd.NewDefaultClientConfigLoadingRules()
	if kubeconfig != "" {
		rules.ExplicitPath = kubeconfig
	}
	overrides := &clientcmd.ConfigOverrides{}
	if kubecontext != "" {
		overrides.CurrentContext = kubecontext
	}
	cfg, err := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(rules, overrides).ClientConfig()
	if err != nil {
		return nil, fmt.Errorf("kubeconfig: %w", err)
	}
	typed, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		return nil, err
	}
	dyn, err := dynamic.NewForConfig(cfg)
	if err != nil {
		return nil, err
	}
	tmpl, err := os.ReadFile(template)
	if err != nil {
		return nil, fmt.Errorf("the MiniCluster template: %w", err)
	}
	if namespace == "" {
		namespace = "default"
	}
	k := &Kube{Typed: typed, Dyn: dyn, Namespace: namespace, Template: tmpl}
	if _, err := k.render("check", []byte(`{"version":1,"resources":[{"type":"node","count":1,"with":[{"type":"slot","count":1,"label":"default","with":[{"type":"core","count":1}]}]}],"tasks":[{"command":["true"],"slot":"default","count":{"per_slot":1}}]}`), 1, 0); err != nil {
		return nil, fmt.Errorf("the MiniCluster template %s: %w", template, err)
	}
	return k, nil
}

func ready(n corev1.Node) bool {
	if n.DeletionTimestamp != nil || n.Spec.Unschedulable {
		return false
	}
	for _, c := range n.Status.Conditions {
		if c.Type == corev1.NodeReady {
			return c.Status == corev1.ConditionTrue
		}
	}
	return false
}

func (k *Kube) Nodes(ctx context.Context, selector string) (Count, error) {
	list, err := k.Typed.CoreV1().Nodes().List(ctx, metav1.ListOptions{LabelSelector: selector})
	if err != nil {
		return Count{}, err
	}
	c := Count{Present: len(list.Items)}
	for _, n := range list.Items {
		if ready(n) {
			c.Ready++
		}
		if leaving(n) {
			c.Leaving++
		}
	}
	return c, nil
}

// leaving: the node is closed to work for good (retired here, or cordoned
// by whoever is taking it away) or is being deleted.
func leaving(n corev1.Node) bool {
	return n.DeletionTimestamp != nil || n.Spec.Unschedulable
}

// Retire cordons all but keep of the selector's nodes and takes the claim
// off them. The nodes kept are ones that can take work, in the order of
// their names, so that asking again keeps the same ones. A cordoned node is
// never un-cordoned here: retiring is for good.
func (k *Kube) Retire(ctx context.Context, selector string, keep int) ([]string, error) {
	list, err := k.Typed.CoreV1().Nodes().List(ctx, metav1.ListOptions{LabelSelector: selector})
	if err != nil {
		return nil, err
	}
	nodes := list.Items
	sort.Slice(nodes, func(i, j int) bool {
		if a, b := ready(nodes[i]), ready(nodes[j]); a != b {
			return a // the ones that can take work first: they are the ones kept
		}
		return nodes[i].Name < nodes[j].Name
	})
	patch, _ := json.Marshal(map[string]any{
		"metadata": map[string]any{"labels": map[string]any{ClaimLabel: nil}},
		"spec":     map[string]any{"unschedulable": true}})
	var retired []string
	for i, n := range nodes {
		if i < keep && ready(n) {
			continue
		}
		if n.DeletionTimestamp != nil {
			continue // on its way out already
		}
		if !n.Spec.Unschedulable {
			if _, err := k.Typed.CoreV1().Nodes().Patch(ctx, n.Name, types.MergePatchType, patch, metav1.PatchOptions{FieldManager: "fluxq"}); err != nil {
				return retired, fmt.Errorf("node %s could not be retired: %w", n.Name, err)
			}
		}
		if n.Spec.ProviderID == "" {
			return retired, fmt.Errorf("node %s does not say which instance it is (no provider ID)", n.Name)
		}
		retired = append(retired, n.Spec.ProviderID)
	}
	return retired, nil
}

func (k *Kube) Claim(ctx context.Context, selector, request string) error {
	list, err := k.Typed.CoreV1().Nodes().List(ctx, metav1.ListOptions{LabelSelector: selector})
	if err != nil {
		return err
	}
	patch, _ := json.Marshal(map[string]any{"metadata": map[string]any{"labels": map[string]string{ClaimLabel: request}}})
	for _, n := range list.Items {
		if !ready(n) || n.Labels[ClaimLabel] == request {
			continue
		}
		if _, err := k.Typed.CoreV1().Nodes().Patch(ctx, n.Name, types.MergePatchType, patch, metav1.PatchOptions{FieldManager: "fluxq"}); err != nil {
			return fmt.Errorf("node %s could not be claimed: %w", n.Name, err)
		}
	}
	return nil
}

// How the operator passes a command on (its entrypoint, wait.sh): the text
// is put in a variable, between double quotes, and used unquoted, so it is
// split at spaces and nothing else is read in it. A quote in it is not
// removed; it reaches the program. So a command goes that way only when
// every word of it is plain. Any other is written as the operator's script
// (commands.script), which it copies to a file in every pod, unread, and
// runs for each task: there the words are quoted as a shell reads them.

// plainWord is a word the operator's entrypoint passes on whole and as it
// is: nothing a shell reads between double quotes, splits at, or expands.
func plainWord(s string) bool {
	return s != "" && strings.IndexFunc(s, func(r rune) bool {
		return !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || strings.ContainsRune("_-./=:,@%+^", r))
	}) < 0
}

// scriptEnd is the line that ends the script where the operator writes it
// out; a command that holds it would end it early.
const scriptEnd = "CUSTOMSCRIPTEOF"

// commandScript is a command as a script that runs it, word for word.
func commandScript(cmd []string) (string, error) {
	var b strings.Builder
	b.WriteString("#!/bin/bash\n# The job's command, as it was signed.\nexec")
	for _, w := range cmd {
		if strings.ContainsRune(w, 0) || strings.Contains(w, scriptEnd) {
			return "", errors.New("the command holds what cannot be passed on to this cluster (a NUL byte, or " + scriptEnd + ")")
		}
		if plainWord(w) {
			b.WriteString(" " + w)
		} else {
			b.WriteString(" '" + strings.ReplaceAll(w, "'", `'\''`) + "'")
		}
	}
	b.WriteString("\n")
	return b.String(), nil
}

// podCPUs is the CPUs a pod asks for on a node of some cores: three quarters
// of them, so that one pod fits a node and two do not. Kubernetes would
// otherwise put two of a job's pods on one node and leave another empty.
func podCPUs(cores int) int64 { return int64(max(cores*3/4, 1)) }

// claimedCPUs is the CPUs a pod can be given on the smallest of the nodes
// claimed for a request, as Kubernetes counts them; 0 when that cannot be
// read.
func (k *Kube) claimedCPUs(ctx context.Context, request string) int {
	list, err := k.Typed.CoreV1().Nodes().List(ctx, metav1.ListOptions{LabelSelector: ClaimLabel + "=" + request})
	if err != nil {
		return 0
	}
	least := 0
	for _, n := range list.Items {
		q, ok := n.Status.Allocatable["cpu"]
		if !ok {
			q, ok = n.Status.Capacity["cpu"]
		}
		if !ok {
			return 0
		}
		if c := int(q.Value()); least == 0 || c < least {
			least = c
		}
	}
	return least
}

// render is the Template with the job written over it. cores are those of
// the smallest instance of the fleet, or 0 when they are not known. Where
// the template's container asks for CPUs, that is made what a node of the
// fleet calls for (podCPUs): a job may run on instances of another size than
// the template was written for.
func (k *Kube) render(request string, job []byte, instances, cores int) (*unstructured.Unstructured, error) {
	var js jobspec.Jobspec
	if err := json.Unmarshal(job, &js); err != nil {
		return nil, fmt.Errorf("the job: %w", err)
	}
	cmd := js.Command()
	if len(cmd) == 0 || js.Nodes() < 1 || js.CoresPerNode() < 1 || js.Ranks() < 1 || instances < 1 {
		return nil, errors.New("a job needs a command, nodes, cores and a slot to run tasks in")
	}
	var obj map[string]any
	if err := yaml.Unmarshal(k.Template, &obj); err != nil {
		return nil, err
	}
	u := &unstructured.Unstructured{Object: obj}
	if u.GetKind() != "MiniCluster" || u.GroupVersionKind().Group != miniClusters.Group {
		return nil, fmt.Errorf("not a MiniCluster of %s", miniClusters.Group)
	}
	containers, _, _ := unstructured.NestedSlice(obj, "spec", "containers")
	if len(containers) != 1 {
		return nil, fmt.Errorf("one container is expected, where the job's command runs: found %d", len(containers))
	}
	app, ok := containers[0].(map[string]any)
	if !ok {
		return nil, errors.New("spec.containers[0] is not a container")
	}
	simple := true
	for _, w := range cmd {
		simple = simple && plainWord(w)
	}
	commands, _ := app["commands"].(map[string]any)
	if simple {
		app["command"] = strings.Join(cmd, " ")
		if commands != nil {
			delete(commands, "script") // the template's own would run in the command's place
		}
	} else {
		script, err := commandScript(cmd)
		if err != nil {
			return nil, err
		}
		if commands == nil {
			commands = map[string]any{}
		}
		commands["script"] = script
		app["commands"] = commands
		// No command beside it: the operator takes at most one of command,
		// script and batch for the container Flux runs in, and a MiniCluster
		// with two is not valid to it, so it makes no pods and says nothing
		// in the cluster. It runs the script's file as the command itself.
		delete(app, "command")
	}
	delete(app, "launcher") // the operator submits the command to Flux itself
	if _, asks, _ := unstructured.NestedFieldNoCopy(app, "resources", "requests", "cpu"); asks && cores > 0 {
		if err := unstructured.SetNestedField(app, podCPUs(cores), "resources", "requests", "cpu"); err != nil {
			return nil, err
		}
	}
	if img := js.Image(); img != "" {
		app["image"] = img
	}
	if s, _ := app["image"].(string); s == "" {
		return nil, errors.New("neither the template nor the job names an image")
	}
	u.SetName(request)
	u.SetNamespace(k.Namespace)
	u.SetResourceVersion("")
	// One pod an instance, and as many tasks as the jobspec says (its slots,
	// as Flux and Slurm read it), whatever instances they are on: a node
	// with 16 slots of one core is 16 ranks, a node with one slot of 16
	// cores is one.
	set := func(v any, path ...string) error { return unstructured.SetNestedField(obj, v, path...) }
	if err := errors.Join(
		set(containers, "spec", "containers"),
		set(int64(instances), "spec", "size"),
		set(int64(js.Ranks()), "spec", "tasks"),
		set(false, "spec", "interactive"),
		set(request, "spec", "pod", "nodeSelector", ClaimLabel),
	); err != nil {
		return nil, err
	}
	if d := js.Duration(); d > 0 {
		if err := set(int64(d.Seconds()), "spec", "deadlineSeconds"); err != nil {
			return nil, err
		}
	}
	return u, nil
}

func (k *Kube) Start(ctx context.Context, request string, job []byte, instances, cores int) error {
	// What Kubernetes counts on the request's nodes is what a pod's CPUs
	// are measured against, and on a type with two threads a core it is
	// twice the cores: a pod sized by the cores would be under half a node,
	// and two could be put on one.
	if n := k.claimedCPUs(ctx, request); n > 0 {
		cores = n
	}
	u, err := k.render(request, job, instances, cores)
	if err != nil {
		return err
	}
	_, err = k.Dyn.Resource(miniClusters).Namespace(k.Namespace).Create(ctx, u, metav1.CreateOptions{FieldManager: "fluxq"})
	if apierrors.IsAlreadyExists(err) {
		return nil
	}
	return err
}

// lead is the pod of the lead broker. Kubernetes may make it again after it
// fails; the job is the first run of it, so one that ended is taken before
// one that has not, and otherwise the newest.
func (k *Kube) lead(ctx context.Context, request string) (*corev1.Pod, error) {
	list, err := k.Typed.CoreV1().Pods(k.Namespace).List(ctx, metav1.ListOptions{LabelSelector: "job-name=" + request})
	if err != nil {
		return nil, err
	}
	var leads []corev1.Pod
	for _, p := range list.Items {
		if p.Labels["batch.kubernetes.io/job-completion-index"] == "0" || p.Annotations["batch.kubernetes.io/job-completion-index"] == "0" {
			leads = append(leads, p)
		}
	}
	if len(leads) == 0 {
		return nil, nil
	}
	sort.Slice(leads, func(i, j int) bool { return leads[i].CreationTimestamp.Before(&leads[j].CreationTimestamp) })
	for _, phase := range []corev1.PodPhase{corev1.PodSucceeded, corev1.PodFailed} {
		for i := range leads {
			if leads[i].Status.Phase == phase {
				return &leads[i], nil
			}
		}
	}
	return &leads[len(leads)-1], nil
}

// ended is how the pod's job container ended, if it has.
func ended(p *corev1.Pod) *corev1.ContainerStateTerminated {
	for _, cs := range p.Status.ContainerStatuses {
		if cs.State.Terminated != nil {
			return cs.State.Terminated
		}
	}
	return nil
}

func (k *Kube) Status(ctx context.Context, request string) (siteagent.JobStatus, error) {
	p, err := k.lead(ctx, request)
	if err != nil {
		return siteagent.JobStatus{}, err
	}
	if p == nil {
		_, err := k.Dyn.Resource(miniClusters).Namespace(k.Namespace).Get(ctx, request, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			return siteagent.JobStatus{State: protocol.WorkFailed, Exit: &protocol.Exit{Code: 1}, Cause: siteagent.CauseAlloc,
				Detail: "the job's MiniCluster is gone from the cluster"}, nil
		}
		if err != nil {
			return siteagent.JobStatus{}, err
		}
		return siteagent.JobStatus{State: protocol.WorkPending, Detail: "Flux is being started on the fleet"}, nil
	}
	t := ended(p)
	ran := ""
	if t != nil && !t.StartedAt.IsZero() && !t.FinishedAt.IsZero() {
		ran = fmt.Sprintf(" after %.0f s in the lead pod", t.FinishedAt.Sub(t.StartedAt.Time).Seconds())
	}
	switch p.Status.Phase {
	case corev1.PodSucceeded:
		return siteagent.JobStatus{State: protocol.WorkCompleted, Exit: &protocol.Exit{}, Detail: "completed" + ran}, nil
	case corev1.PodFailed:
		st := siteagent.JobStatus{State: protocol.WorkFailed, Exit: &protocol.Exit{Code: 1}, Cause: siteagent.CauseExit}
		if t != nil {
			st.Exit = &protocol.Exit{Code: int(t.ExitCode), Signal: int(t.Signal)}
		}
		switch {
		case p.Status.Reason == "DeadlineExceeded":
			st.Cause, st.Detail = siteagent.CauseTimeout, "it ran out of the time it asked for"
		case t == nil || p.Status.Reason != "":
			// No container of it ended, or Kubernetes ended the pod: the
			// node under it went (a Spot instance taken back, an eviction).
			st.Cause, st.Detail = siteagent.CauseNode, strings.TrimSpace("the lead pod was ended by the cluster: "+p.Status.Reason+" "+p.Status.Message)
		default:
			st.Detail = fmt.Sprintf("the job exited %d%s", t.ExitCode, ran)
		}
		return st, nil
	case corev1.PodRunning:
		return siteagent.JobStatus{State: protocol.WorkRunning, Detail: "running in pod " + p.Name}, nil
	}
	return siteagent.JobStatus{State: protocol.WorkPending, Detail: "pod " + p.Name + " is " + strings.ToLower(string(p.Status.Phase))}, nil
}

// Log is the lead pod's output: the job's own, when the template sets
// logging.quiet.
func (k *Kube) Log(ctx context.Context, request string) (string, error) {
	p, err := k.lead(ctx, request)
	if err != nil || p == nil {
		return "", err
	}
	limit := int64(4 << 20)
	rc, err := k.Typed.CoreV1().Pods(k.Namespace).GetLogs(p.Name, &corev1.PodLogOptions{LimitBytes: &limit}).Stream(ctx)
	if err != nil {
		return "", err
	}
	defer rc.Close()
	out, err := io.ReadAll(rc)
	return string(out), err
}

func (k *Kube) Stop(ctx context.Context, request string) error {
	bg := metav1.DeletePropagationBackground
	err := k.Dyn.Resource(miniClusters).Namespace(k.Namespace).Delete(ctx, request, metav1.DeleteOptions{PropagationPolicy: &bg})
	if apierrors.IsNotFound(err) {
		return nil
	}
	return err
}

// Check says whether the cluster knows what a MiniCluster is: whether the
// Flux Operator is installed.
func (k *Kube) Check(ctx context.Context) error {
	_, err := k.Dyn.Resource(miniClusters).Namespace(k.Namespace).List(ctx, metav1.ListOptions{Limit: 1})
	if err != nil {
		return fmt.Errorf("the cluster does not serve MiniClusters (is the Flux Operator installed?): %w", err)
	}
	return nil
}
