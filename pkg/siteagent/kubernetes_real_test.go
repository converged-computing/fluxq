package siteagent

// The Kubernetes backend against a real cluster. Nothing here is canned: the
// tests create real Jobs with kubectl and read what the cluster did.
//
// They need kubectl pointed at a cluster that may be used for tests (CI
// makes one with kind: `make kubernetes-test`). With no cluster reachable
// they are skipped; FLUXQ_REQUIRE_KUBERNETES=1 turns the skip into a failure,
// so where a cluster is expected they cannot be silently left out.
//
// FLUXQ_TEST_IMAGE names the image the jobs run (default busybox:1.36). It
// only needs a shell.

import (
	"crypto/rand"
	"encoding/hex"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/converged-computing/fluxq/pkg/protocol"
)

// realKubernetes is a backend on the reachable cluster, in a namespace of
// this test's own that is removed when the test ends.
func realKubernetes(t *testing.T) Kubernetes {
	t.Helper()
	skip := func(why string) {
		if os.Getenv("FLUXQ_REQUIRE_KUBERNETES") != "" {
			t.Fatalf("FLUXQ_REQUIRE_KUBERNETES is set and %s", why)
		}
		t.Skip(why + ": this test needs a real Kubernetes cluster (see `make kubernetes-test`)")
	}
	if _, err := exec.LookPath("kubectl"); err != nil {
		skip("there is no kubectl on the PATH")
	}
	if out, err := exec.Command("kubectl", "get", "nodes", "--request-timeout=10s").CombinedOutput(); err != nil {
		skip("kubectl cannot reach a cluster (" + strings.TrimSpace(string(out)) + ")")
	}
	raw := make([]byte, 4)
	_, _ = rand.Read(raw)
	ns := "fluxq-test-" + hex.EncodeToString(raw)
	if out, err := exec.Command("kubectl", "create", "namespace", ns).CombinedOutput(); err != nil {
		t.Fatalf("create namespace: %v: %s", err, out)
	}
	t.Cleanup(func() {
		_ = exec.Command("kubectl", "delete", "namespace", ns, "--wait=false").Run()
	})
	image := os.Getenv("FLUXQ_TEST_IMAGE")
	if image == "" {
		image = "busybox:1.36"
	}
	return Kubernetes{Options: KubernetesOptions{Namespace: ns, Image: image}}
}

// kubeRun renders and submits a one-node job, as the agent would.
func kubeRun(t *testing.T, k Kubernetes, work string, duration int, cmd ...string) string {
	t.Helper()
	native, err := k.Render(fluxJob(t, duration, cmd...), work, 1)
	if err != nil {
		t.Fatalf("render: %v", err)
	}
	id, err := k.Submit(native)
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	return id
}

// kubeWait polls until the job is in one of the wanted states.
func kubeWait(t *testing.T, k Kubernetes, id string, want ...string) JobStatus {
	t.Helper()
	deadline := time.Now().Add(3 * time.Minute)
	var st JobStatus
	var err error
	for {
		st, err = k.Status(id)
		if err == nil {
			for _, w := range want {
				if st.State == w {
					return st
				}
			}
		}
		if time.Now().After(deadline) {
			out, _ := exec.Command("kubectl", "--namespace", k.namespace(), "describe", "job,pod").CombinedOutput()
			t.Fatalf("job %s is %+v (%v), want %v\n%s", id, st, err, want, out)
		}
		time.Sleep(500 * time.Millisecond)
	}
}

func TestKubernetesRealClusterResources(t *testing.T) {
	k := realKubernetes(t)
	g, err := k.Resources("kube")
	if err != nil {
		t.Fatal(err)
	}
	if n, c := len(g.VerticesOfTypeExported("node")), len(g.VerticesOfTypeExported("core")); n < 1 || c < n {
		t.Fatalf("a reachable cluster has at least one node with a core: %d nodes, %d cores", n, c)
	}
}

func TestKubernetesRealClusterRunsJobs(t *testing.T) {
	k := realKubernetes(t)

	// A job that succeeds, with output that shows the command and its
	// arguments arrived as they were written.
	ok := kubeRun(t, k, "work-ok", 120, "sh", "-c", `test "$1" = "two words" && echo fine`, "sh", "two words")
	if st := kubeWait(t, k, ok, protocol.WorkCompleted, protocol.WorkFailed); st.State != protocol.WorkCompleted || st.Exit == nil || st.Exit.Code != 0 {
		t.Fatalf("the job that should succeed: %+v", st)
	}
	// The same work again is the same Job, and Kubernetes will not make it twice.
	native, _ := k.Render(fluxJob(t, 120, "true"), "work-ok", 1)
	if id, err := k.Submit(native); err == nil {
		t.Fatalf("the same work was submitted twice, as %s", id)
	}

	// A job that fails says so, with its exit code.
	bad := kubeRun(t, k, "work-bad", 120, "sh", "-c", "exit 3")
	if st := kubeWait(t, k, bad, protocol.WorkCompleted, protocol.WorkFailed); st.State != protocol.WorkFailed || st.Exit == nil || st.Exit.Code != 3 {
		t.Fatalf("the job that should fail with 3: %+v", st)
	}

	// A job that outlives its time limit is stopped by the cluster.
	slow := kubeRun(t, k, "work-slow", 5, "sleep", "300")
	if st := kubeWait(t, k, slow, protocol.WorkCompleted, protocol.WorkFailed); st.State != protocol.WorkFailed || st.Detail != "walltime exceeded" {
		t.Fatalf("the job that should run out of time: %+v", st)
	}

	// A running job can be cancelled, and is then gone.
	long := kubeRun(t, k, "work-long", 600, "sleep", "300")
	kubeWait(t, k, long, protocol.WorkRunning)
	if err := k.Cancel(long); err != nil {
		t.Fatal(err)
	}
	kubeWait(t, k, long, protocol.WorkCancelled)
	if err := k.Cancel(long); err != nil {
		t.Errorf("cancelling a job that is already gone must not be an error: %v", err)
	}
}
