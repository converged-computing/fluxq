package agentlink

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/converged-computing/fluxq/pkg/cluster"
	"github.com/converged-computing/fluxq/pkg/graph"
	"github.com/converged-computing/fluxq/pkg/queue"
)

// ConfigKey marks a cluster as reached through a site agent. Its value is the
// agent id. The manager routes such a cluster to Driver whatever its manager
// type is, because the manager type now describes the SITE's scheduler, which
// only the agent talks to.
const ConfigKey = "agent"

// Driver is the cluster.Driver for agent-managed clusters. Nothing here
// touches the network: Submit queues an offer, Status reads the last report,
// Cancel queues a cancel. The agent collects them on its next pull.
type Driver struct {
	Link *Link
}

func (d *Driver) Type() graph.ManagerType { return "agent" }

// handle names one attempt: "<job id>#<attempt>".
func handle(work string, attempt int) string { return work + "#" + strconv.Itoa(attempt) }

func parseHandle(h string) (string, int, error) {
	i := strings.LastIndexByte(h, '#')
	if i <= 0 {
		return "", 0, fmt.Errorf("not an agent work handle: %q", h)
	}
	n, err := strconv.Atoi(h[i+1:])
	if err != nil {
		return "", 0, fmt.Errorf("not an agent work handle: %q", h)
	}
	return h[:i], n, nil
}

// Submit is the artifact path every other driver uses. An agent cluster has no
// artifact, so reaching this is a wiring mistake, not a job failure.
func (d *Driver) Submit(graph.ClusterGraph, cluster.Content) (string, error) {
	return "", errors.New("agent clusters take the signed job, not a rendered artifact (use SubmitJob)")
}

// SubmitJob offers the job to the cluster's agent. There is no rendered
// artifact: the agent is sent the jobspec the user signed and renders its own
// native job from that, so nothing the control plane writes is ever executed
// at a site.
func (d *Driver) SubmitJob(target graph.ClusterGraph, j queue.Job) (string, queue.State, error) {
	attempt := j.Reschedules + j.Deferrals + 1
	w, err := d.Link.OfferAsk(target.ID, j.ID, attempt, j.Signed, Ask{Nodes: max(j.Spec.Nodes(), 1), Queue: j.Spec.Queue(), LimitS: int(j.Spec.Duration() / time.Second)})
	if err != nil {
		return "", "", err
	}
	return handle(w.Work, w.Attempt), queue.Offered, nil
}

func (d *Driver) Status(_ graph.ClusterGraph, h string) (queue.State, string, error) {
	work, attempt, err := parseHandle(h)
	if err != nil {
		return "", "", err
	}
	w, err := d.Link.Status(work, attempt)
	if err != nil {
		return "", "", err
	}
	return w.State, w.Note, nil
}

// Outcome is why an ended attempt ended, as its site said (cluster.Outcomer).
func (d *Driver) Outcome(_ graph.ClusterGraph, h string) (string, *int) {
	work, attempt, err := parseHandle(h)
	if err != nil {
		return "", nil
	}
	w, err := d.Link.Status(work, attempt)
	if err != nil {
		return "", nil
	}
	cause := w.Cause
	var exit *int
	if w.Exit != nil {
		code := w.Exit.Code
		exit = &code
		if cause == "" && w.State == queue.Failed {
			cause = "exit" // the site gave an exit code and no other reason
		}
	}
	return cause, exit
}

// Deferred says whether a rejected attempt was only "not now", and how long
// the site should be left alone (cluster.Deferrer).
func (d *Driver) Deferred(_ graph.ClusterGraph, h string) (time.Duration, bool) {
	work, attempt, err := parseHandle(h)
	if err != nil {
		return 0, false
	}
	return d.Link.Deferred(work, attempt)
}

// TakenBack says whether a rejected attempt came back because we asked the
// site for it (Link.TakenBack).
func (d *Driver) TakenBack(_ graph.ClusterGraph, h string) bool {
	work, attempt, err := parseHandle(h)
	if err != nil {
		return false
	}
	return d.Link.TakenBack(work, attempt)
}

func (d *Driver) Cancel(_ graph.ClusterGraph, h string) error {
	work, attempt, err := parseHandle(h)
	if err != nil {
		return err
	}
	return d.Link.Cancel(work, attempt, "cancelled by the control plane")
}

// Withdraw asks the site for an attempt back that it has not started, to be
// placed again (Link.Withdraw).
func (d *Driver) Withdraw(_ graph.ClusterGraph, h, why string, retry time.Duration) (bool, error) {
	work, attempt, err := parseHandle(h)
	if err != nil {
		return false, err
	}
	return d.Link.Withdraw(work, attempt, why, retry)
}

// Logs returns the end of what the job wrote, which its site sends when
// the job ends. Nothing is fetched: the agent only pulls, so there is no
// output to show while a job is still running, and none from a site that
// keeps output to itself, which is the default.
func (d *Driver) Logs(_ graph.ClusterGraph, h string) (string, error) {
	work, attempt, err := parseHandle(h)
	if err != nil {
		return "", err
	}
	out, cut, state, ok := d.Link.Output(work, attempt)
	switch {
	case !ok:
		return "", fmt.Errorf("no record of %s", h)
	case out != "":
		if cut {
			out = "[earlier output is not shown: only the end of it leaves the site]\n" + out
		}
		return out, nil
	case state == queue.Completed || state == queue.Failed:
		return "", errors.New("the job ended and its site sent no output: it wrote none, or the site keeps output to itself (the default; send_output: true in its policy.json lets it leave), or its agent is older than this")
	default:
		return "", fmt.Errorf("the job is %s: a site sends a job's output when the job ends", state)
	}
}
