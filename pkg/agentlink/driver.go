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
	w, err := d.Link.OfferSized(target.ID, j.ID, attempt, j.Signed, max(j.Spec.Nodes(), 1))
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

func (d *Driver) Cancel(_ graph.ClusterGraph, h string) error {
	work, attempt, err := parseHandle(h)
	if err != nil {
		return err
	}
	return d.Link.Cancel(work, attempt, "cancelled by the control plane")
}

// Logs are not carried by the protocol yet: output stays on the site.
func (d *Driver) Logs(graph.ClusterGraph, string) (string, error) {
	return "", errors.New("logs are not fetched from site agents yet; read them at the site")
}
