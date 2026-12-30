package provisioner_test

import (
	"io"
	"log"
	"strings"
	"testing"
	"time"

	"github.com/converged-computing/fluxq/pkg/provisioner"
	"github.com/converged-computing/fluxq/pkg/queue"
	"github.com/converged-computing/fluxq/pkg/siteagent"
)

// A job the control plane takes back from a provisioner before its fleet
// came is given back, what was asked of the cloud for it is released, and
// the provisioner goes on answering: the next job offered to it is taken and
// runs. (On 2026-12-27 a real provisioner answered one such request and then
// no offer for the rest of the night, with its heartbeat still arriving.)
func TestAProvisionerGoesOnAnsweringAfterAJobIsTakenBack(t *testing.T) {
	p := newPlane(t)
	dir := p.enroll("cloud", hpc7a(), provisionerScopes...)
	be := p.backend(dir, hpc7a(), provisioner.MostInstances{})
	agent, err := siteagent.Open(dir, be, log.New(io.Discard, "", 0))
	if err != nil {
		t.Fatal(err)
	}
	agent.Now = p.clock
	step := func() {
		t.Helper()
		if _, err := agent.Step(0); err != nil {
			t.Fatalf("agent step: %v", err)
		}
		p.m.Step()
	}
	step()
	first := p.submit(jobJSON(4, 48, true))
	var j queue.Job
	for i := 0; i < 20 && j.State != queue.Pending; i++ {
		step()
		p.advance(5 * time.Second)
		j, _ = p.m.Queue.Get(first)
	}
	if j.State != queue.Pending || j.ClusterID != "cloud" {
		t.Fatalf("want the first job waiting at cloud for its fleet: %s at %q (%s)", j.State, j.ClusterID, j.Note)
	}
	if asked, err := p.link.Withdraw(first, j.Reschedules+j.Deferrals+1, "test", time.Minute); err != nil || !asked {
		t.Fatalf("the provisioner must be asked for the job back: asked=%v err=%v", asked, err)
	}
	back := false
	for i := 0; i < 20 && !back; i++ {
		step()
		p.advance(5 * time.Second)
		_, kinds := p.eventsOf(first)
		back = strings.Contains(kinds, "requeued")
	}
	if !back {
		_, kinds := p.eventsOf(first)
		t.Fatalf("the job taken back must come back to be placed again: %s", kinds)
	}
	if tries := be.Tries(); len(tries) != 1 || tries[0].Outcome != "cancelled" {
		t.Errorf("what was asked of the cloud for it must be released: %+v", tries)
	}
	// The same provisioner is offered work again, a second job and the first
	// once it may come back, and takes it.
	second := p.submit(jobJSON(4, 48, true))
	var a, b queue.Job
	for i := 0; i < 400 && !(a.State.Terminal() && b.State.Terminal()); i++ {
		step()
		p.advance(30 * time.Second)
		a, _ = p.m.Queue.Get(first)
		b, _ = p.m.Queue.Get(second)
	}
	for _, got := range []queue.Job{a, b} {
		if got.State != queue.Completed || got.ClusterID != "cloud" {
			evs, kinds := p.eventsOf(got.ID)
			last := ""
			if len(evs) > 0 {
				last = evs[len(evs)-1].Kind + ": " + evs[len(evs)-1].Detail
			}
			t.Errorf("%s must run at cloud after the take-back: %s at %q (%s); events: %s; last: %s", got.ID, got.State, got.ClusterID, got.Note, kinds, last)
		}
	}
}
