package provisioner_test

import (
	"encoding/json"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/converged-computing/fluxq/pkg/identity"
	"github.com/converged-computing/fluxq/pkg/provisioner"
	"github.com/converged-computing/fluxq/pkg/queue"
	"github.com/converged-computing/fluxq/pkg/siteagent"
)

// An agent whose count of the messages it has sent is behind what the
// control plane has taken from it (its state file is from before, or another
// agent ran on its directory) is still heard: it counts on from what was
// taken. Before, every answer it gave was dropped as a repeat, so it took
// work the control plane never heard it take. (Google, the night of
// 2026-12-27: two provisioners on one directory, every offer "expired
// unanswered" for twelve hours while both accepted them.)
func TestAnAgentWhoseCountIsBehindIsStillHeard(t *testing.T) {
	p := newPlane(t)
	dir := p.enroll("cloud", hpc7a(), provisionerScopes...)
	open := func() (*siteagent.Agent, *provisioner.Backend) {
		t.Helper()
		be := p.backend(dir, hpc7a(), provisioner.MostInstances{})
		a, err := siteagent.Open(dir, be, log.New(io.Discard, "", 0))
		if err != nil {
			t.Fatal(err)
		}
		a.Now = p.clock
		return a, be
	}
	run := func(a *siteagent.Agent, id string) queue.Job {
		t.Helper()
		var j queue.Job
		for i := 0; i < 240 && !j.State.Terminal(); i++ {
			if _, err := a.Step(0); err != nil {
				t.Fatalf("agent step: %v", err)
			}
			p.m.Step()
			p.advance(30 * time.Second)
			j, _ = p.m.Queue.Get(id)
		}
		return j
	}
	agent, _ := open()
	if _, err := agent.Step(0); err != nil {
		t.Fatal(err)
	}
	p.m.Step()
	statePath := filepath.Join(dir, "state.json")
	before, err := os.ReadFile(statePath)
	if err != nil {
		t.Fatal(err)
	}
	if j := run(agent, p.submit(jobJSON(4, 48, true))); j.State != queue.Completed || j.ClusterID != "cloud" {
		t.Fatalf("the first job must run at cloud: %s at %q (%s)", j.State, j.ClusterID, j.Note)
	}
	// The agent comes back with the state it had before that job: the
	// control plane has taken a job's worth of messages it does not remember.
	if err := os.WriteFile(statePath, before, 0o600); err != nil {
		t.Fatal(err)
	}
	again, _ := open()
	// The plane's clock has run on through the first job, and a job is
	// dated by the clock on the wall.
	signed, err := identity.SignJobspec(p.owner, jobJSON(4, 48, true), identity.SignOptions{Now: time.Now()})
	if err != nil {
		t.Fatal(err)
	}
	code, out := p.call("POST", "/v1/jobs/submit", signed)
	if code != http.StatusOK {
		t.Fatalf("submit: %d %s", code, out)
	}
	var resp struct{ ID string }
	_ = json.Unmarshal(out, &resp)
	id := resp.ID
	j := run(again, id)
	_, kinds := p.eventsOf(id)
	if j.State != queue.Completed || j.ClusterID != "cloud" || j.Reschedules+j.Deferrals != 0 {
		t.Fatalf("the second job must run at cloud at the first asking: %s at %q (%s); events: %s", j.State, j.ClusterID, j.Note, kinds)
	}
}
