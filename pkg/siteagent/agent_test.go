package siteagent_test

// These tests run the whole pull path in one process: a real manager and API
// server in hardened mode, a real site agent talking to it over HTTP, and a
// real Flux instance as the site's scheduler (internal/fluxtest starts one per
// test). Jobs are real jobs: a test stops and starts the instance's
// scheduling to see one pending, and lets one run or finish, then reads what
// happened from Flux itself. The control plane's clock is shared and only
// moves when a test moves it.

import (
	"bytes"
	"crypto/ed25519"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/converged-computing/fluxq/internal/fluxtest"
	"github.com/converged-computing/fluxq/pkg/agentlink"
	"github.com/converged-computing/fluxq/pkg/api"
	"github.com/converged-computing/fluxq/pkg/cluster"
	"github.com/converged-computing/fluxq/pkg/estimate"
	"github.com/converged-computing/fluxq/pkg/events"
	"github.com/converged-computing/fluxq/pkg/graph"
	"github.com/converged-computing/fluxq/pkg/identity"
	"github.com/converged-computing/fluxq/pkg/jobspec"
	"github.com/converged-computing/fluxq/pkg/manager"
	"github.com/converged-computing/fluxq/pkg/matcher"
	"github.com/converged-computing/fluxq/pkg/policy"
	"github.com/converged-computing/fluxq/pkg/protocol"
	"github.com/converged-computing/fluxq/pkg/queue"
	"github.com/converged-computing/fluxq/pkg/score"
	"github.com/converged-computing/fluxq/pkg/siteagent"
	"github.com/converged-computing/fluxq/pkg/transform"
)

// site starts a real Flux instance of the given size and returns the backend
// an agent uses to reach it, with a handle for the test to look at it and to
// stop and start its scheduling.
func site(t *testing.T, nodes int) (siteagent.Flux, *fluxtest.Instance) {
	t.Helper()
	inst := fluxtest.Start(t, nodes)
	return siteagent.Flux{URI: inst.URI, Timeout: 30 * time.Second}, inst
}

// gated is a job command that runs until the test opens the gate, so a test
// can watch a job running for as long as it needs and then let it finish.
func gated(t *testing.T) (cmd []string, open func()) {
	t.Helper()
	gate := filepath.Join(t.TempDir(), "gate")
	return []string{"sh", "-c", `until [ -e "$0" ]; do sleep 0.1; done`, gate}, func() {
		if err := os.WriteFile(gate, nil, 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

type rig struct {
	t      *testing.T
	now    time.Time
	mu     sync.Mutex
	m      *manager.Manager
	link   *agentlink.Link
	events *events.Log
	srv    *httptest.Server
	server *api.Server
	owner  ed25519.PrivateKey
	pub    ed25519.PublicKey
	agent  *siteagent.Agent
	flux   siteagent.Flux     // hazel's scheduler: a real Flux instance
	inst   *fluxtest.Instance // the same instance, for the test to look at
	dir    string
}

func (r *rig) clock() time.Time {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.now
}

func (r *rig) advance(d time.Duration) {
	r.mu.Lock()
	r.now = r.now.Add(d)
	r.mu.Unlock()
}

const hb = 10 * time.Second

func newRig(t *testing.T) *rig { return newRigWith(t, matcher.NewSim(nil)) }

// newRigWith runs the rig on a chosen match engine.
func newRigWith(t *testing.T, engine matcher.Matcher) *rig {
	t.Helper()
	flux, inst := site(t, 4)
	return newRigAt(t, engine, flux, inst)
}

// newRigAt runs the rig with hazel on a Flux instance the test started.
func newRigAt(t *testing.T, engine matcher.Matcher, flux siteagent.Flux, inst *fluxtest.Instance) *rig {
	t.Helper()
	r := &rig{t: t, now: time.Now(), dir: filepath.Join(t.TempDir(), "agent")}
	r.flux, r.inst = flux, inst
	r.pub, r.owner, _ = identity.GenerateKey()
	fleet := graph.NewFleet()
	r.events = events.New(events.NewMemory(0))
	r.events.Now = r.clock // one clock: what is learned from the log is set against the manager's time
	r.m = &manager.Manager{Fleet: fleet, Queue: events.Recording(queue.NewMemory(), r.events), Matcher: engine,
		Policy: policy.FCFS{}, Trans: transform.Stub{},
		Drivers: cluster.NewEmulatedRegistry(cluster.EmulatorConfig{}), Logger: log.New(io.Discard, "", 0)}
	r.link = agentlink.New(agentlink.NewMemory(), agentlink.Config{HeartbeatInterval: hb})
	r.link.Now = r.clock
	r.link.OnRecord = events.FromLink(r.events, r.m.Queue)
	r.m.Now = r.clock
	agentlink.Wire(r.link, r.m)
	r.server = api.NewServer(r.m)
	r.server.Auth = api.NewAuth(r.pub)
	r.server.Auth.Verifier.Now = r.clock
	r.server.Link = r.link
	r.server.Events = r.events
	r.srv = httptest.NewServer(r.server.Routes())
	t.Cleanup(r.srv.Close)
	r.agent = r.enroll("hazel", r.dir, r.flux)
	return r
}

func (r *rig) enroll(name, dir string, be siteagent.Backend) *siteagent.Agent {
	return r.enrollAs(name, dir, be, false)
}

// enrollAs enrolls a site; owned says the resources are an allocation we hold.
func (r *rig) enrollAs(name, dir string, be siteagent.Backend, owned bool, scopes ...string) *siteagent.Agent {
	r.t.Helper()
	secret, _, err := r.link.Enroll(agentlink.EnrollRequest{Cluster: name, Manager: "flux", Owned: owned, Scopes: scopes}, identity.KeyID(r.pub))
	if err != nil {
		r.t.Fatal(err)
	}
	token := protocol.Bootstrap{URL: r.srv.URL, Secret: secret}.Encode()
	if _, err := siteagent.Init(siteagent.InitOptions{Dir: dir, Token: token,
		Principal: identity.EncodePublic(r.pub), AllowPlainHTTP: true}); err != nil {
		r.t.Fatalf("agent init: %v", err)
	}
	a, err := siteagent.Open(dir, be, log.New(io.Discard, "", 0))
	if err != nil {
		r.t.Fatalf("agent open: %v", err)
	}
	a.Now = r.clock
	return a
}

// pull is one agent cycle, then one manager pass.
func (r *rig) pull() {
	r.t.Helper()
	if _, err := r.agent.Step(0); err != nil {
		r.t.Fatalf("agent step: %v", err)
	}
	r.m.Step()
}

func jobJSON(nodes, duration int, cmd ...string) []byte {
	command, _ := json.Marshal(cmd)
	return []byte(fmt.Sprintf(`{"version":1,
	 "resources":[{"type":"node","count":%d,"with":[{"type":"slot","count":1,"label":"default","with":[{"type":"core","count":1}]}]}],
	 "tasks":[{"command":%s,"slot":"default","count":{"per_slot":1}}],
	 "attributes":{"system":{"duration":%d,"job":{"name":"t"}}},
	 "requires":{}}`, nodes, command, duration))
}

// submit sends a signed jobspec through the real API, as the CLI does.
func (r *rig) submit(js []byte) string { return r.submitFor(js) }

// submitFor signs the jobspec for the named sites only (none: any site).
func (r *rig) submitFor(js []byte, sites ...string) string {
	r.t.Helper()
	signed, err := identity.SignJobspec(r.owner, js, identity.SignOptions{Now: r.clock(), Sites: sites})
	if err != nil {
		r.t.Fatal(err)
	}
	code, out := r.call(r.owner, "POST", "/v1/jobs/submit", signed)
	if code != http.StatusOK {
		r.t.Fatalf("submit: %d %s", code, out)
	}
	var resp struct{ ID string }
	_ = json.Unmarshal(out, &resp)
	return resp.ID
}

func (r *rig) call(key ed25519.PrivateKey, method, path string, body any) (int, []byte) {
	r.t.Helper()
	var raw []byte
	if body != nil {
		raw, _ = json.Marshal(body)
	}
	req, _ := http.NewRequest(method, r.srv.URL+path, bytes.NewReader(raw))
	if key != nil {
		identity.SignRequest(req, raw, identity.KeyID(key.Public().(ed25519.PublicKey)), key, r.clock())
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		r.t.Fatal(err)
	}
	defer resp.Body.Close()
	out, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, out
}

func (r *rig) job(id string) queue.Job {
	r.t.Helper()
	j, ok := r.m.Queue.Get(id)
	if !ok {
		r.t.Fatalf("job %s not found", id)
	}
	return j
}

// jobEvents reads the event log through the API, as a client would, and returns
// the events of one job that are about the job itself, with their kinds.
func (r *rig) jobEvents(id string) ([]events.Event, string) {
	r.t.Helper()
	code, out := r.call(r.owner, "GET", "/v1/events?kind=job.&limit=1000&job="+id, nil)
	if code != http.StatusOK {
		r.t.Fatalf("events: %d %s", code, out)
	}
	var page events.Page
	if err := json.Unmarshal(out, &page); err != nil {
		r.t.Fatal(err)
	}
	var kinds []string
	for _, e := range page.Events {
		kinds = append(kinds, strings.TrimPrefix(e.Kind, "job."))
	}
	return page.Events, strings.Join(kinds, " ")
}

func (r *rig) want(id string, st queue.State) queue.Job {
	r.t.Helper()
	j := r.job(id)
	if j.State != st {
		r.t.Fatalf("job %s: want %s, got %s (%s)", id, st, j.State, j.Note)
	}
	return j
}

func TestSignedJobRunsThroughTheAgent(t *testing.T) {
	r := newRig(t)
	r.pull() // first heartbeat carries the resource graph
	if ok, why := r.link.Placeable("hazel"); !ok {
		t.Fatalf("cluster should be placeable after a heartbeat: %s", why)
	}
	cg, _ := r.m.Fleet.Get("hazel")
	if cg.Reserves() {
		t.Fatal("a shared site must be satisfy-only: the control plane does not own its nodes")
	}

	// The job runs until the test lets it finish, and the site's scheduling
	// is stopped to begin with, so each state is seen as Flux reports it.
	cmd, finish := gated(t)
	r.inst.Hold()
	id := r.submit(jobJSON(1, 60, cmd...))
	r.m.Step()
	r.want(id, queue.Offered)
	if n := r.inst.Count(); n != 0 {
		t.Fatalf("nothing may reach the scheduler before the agent pulls the offer; flux has %d jobs", n)
	}

	r.pull() // agent takes the offer and submits
	r.pull() // its accept reaches the control plane
	j := r.want(id, queue.Pending)
	native := r.inst.WaitCount(1)[0].ID
	if !strings.Contains(j.Note, native) {
		t.Errorf("the note should carry the native id %s: %q", native, j.Note)
	}
	// What reached the scheduler is the user's jobspec without fluxq's
	// selection block, tagged with the work it belongs to.
	var held map[string]json.RawMessage
	_ = json.Unmarshal(r.inst.Jobspec(native), &held)
	if _, has := held["requires"]; has {
		t.Error("`requires` must be stripped: flux rejects keys it does not know")
	}
	var tasks []struct{ Command []string }
	_ = json.Unmarshal(held["tasks"], &tasks)
	if len(tasks) != 1 || strings.Join(tasks[0].Command, "\x00") != strings.Join(cmd, "\x00") || !bytes.Contains(held["attributes"], []byte(id)) {
		t.Errorf("the job in flux should carry the command and the work tag: %s", r.inst.Jobspec(native))
	}

	r.inst.Release()
	r.inst.WaitState(native, "RUN")
	r.pull()
	r.pull()
	r.want(id, queue.Running)
	finish()
	if res := r.inst.WaitResult(native); res != "COMPLETED" {
		t.Fatalf("the job ended %s in flux", res)
	}
	r.pull()
	r.pull()
	r.want(id, queue.Completed)

	// Many more pulls: the offer is never acted on twice.
	for i := 0; i < 5; i++ {
		r.pull()
	}
	if n := r.inst.Count(); n != 1 {
		t.Fatalf("one job must be submitted exactly once, flux has %d", n)
	}
}

func TestSitePolicyRefusesAndTheJobSaysWhy(t *testing.T) {
	r := newRig(t)
	r.pull()
	// Feasible on the fleet (4 nodes exist) but over the site's own limit of 1.
	id := r.submit(jobJSON(2, 60, "hostname"))
	r.m.Step()
	r.want(id, queue.Offered)
	r.pull()
	r.pull()
	r.m.Step()
	j := r.want(id, queue.Failed)
	if !strings.Contains(j.Note, "declined") || !strings.Contains(j.Note, "site policy allows 1") {
		t.Errorf("the job should say the site declined and why: %q", j.Note)
	}
	if n := r.inst.Count(); n != 0 {
		t.Fatalf("a job outside site policy must never reach the scheduler; flux has %d jobs", n)
	}

	// No duration is an unbounded job; refused.
	id = r.submit(jobJSON(1, 0, "hostname"))
	r.m.Step()
	r.pull()
	r.pull()
	r.m.Step()
	if j := r.want(id, queue.Failed); !strings.Contains(j.Note, "no duration") {
		t.Errorf("want a no-duration refusal: %q", j.Note)
	}
}

// The control plane is assumed compromised here: it offers work directly,
// skipping its own API checks. The site must still refuse everything the user
// did not sign.
func TestCompromisedControlPlaneCannotRunItsOwnWork(t *testing.T) {
	r := newRig(t)
	r.pull()
	good, _ := identity.SignJobspec(r.owner, jobJSON(1, 60, "hostname"), identity.SignOptions{Now: r.clock()})
	_, attacker, _ := identity.GenerateKey()

	swapped := *good
	swapped.Payload = bytes.Replace(good.Payload, []byte("hostname"), []byte("evilcmd!"), 1)
	theirs, _ := identity.SignJobspec(attacker, jobJSON(1, 60, "evil"), identity.SignOptions{Now: r.clock()})
	elsewhere, _ := identity.SignJobspec(r.owner, jobJSON(1, 60, "hostname"), identity.SignOptions{Now: r.clock(), Sites: []string{"other-site"}})

	offers := map[string]*identity.SignedJobspec{
		"w-swapped":   &swapped,  // user's signature, different command
		"w-attacker":  theirs,    // validly signed, by a key the site never listed
		"w-elsewhere": elsewhere, // user signed it, for a different site
	}
	for work, s := range offers {
		if _, err := r.link.Offer("hazel", work, 1, s); err != nil {
			t.Fatal(err)
		}
	}
	r.pull()
	r.pull()
	for work := range offers {
		w, err := r.link.Status(work, 1)
		if err != nil {
			t.Fatal(err)
		}
		if w.State != queue.Rejected || w.Reason == nil || w.Reason.Code != protocol.CodeUntrusted {
			t.Errorf("%s: want rejected as untrusted, got %s %+v", work, w.State, w.Reason)
		}
	}
	if n := r.inst.Count(); n != 0 {
		t.Fatalf("nothing unsigned by the user may reach the scheduler; %d did", n)
	}

	// Replay: the genuine signature runs once as the work it was first seen
	// with, and cannot be reused under another name.
	if _, err := r.link.Offer("hazel", "w-real", 1, good); err != nil {
		t.Fatal(err)
	}
	r.pull()
	if jobs := r.inst.WaitCount(1); r.inst.WaitResult(jobs[0].ID) != "COMPLETED" {
		t.Fatal("the genuine signed job should run")
	}
	if _, err := r.link.Offer("hazel", "w-replay", 1, good); err != nil {
		t.Fatal(err)
	}
	r.pull()
	r.pull()
	if w, _ := r.link.Status("w-replay", 1); w.State != queue.Rejected || w.Reason.Code != protocol.CodeUntrusted {
		t.Errorf("a signature reused for different work must be refused, got %s %+v", w.State, w.Reason)
	}
	// And only as many attempts as the user signed for.
	stmtAttempts := identity.DefaultMaxAttempts
	for a := 2; a <= stmtAttempts+1; a++ {
		if _, err := r.link.Offer("hazel", "w-real", a, good); err != nil {
			t.Fatal(err)
		}
		r.pull()
	}
	r.pull()
	r.inst.WaitCount(stmtAttempts)
	if n := r.inst.Count(); n != stmtAttempts {
		t.Errorf("a signature good for %d attempts started %d jobs", stmtAttempts, n)
	}
}

func TestAPIRefusesEveryoneButTheOwner(t *testing.T) {
	r := newRig(t)
	_, stranger, _ := identity.GenerateKey()
	for _, path := range []string{"/v1/jobs", "/v1/clusters", "/v1/agents", "/v1/audit", "/v1/events", "/v1/events?workflow=run-1&after=0"} {
		if code, _ := r.call(nil, "GET", path, nil); code != http.StatusUnauthorized {
			t.Errorf("%s unsigned: want 401, got %d", path, code)
		}
		if code, _ := r.call(stranger, "GET", path, nil); code != http.StatusUnauthorized {
			t.Errorf("%s signed by a stranger: want 401, got %d", path, code)
		}
		if code, out := r.call(r.owner, "GET", path, nil); code != http.StatusOK {
			t.Errorf("%s signed by the owner: want 200, got %d %s", path, code, out)
		}
	}
	// A plain jobspec is not work, even from the owner.
	var plain json.RawMessage = jobJSON(1, 60, "hostname")
	if code, _ := r.call(r.owner, "POST", "/v1/jobs/submit", plain); code != http.StatusBadRequest {
		t.Errorf("unsigned jobspec: want 400, got %d", code)
	}
	// A signed jobspec is accepted once.
	signed, _ := identity.SignJobspec(r.owner, jobJSON(1, 60, "hostname"), identity.SignOptions{Now: r.clock()})
	if code, out := r.call(r.owner, "POST", "/v1/jobs/submit", signed); code != http.StatusOK {
		t.Fatalf("signed submit: %d %s", code, out)
	}
	if code, _ := r.call(r.owner, "POST", "/v1/jobs/submit", signed); code != http.StatusConflict {
		t.Errorf("the same signed statement twice: want 409, got %d", code)
	}
	// A cluster name that exists cannot be registered over.
	if code, _ := r.call(r.owner, "POST", "/v1/clusters/register", map[string]string{"name": "hazel", "manager": "k8s-job"}); code != http.StatusConflict {
		t.Errorf("registering over an agent's cluster: want 409, got %d", code)
	}
	if _, _, err := r.link.Enroll(agentlink.EnrollRequest{Cluster: "hazel", Manager: "flux"}, "k"); err == nil {
		t.Error("enrolling a second agent under a live cluster name must be refused")
	}
}

func TestAgentsAreSeparateAndRevocable(t *testing.T) {
	r := newRig(t)
	other := r.enroll("birch", filepath.Join(t.TempDir(), "birch"), r.flux) // it is never given work here
	r.pull()

	// birch signs with its own key but asks for hazel's messages.
	body, _ := json.Marshal(protocol.Batch{V: 1, Agent: r.agent.Config.Agent})
	req, _ := http.NewRequest("POST", r.srv.URL+"/v1/agents/"+r.agent.Config.Agent+"/sync", bytes.NewReader(body))
	birchKey, err := identity.LoadPrivate(filepath.Join(other.Dir, "agent.key"))
	if err != nil {
		t.Fatal(err)
	}
	identity.SignRequest(req, body, other.Config.Agent, birchKey, r.clock())
	resp, _ := http.DefaultClient.Do(req)
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("one agent must not be able to pull as another: got %d", resp.StatusCode)
	}

	// Work offered to hazel cannot be answered by birch.
	signed, _ := identity.SignJobspec(r.owner, jobJSON(1, 60, "hostname"), identity.SignOptions{Now: r.clock()})
	if _, err := r.link.Offer("hazel", "w1", 1, signed); err != nil {
		t.Fatal(err)
	}
	env, _ := protocol.Pack(protocol.TypeAccept, other.Config.Agent, 1, r.clock(), protocol.Accept{Work: "w1", Attempt: 1, Native: "stolen"})
	if _, err := r.link.Sync(other.Config.Agent, protocol.Batch{Messages: []protocol.Envelope{env}}, 0); err != nil {
		t.Fatal(err)
	}
	if w, _ := r.link.Status("w1", 1); w.State != queue.Offered || w.Native != "" {
		t.Fatalf("another agent's accept must be ignored, got %s native=%q", w.State, w.Native)
	}

	// Revocation: the key stops working at once and the cluster leaves.
	if code, _ := r.call(r.owner, "POST", "/v1/agents/"+r.agent.Config.Agent+"/revoke", nil); code != http.StatusNoContent {
		t.Fatalf("revoke: %d", code)
	}
	if _, err := r.agent.Step(0); err == nil || !strings.Contains(err.Error(), "401") {
		t.Fatalf("a revoked agent must be refused, got %v", err)
	}
	if _, still := r.m.Fleet.Get("hazel"); still {
		t.Error("a revoked agent's cluster must leave the fleet")
	}
	if w, _ := r.link.Status("w1", 1); w.State != queue.Lost {
		t.Errorf("work held by a revoked agent is lost, got %s", w.State)
	}
}

func TestSilentAgentStopsReceivingAndItsWorkIsReplanned(t *testing.T) {
	r := newRig(t)
	r.inst.Hold() // the site is busy: the job waits in its queue
	r.pull()
	id := r.submit(jobJSON(1, 60, "hostname"))
	r.m.Step()
	r.pull()
	r.pull()
	r.want(id, queue.Pending)

	online := r.m.Satisfy(mustSpec(t, jobJSON(1, 60, "hostname")))
	if len(online) != 1 || online[0].Offline != "" || online[0].FreeNodes == 0 {
		t.Fatalf("a cluster that is reporting must show what it has: %+v", online)
	}

	r.advance(4 * hb) // past StaleAfter, before LostAfter
	if ok, _ := r.link.Placeable("hazel"); ok {
		t.Fatal("a cluster whose agent is silent must stop taking new work")
	}
	// What it last reported is no longer counted on.
	gone := r.m.Satisfy(mustSpec(t, jobJSON(1, 60, "hostname")))
	if len(gone) != 1 || !strings.Contains(gone[0].Offline, "no heartbeat") || gone[0].FreeNow || gone[0].FreeNodes != 0 {
		t.Fatalf("a silent cluster must be shown offline with nothing free: %+v", gone)
	}
	if d := r.m.SatisfyDispatchable(mustSpec(t, jobJSON(1, 60, "hostname"))); len(d) != 0 {
		t.Fatalf("a silent cluster must not be offered to sign a job for: %+v", d)
	}
	waiting := r.submit(jobJSON(1, 60, "hostname"))
	r.m.Step()
	if j := r.want(waiting, queue.Submitted); !strings.Contains(j.Note, "no heartbeat") {
		t.Fatalf("a job with only an offline cluster to go to must wait and say why: %q", j.Note)
	}
	r.m.Step()
	r.want(id, queue.Pending) // not lost yet

	r.advance(5 * hb)
	r.m.Step()
	r.m.Step()
	j := r.job(id)
	if j.State == queue.Pending || j.State == queue.Running {
		t.Fatalf("work on a silent agent must not stay %s", j.State)
	}
	// When the agent comes back it is told to stop the job it still has.
	r.pull()
	if jobs := r.inst.WaitCount(1); r.inst.WaitResult(jobs[0].ID) != "CANCELED" {
		t.Fatalf("the returning agent must be told to cancel the superseded attempt: %+v", r.inst.Jobs())
	}
	// And one heartbeat is enough to be back: its resources count again and
	// the job that waited for it goes out.
	if back := r.m.Satisfy(mustSpec(t, jobJSON(1, 60, "hostname"))); len(back) != 1 || back[0].Offline != "" {
		t.Fatalf("a cluster heard from again must be online: %+v", back)
	}
	r.m.Step()
	if j := r.job(waiting); j.State == queue.Submitted {
		t.Fatalf("the waiting job must be sent once its cluster is back: %s (%s)", j.State, j.Note)
	}
}

// Right after enrollment, or after the control plane restarts, a cluster is in
// the fleet before its agent has said what it has. A job submitted in that
// window must wait for the report, not be failed as impossible.
func TestJobWaitsForAClusterThatHasNotReportedYet(t *testing.T) {
	r := newRig(t)
	id := r.submit(jobJSON(1, 60, "hostname"))
	r.m.Step()
	j := r.want(id, queue.Submitted)
	if !strings.Contains(j.Note, "no resource report yet from hazel") {
		t.Errorf("the job should say what it is waiting for: %q", j.Note)
	}
	r.pull() // the heartbeat arrives; the same pass can now place it
	r.want(id, queue.Offered)
}

func TestUserCancelReachesTheSite(t *testing.T) {
	r := newRig(t)
	r.inst.Hold()
	r.pull()
	id := r.submit(jobJSON(1, 60, "sleep", "300"))
	r.m.Step()
	r.pull()
	r.pull()
	r.want(id, queue.Pending)
	if code, _ := r.call(r.owner, "POST", "/v1/jobs/"+id+"/cancel", nil); code != http.StatusOK {
		t.Fatalf("cancel: %d", code)
	}
	r.want(id, queue.Cancelled)
	r.pull()
	if jobs := r.inst.WaitCount(1); r.inst.WaitResult(jobs[0].ID) != "CANCELED" {
		t.Fatalf("the cancel must reach the scheduler: %+v", r.inst.Jobs())
	}
}

func TestAgentRefusesUnsafeFiles(t *testing.T) {
	r := newRig(t)
	if err := os.Chmod(filepath.Join(r.dir, "policy.json"), 0o666); err != nil {
		t.Fatal(err)
	}
	if _, err := siteagent.Open(r.dir, r.flux, nil); err == nil {
		t.Error("a policy file others can write must stop the agent")
	}
	_ = os.Chmod(filepath.Join(r.dir, "policy.json"), 0o600)
	if err := os.WriteFile(filepath.Join(r.dir, "policy.json"), []byte(`{"principals":["`+identity.EncodePublic(r.pub)+`"]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := siteagent.Open(r.dir, r.flux, nil); err == nil {
		t.Error("a policy with no limits must be refused, not read as unlimited")
	}
}

// step is one pull by some other agent of the rig.
func (r *rig) step(a *siteagent.Agent) {
	r.t.Helper()
	if _, err := a.Step(0); err != nil {
		r.t.Fatalf("agent %s step: %v", a.Config.Cluster, err)
	}
}

// A job is signed for one site unless the user says otherwise, and then it is
// never placed anywhere else: when that site is lost it waits for that site or fails, where
// the user can see it; it is not quietly started a second time on another site
// while the first may still be running it. Signed for any site, the same job
// is moved.
func TestJobSignedForOneSiteNeverMoves(t *testing.T) {
	for _, tc := range []struct {
		name  string
		sites []string
		moves bool
	}{
		{"signed for hazel", []string{"hazel"}, false},
		{"signed for any site", nil, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRig(t)
			r.inst.Hold() // hazel is busy: the job it is given waits there
			birchFlux, birchInst := site(t, 1)
			birch := r.enroll("birch", filepath.Join(t.TempDir(), "birch"), birchFlux)
			r.pull()
			r.step(birch)

			var id string
			if tc.sites != nil {
				id = r.submitFor(jobJSON(1, 60, "hostname"), tc.sites...)
			} else {
				// Signed for anywhere, it could start on either. Hold birch
				// back so it starts on hazel, as the bound job does.
				r.advance(4 * hb)
				r.pull()
				id = r.submit(jobJSON(1, 60, "hostname"))
			}
			r.m.Step()
			r.pull()
			r.pull()
			if j := r.want(id, queue.Pending); j.ClusterID != "hazel" {
				t.Fatalf("the job should have started on hazel, got %s", j.ClusterID)
			}
			if tc.sites != nil && len(r.job(id).Sites) != 1 {
				t.Fatalf("the job must remember the sites it was signed for: %v", r.job(id).Sites)
			}

			// hazel goes silent for good; birch stays healthy.
			for i := 0; i < 10; i++ {
				r.advance(hb)
				r.step(birch)
				r.m.Step()
			}
			for i := 0; i < 3; i++ {
				r.step(birch)
				r.m.Step()
			}
			j := r.job(id)
			if tc.moves {
				if j.ClusterID != "birch" {
					t.Fatalf("a job signed for any site should move to birch: on %q, state %s (%s)", j.ClusterID, j.State, j.Note)
				}
				birchInst.WaitCount(1)
				if n := birchInst.Count(); n != 1 {
					t.Fatalf("the moved job should be in birch's queue once, flux has %d", n)
				}
				return
			}
			if n := birchInst.Count(); n != 0 {
				t.Fatalf("a job signed for hazel reached birch's scheduler (%d jobs)", n)
			}
			// It waits for its own site (or fails there); either way it says
			// which site, and it is not running anywhere else.
			if j.State.InFlight() || j.ClusterID == "birch" || !strings.Contains(j.Note, "hazel") {
				t.Fatalf("a job signed for a site that is gone must wait for it or fail, not move: on %q, state %s (%s)", j.ClusterID, j.State, j.Note)
			}
		})
	}

	// And a job signed for a site that cannot hold it says so.
	r := newRig(t)
	r.pull()
	id := r.submitFor(jobJSON(64, 60, "hostname"), "hazel")
	r.m.Step()
	if j := r.want(id, queue.Failed); !strings.Contains(j.Note, "signed for hazel only") {
		t.Errorf("the job should say it was bound to a site that cannot run it: %q", j.Note)
	}
	// One signed for a site that has not joined yet waits for it.
	id = r.submitFor(jobJSON(1, 60, "hostname"), "not-yet")
	r.m.Step()
	if j := r.want(id, queue.Submitted); !strings.Contains(j.Note, "not-yet") {
		t.Errorf("the job should wait for its site: %q", j.Note)
	}
}

// The two kinds of resource, side by side, on each placement engine. An
// allocation we own is modelled exactly: it is used first, it fills, and the
// control plane knows when it is full without asking. A shared site is only
// ever offered work; whether it has room is its scheduler's business.
func TestOwnedAllocationIsExactAndComesFirst(t *testing.T) {
	engines := map[string]func() matcher.Matcher{
		"sim": func() matcher.Matcher {
			m := matcher.NewSim(nil)
			return matcher.Compose(m, m)
		},
		"matchbox+foldmatch": func() matcher.Matcher {
			feas, err := matcher.NewMatchbox(nil, "")
			if err != nil {
				t.Fatal(err)
			}
			place, err := matcher.NewFold(nil)
			if err != nil {
				t.Fatal(err)
			}
			return matcher.Compose(feas, place)
		},
	}
	for name, mk := range engines {
		t.Run(name, func(t *testing.T) {
			r := newRigWith(t, mk())
			// The allocation is the worse fit for a one-node job (8 nodes
			// against hazel's 4), so only being ours puts it first.
			const size = 8
			allocFlux, allocInst := site(t, size)
			allocInst.Hold() // jobs sent there wait until the test lets them run
			alloc := r.enrollAs("alloc", filepath.Join(t.TempDir(), "alloc"), allocFlux, true)
			r.pull()
			r.step(alloc)
			if cg, _ := r.m.Fleet.Get("alloc"); !cg.Reserves() {
				t.Fatal("an owned allocation must be allocated from")
			}

			var ids []string
			for i := 0; i < size; i++ {
				id := r.submitFor(jobJSON(1, 60, "hostname"))
				r.m.Step()
				if j := r.want(id, queue.Offered); j.ClusterID != "alloc" {
					t.Fatalf("job %d went to %s; the owned allocation has room and comes first", i, j.ClusterID)
				}
				ids = append(ids, id)
			}
			// It is full, and we know it: the next job goes to the shared site.
			over := r.submitFor(jobJSON(1, 60, "hostname"))
			r.m.Step()
			if j := r.want(over, queue.Offered); j.ClusterID != "hazel" {
				t.Fatalf("the allocation is full; overflow should go to the shared site, got %s", j.ClusterID)
			}
			// The shared site, by contrast, is offered work with no count of
			// its nodes kept here: only the number of jobs it has said it
			// takes at once (four, its policy's max_active_jobs). It has one;
			// three more are offered, and the next waits here for room, not
			// offered, so the site never has to turn it away.
			for i := 0; i < 3; i++ {
				id := r.submitFor(jobJSON(1, 60, "hostname"), "hazel")
				r.m.Step()
				r.want(id, queue.Offered)
			}
			fifth := r.submitFor(jobJSON(1, 60, "hostname"), "hazel")
			r.m.Step()
			if j := r.want(fifth, queue.Submitted); !strings.Contains(j.Note, "full: it has 4 of our jobs") {
				t.Fatalf("a job for a site at its limit should wait here: %q", j.Note)
			}

			// A job bound to the full allocation waits. It is not offered, so
			// the site never has to turn it down.
			bound := r.submitFor(jobJSON(1, 60, "hostname"), "alloc")
			r.m.Step()
			if j := r.want(bound, queue.Submitted); !strings.Contains(j.Note, "none with free capacity") {
				t.Fatalf("a job for a full allocation should wait for room: %q", j.Note)
			}
			// The jobs the allocation took finish; the waiting job gets a node.
			r.step(alloc)
			r.step(alloc)
			r.m.Step()
			r.want(ids[0], queue.Pending)
			allocInst.Release()
			for _, j := range allocInst.WaitCount(1) {
				if res := allocInst.WaitResult(j.ID); res != "COMPLETED" {
					t.Fatalf("job %s in the allocation ended %s", j.ID, res)
				}
			}
			r.step(alloc)
			r.step(alloc)
			r.m.Step()
			r.m.Step()
			if j := r.job(bound); j.State != queue.Offered || j.ClusterID != "alloc" {
				t.Fatalf("after a job ends the waiting one should be placed on the allocation: %s on %q (%s)", j.State, j.ClusterID, j.Note)
			}
		})
	}
}

// The user, at the site, asks the site scheduler for an allocation. Nothing
// else is needed: the agent already running there reports it, and once the
// site starts it the allocation is a cluster of its own in the fleet, ours,
// exactly modelled, and used before any shared queue.
func TestAllocationMadeAtTheSiteBecomesAPriorityCluster(t *testing.T) {
	sim := matcher.NewSim(nil)
	r := newRigWith(t, matcher.Compose(sim, sim))
	birchFlux, birchInst := site(t, 4)
	dir := filepath.Join(t.TempDir(), "birch")
	birch := r.enrollAs("birch", dir, birchFlux, false,
		protocol.ScopeReport, protocol.ScopeAcceptWork, protocol.ScopeAllocate)
	if !strings.Contains(strings.Join(birch.Config.Scopes, ","), protocol.ScopeAllocate) {
		t.Fatalf("the agent should know it may add allocations: %v", birch.Config.Scopes)
	}
	// A heartbeat is only taken if it is newer than the last, so time moves.
	step := func() { r.advance(time.Second); r.step(birch) }
	pull := func() { r.advance(time.Second); r.pull() }
	pull()
	step()

	birchInst.Hold() // the site does not start the allocation yet
	a, err := siteagent.NewAllocation(dir, birchFlux, siteagent.AllocRequest{Name: "a1", Nodes: 2, Walltime: time.Hour}, r.clock())
	if err != nil {
		t.Fatal(err)
	}
	birchInst.WaitState(a.Native, "SCHED")
	if _, err := siteagent.NewAllocation(dir, birchFlux, siteagent.AllocRequest{Name: "a1", Nodes: 2, Walltime: time.Hour}, r.clock()); err == nil {
		t.Fatal("two allocations must not share a name")
	}
	// The site has not started it: it is known, and not yet a cluster.
	step()
	if _, in := r.m.Fleet.Get("birch.a1"); in {
		t.Fatal("an allocation that has not started must not be in the fleet")
	}
	if got := r.link.Allocations(birch.Config.Agent); len(got) != 1 || got[0].State != protocol.AllocPending {
		t.Fatalf("the control plane should know a pending allocation: %+v", got)
	}

	// The site starts it: a batch job, with a Flux instance of its own on
	// the two nodes. The agent reports it once that instance answers.
	birchInst.Release()
	birchInst.WaitState(a.Native, "RUN")
	for deadline := time.Now().Add(60 * time.Second); ; time.Sleep(100 * time.Millisecond) {
		step() // reports it running, with its graph
		if _, in := r.m.Fleet.Get("birch.a1"); in {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the running allocation never joined the fleet")
		}
	}
	within, err := birchFlux.Within(a.Native)
	if err != nil {
		t.Fatal(err)
	}
	inner := fluxtest.At(t, within.(siteagent.Flux).URI)
	inner.Hold() // jobs sent into the allocation wait until the test lets them run
	cg, in := r.m.Fleet.Get("birch.a1")
	if !in || !cg.Reserves() || cg.Cfg("site") != "birch" {
		t.Fatalf("a running allocation is an owned cluster of the fleet: in=%v cfg=%v", in, cg.Config)
	}
	if ok, why := r.link.Placeable("birch.a1"); !ok {
		t.Fatalf("it should take work: %s", why)
	}

	// Jobs go into it first, through the same agent, to ITS scheduler.
	first := r.submit(jobJSON(1, 60, "hostname"))
	forSite := r.submitFor(jobJSON(1, 600, "sleep", "600"), "birch") // signed for the site covers its allocation
	r.m.Step()
	for _, id := range []string{first, forSite} {
		if j := r.want(id, queue.Offered); j.ClusterID != "birch.a1" {
			t.Fatalf("job %s went to %s; the allocation has room and comes first", id, j.ClusterID)
		}
	}
	// Two nodes, two jobs: it is full and we know it. The next goes to a shared queue.
	over := r.submit(jobJSON(1, 60, "hostname"))
	r.m.Step()
	if j := r.want(over, queue.Offered); j.ClusterID == "birch.a1" {
		t.Fatal("the allocation is full; a third job must not be put on it")
	}
	step()
	step()
	pull()
	pull()
	r.m.Step()
	r.want(first, queue.Pending)
	inner.WaitCount(2)
	if n := inner.Count(); n != 2 {
		t.Fatalf("both jobs should be in the allocation's own scheduler, got %d", n)
	}
	// The site's own queue holds the allocation itself, and nothing else
	// unless the overflow job was sent there.
	if n := birchInst.Count(); n != 1 && r.job(over).ClusterID != "birch" {
		t.Fatalf("a job for the allocation reached the site's shared queue (%d jobs there)", n)
	}
	// The allocation runs them: the short one ends, the long one keeps going.
	inner.Release()
	inner.WaitFor("one job completed and the other running", func(jobs []fluxtest.Job) bool {
		done, running := 0, 0
		for _, j := range jobs {
			switch {
			case j.Result == "COMPLETED":
				done++
			case j.State == "RUN":
				running++
			}
		}
		return done == 1 && running == 1
	})
	step()
	step()
	r.m.Step()
	r.want(first, queue.Completed)
	r.want(forSite, queue.Running)

	// A job that would outlive the allocation is not started in it.
	long := r.submitFor(jobJSON(1, 7200, "hostname"), "birch.a1")
	r.m.Step()
	if j := r.want(long, queue.Submitted); !strings.Contains(j.Note, "the allocation ends in") {
		t.Fatalf("a job longer than the allocation should wait and say why: %q", j.Note)
	}
	if code, _ := r.call(r.owner, "POST", "/v1/jobs/"+long+"/cancel", nil); code >= 300 {
		t.Fatalf("cancel: %d", code)
	}

	// The site takes the nodes back while a job is still in there. The
	// cluster leaves the fleet and the job is planned again, not left hanging
	// and not failed: it was signed for the site, so the shared queue takes it.
	if err := siteagent.ReleaseAllocation(dir, birchFlux, "a1"); err != nil {
		t.Fatal(err)
	}
	if res := birchInst.WaitResult(a.Native); res != "CANCELED" {
		t.Fatalf("the released allocation ended %s at the site", res)
	}
	step()
	if _, in := r.m.Fleet.Get("birch.a1"); in {
		t.Fatal("an allocation that ended must leave the fleet")
	}
	r.m.Step()
	r.m.Step()
	if j := r.job(forSite); j.ClusterID != "birch" || j.State != queue.Offered {
		t.Fatalf("the job that lost its allocation should be offered to the site's queue: %s on %q (%s)", j.State, j.ClusterID, j.Note)
	}
	if len(r.link.Allocations(birch.Config.Agent)) != 0 {
		t.Fatal("the control plane must forget an allocation that ended")
	}
}

// Adding clusters is a permission. An agent enrolled without it can report
// allocations all it likes; none of them joins the fleet.
func TestAllocationsNeedTheScope(t *testing.T) {
	r := newRig(t) // hazel: report and accept_work only
	r.pull()
	a, err := siteagent.NewAllocation(r.dir, r.flux, siteagent.AllocRequest{Name: "a1", Nodes: 2, Walltime: time.Hour}, r.clock())
	if err != nil {
		t.Fatal(err)
	}
	r.inst.WaitState(a.Native, "RUN") // the site starts it; the agent may still not add it
	r.advance(time.Second)
	r.pull()
	r.advance(time.Second)
	r.pull()
	if _, in := r.m.Fleet.Get("hazel.a1"); in {
		t.Fatal("an agent without the allocate scope must not be able to add a cluster")
	}
	if len(r.link.Allocations(r.agent.Config.Agent)) != 0 {
		t.Fatal("its allocations must not be recorded either")
	}
	// It still does its ordinary work.
	id := r.submit(jobJSON(1, 60, "hostname"))
	r.m.Step()
	if j := r.want(id, queue.Offered); j.ClusterID != "hazel" {
		t.Fatalf("got %s", j.ClusterID)
	}
}

func mustSpec(t *testing.T, raw []byte) jobspec.Jobspec {
	t.Helper()
	var js jobspec.Jobspec
	if err := json.Unmarshal(raw, &js); err != nil {
		t.Fatal(err)
	}
	return js
}

// The files in an agent directory are replaced by rename, so a directory that
// others can write is as bad as a policy file that others can write.
func TestAgentRefusesADirectoryOthersCanWrite(t *testing.T) {
	r := newRig(t)
	if _, err := siteagent.Open(r.dir, r.flux, nil); err != nil {
		t.Fatalf("a private agent directory must open: %v", err)
	}
	for _, mode := range []os.FileMode{0o770, 0o707, 0o777} {
		if err := os.Chmod(r.dir, mode); err != nil {
			t.Fatal(err)
		}
		if _, err := siteagent.Open(r.dir, r.flux, nil); err == nil {
			t.Errorf("an agent directory with mode %04o must be refused", mode)
		}
	}
	_ = os.Chmod(r.dir, 0o700)

	// The agent key is held to the same standard as a user key.
	if err := os.Chmod(filepath.Join(r.dir, "agent.key"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := siteagent.Open(r.dir, r.flux, nil); err == nil {
		t.Error("an agent key others can read must stop the agent")
	}
	if _, err := siteagent.Open(t.TempDir(), r.flux, nil); err == nil {
		t.Error("a directory that was never enrolled must not open")
	}
	if _, err := siteagent.ReadConfig(t.TempDir()); err == nil {
		t.Error("a directory that was never enrolled has no config")
	}
	if cfg, err := siteagent.ReadConfig(r.dir); err != nil || cfg.Cluster != "hazel" || cfg.Agent == "" {
		t.Errorf("config of an enrolled directory: %+v %v", cfg, err)
	}
}

// Init must not leave anything behind, or spend the token, when it is given
// something it will not use.
func TestAgentInitRefusesBadInput(t *testing.T) {
	r := newRig(t)
	secret, _, err := r.link.Enroll(agentlink.EnrollRequest{Cluster: "birch", Manager: "flux"}, "k")
	if err != nil {
		t.Fatal(err)
	}
	pub := identity.EncodePublic(r.pub)
	good := protocol.Bootstrap{URL: r.srv.URL, Secret: secret}.Encode()
	remote := protocol.Bootstrap{URL: "http://control.example.org", Secret: secret}.Encode()
	for name, opt := range map[string]siteagent.InitOptions{
		"not a principal":         {Token: good, Principal: "nobody", AllowPlainHTTP: true},
		"not a token":             {Token: "hello", Principal: pub, AllowPlainHTTP: true},
		"plain http, not allowed": {Token: good, Principal: pub},
		"plain http, remote host": {Token: remote, Principal: pub, AllowPlainHTTP: true},
		"wrong secret":            {Token: protocol.Bootstrap{URL: r.srv.URL, Secret: "guess"}.Encode(), Principal: pub, AllowPlainHTTP: true},
	} {
		opt.Dir = filepath.Join(t.TempDir(), "agent")
		if _, err := siteagent.Init(opt); err == nil {
			t.Errorf("%s: init must fail", name)
		}
		if _, err := os.Stat(filepath.Join(opt.Dir, "agent.key")); err == nil {
			t.Errorf("%s: a failed init must not leave a key behind", name)
		}
	}
	// A directory that already holds an agent is never reused.
	if _, err := siteagent.Init(siteagent.InitOptions{Dir: r.dir, Token: good, Principal: pub, AllowPlainHTTP: true}); err == nil {
		t.Error("init over an existing agent must be refused")
	}
	// None of that spent the token: the principal can also be a key file.
	keyFile := filepath.Join(t.TempDir(), "owner.pub")
	if err := os.WriteFile(keyFile, []byte(pub+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(t.TempDir(), "birch")
	cfg, err := siteagent.Init(siteagent.InitOptions{Dir: dir, Token: good, Principal: keyFile, AllowPlainHTTP: true})
	if err != nil || cfg.Cluster != "birch" {
		t.Fatalf("init with a key file: %+v %v", cfg, err)
	}
	for _, name := range []string{"agent.key", "config.json", "policy.json"} {
		if info, err := os.Stat(filepath.Join(dir, name)); err != nil || info.Mode().Perm()&0o077 != 0 {
			t.Errorf("%s must exist and be private: %v", name, err)
		}
	}
	if info, err := os.Stat(dir); err != nil || info.Mode().Perm() != 0o700 {
		t.Errorf("the agent directory must be 0700: %v", info.Mode().Perm())
	}
}

// Run is the loop `fluxq agent run` sits in: it pulls until told to stop, and
// a control plane that is unreachable is retried, not fatal.
func TestRunPullsUntilStopped(t *testing.T) {
	r := newRig(t)
	r.agent.Config.HeartbeatS = 1
	stop := make(chan struct{})
	done := make(chan error, 1)
	go func() { done <- r.agent.Run(stop) }()

	deadline := time.Now().Add(10 * time.Second)
	for {
		if ok, _ := r.link.Placeable("hazel"); ok {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the running agent never reported its resources")
		}
		time.Sleep(20 * time.Millisecond)
	}
	// The control plane goes away; the agent keeps trying and stops when asked.
	r.srv.Close()
	time.Sleep(300 * time.Millisecond)
	close(stop)
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("run: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the agent did not stop")
	}
}

// The site can pause its agent while it is pulling, and resume it. Paused, it
// takes nothing new; what it already has keeps running and is still reported,
// and a cancel is still obeyed. A job that was on its way when the pause came
// goes back to waiting for the site; it is not failed as declined.
func TestPausedAgentTakesNoNewWork(t *testing.T) {
	r := newRig(t)
	r.pull()

	// One job is already running at the site when the pause comes.
	cmd, finish := gated(t)
	running := r.submit(jobJSON(1, 60, cmd...))
	r.m.Step()
	r.pull()
	native := r.inst.WaitCount(1)[0].ID
	r.inst.WaitState(native, "RUN")
	r.pull()
	r.pull()
	r.want(running, queue.Running)

	// A second is offered, and the pause lands before the agent collects it.
	caught := r.submitFor(jobJSON(1, 60, "hostname"), "hazel")
	r.m.Step()
	r.want(caught, queue.Offered)
	if err := siteagent.Pause(r.dir, "maintenance"); err != nil {
		t.Fatal(err)
	}
	r.advance(time.Second)
	r.pull()
	r.advance(time.Second)
	r.pull()
	r.m.Step()
	if ok, why := r.link.Placeable("hazel"); ok || !strings.Contains(why, "paused") {
		t.Fatalf("the control plane must know the site is paused: %v %q", ok, why)
	}
	j := r.want(caught, queue.Submitted)
	if len(j.Declined) != 0 || !strings.Contains(j.Note, "paused") {
		t.Fatalf("a job handed back by a paused site waits for it and says why: declined=%v note=%q", j.Declined, j.Note)
	}
	// Nothing new is sent while it is paused.
	later := r.submit(jobJSON(1, 60, "hostname"))
	r.m.Step()
	r.want(later, queue.Submitted) // it queues behind the first, which says why it waits
	if n := r.inst.Count(); n != 1 {
		t.Fatalf("a paused agent submitted work: flux has %d jobs", n)
	}

	// The job that was already there is still reported, to its end.
	finish()
	if res := r.inst.WaitResult(native); res != "COMPLETED" {
		t.Fatalf("the running job ended %s", res)
	}
	r.advance(time.Second)
	r.pull()
	r.advance(time.Second)
	r.pull()
	r.want(running, queue.Completed)

	// Resumed, both waiting jobs go out and run.
	if err := siteagent.Resume(r.dir); err != nil {
		t.Fatal(err)
	}
	if err := siteagent.Resume(r.dir); err != nil {
		t.Fatalf("resuming an agent that is not paused is not an error: %v", err)
	}
	for i := 0; i < 4; i++ {
		r.advance(time.Second)
		r.pull()
	}
	for _, j := range r.inst.WaitCount(3) {
		if res := r.inst.WaitResult(j.ID); res != "COMPLETED" {
			t.Fatalf("job %s ended %s after the resume", j.ID, res)
		}
	}
	for i := 0; i < 2; i++ {
		r.advance(time.Second)
		r.pull()
	}
	r.want(caught, queue.Completed)
	r.want(later, queue.Completed)

	if err := siteagent.Pause(t.TempDir(), ""); err == nil {
		t.Error("pausing a directory that holds no agent must be an error")
	}
}

// Two sites the same in every way but one: hazel's queue is deep with work
// that is not ours, and birch is idle. Each site says how long a new job
// would wait, and the job goes where it starts sooner. Without that the two
// tie and the choice is a coin toss.
func TestJobGoesToTheSiteWhereItStartsSooner(t *testing.T) {
	r := newRig(t)
	birchFlux, birchInst := site(t, 4)
	birch := r.enroll("birch", filepath.Join(t.TempDir(), "birch"), birchFlux)

	// Somebody else's work at hazel, put there directly: one job on every
	// node for up to ten minutes, and another like it waiting behind.
	busy := r.inst.Flux("submit", "-N4", "-t", "10m", "sleep", "600")
	r.inst.WaitState(busy, "RUN")
	r.inst.Flux("submit", "-N4", "-t", "10m", "sleep", "600")
	r.inst.WaitCount(2)

	r.pull()
	r.step(birch)
	r.m.Step()

	one := mustSpec(t, jobJSON(1, 60, "hostname"))
	waits := map[string]int{}
	ranked := r.m.Satisfy(one)
	for _, c := range ranked {
		if c.EstWaitS == nil {
			t.Fatalf("%s gave no estimate of its wait: %+v", c.Cluster, c)
		}
		waits[c.Cluster] = *c.EstWaitS
	}
	if len(ranked) != 2 || ranked[0].Cluster != "birch" {
		t.Fatalf("the idle site must rank first: %+v", ranked)
	}
	if waits["birch"] != 0 {
		t.Errorf("an idle site reported a wait of %ds", waits["birch"])
	}
	// One job with up to ten minutes left, and ten more behind it.
	if w := waits["hazel"]; w < 1000 || w > 1200 {
		t.Errorf("hazel's wait: %ds, want about twenty minutes", w)
	}
	if _, tr := r.m.SatisfyWithTrace(one); len(tr.TiedAtTop) != 0 || tr.Selected != "birch" {
		t.Errorf("the choice must be a decision, not a tie: selected %q, tied %v", tr.Selected, tr.TiedAtTop)
	}

	// And that is where the work really goes, every time.
	for i := 0; i < 4; i++ {
		id := r.submit(jobJSON(1, 60, "hostname"))
		r.m.Step()
		if j := r.want(id, queue.Offered); j.ClusterID != "birch" {
			t.Fatalf("job %d was offered to %s, where it would wait %ds", i, j.ClusterID, waits[j.ClusterID])
		}
		r.step(birch)
		r.m.Step()
	}
	for _, j := range birchInst.WaitCount(4) {
		if res := birchInst.WaitResult(j.ID); res != "COMPLETED" {
			t.Errorf("job %s at birch ended %s", j.ID, res)
		}
	}
	if n := r.inst.Count(); n != 2 {
		t.Errorf("hazel has %d jobs, want only the two that were there", n)
	}

	// The estimate follows the site: when hazel's queue clears, so does its wait.
	r.inst.Flux("cancel", "--all")
	r.inst.WaitFor("hazel's queue to clear", func(jobs []fluxtest.Job) bool {
		for _, j := range jobs {
			if j.State != "INACTIVE" {
				return false
			}
		}
		return true
	})
	r.advance(time.Second)
	r.pull()
	if w, known := r.link.Wait("hazel", 1); !known || w != 0 {
		t.Errorf("hazel is idle again and reports a wait of %ds (known=%v)", w, known)
	}
}

// recorder is a Decider that notes every offer it is asked about.
type recorder struct {
	asked  []siteagent.OfferFacts
	answer siteagent.Decision
}

func (r *recorder) Name() string { return "recorder" }
func (r *recorder) Offer(f siteagent.OfferFacts) siteagent.Decision {
	r.asked = append(r.asked, f)
	return r.answer
}

// Policy is the first thing an offer meets. Whatever decides about offers is
// asked only about work the site's policy already allows, and can only turn
// work away: it never sees, and cannot let in, a job that policy refuses.
func TestPolicyComesBeforeAnyDecider(t *testing.T) {
	r := newRig(t)
	d := &recorder{answer: siteagent.Decision{Accept: true}}
	r.agent.Decider = d
	r.pull()

	// Outside policy (two nodes; the site allows one): refused, and the
	// decider is never asked, even though it would have said yes.
	big := r.submit(jobJSON(2, 60, "hostname"))
	r.m.Step()
	r.pull()
	r.pull()
	if len(d.asked) != 0 {
		t.Fatalf("the decider was asked about a job policy refuses: %+v", d.asked)
	}
	r.m.Step() // nowhere else to offer it
	if j := r.job(big); j.State != queue.Failed || !strings.Contains(j.Note, "site policy allows 1") {
		t.Fatalf("the job policy refuses: %s %q", j.State, j.Note)
	}
	if n := r.inst.Count(); n != 0 {
		t.Fatalf("flux was given %d jobs", n)
	}

	// Inside policy: now it is asked, and told what the job is.
	ok := r.submit(jobJSON(1, 60, "hostname"))
	r.m.Step()
	r.pull()
	if len(d.asked) != 1 {
		t.Fatalf("the decider was asked %d times about one allowed job", len(d.asked))
	}
	f := d.asked[0]
	if f.Nodes != 1 || f.DurationS != 60 || f.Target != protocol.TargetShared ||
		f.Principal != identity.KeyID(r.pub) || !f.WaitKnown || f.EstWaitS != 0 {
		t.Errorf("what the decider was told: %+v", f)
	}
	native := r.inst.WaitCount(1)[0].ID
	if res := r.inst.WaitResult(native); res != "COMPLETED" {
		t.Fatalf("the job the decider accepted ended %s", res)
	}
	r.advance(7 * time.Second)
	r.pull()
	r.pull()
	r.want(ok, queue.Completed)
	// What happened to it is remembered beside what was predicted, for an
	// estimator that learns: predicted to start at once, seen 7s later.
	seen := r.agent.WaitObservations()
	if len(seen) != 1 || seen[0].Nodes != 1 || seen[0].PredictedS != 0 || seen[0].ActualS != 7 {
		t.Errorf("observed waits: %+v", seen)
	}

	// It may say "not now". The job is not run here, and says why.
	d.answer = siteagent.Decision{Detail: "busy thinking", RetryAfterS: 120}
	no := r.submit(jobJSON(1, 60, "hostname"))
	r.m.Step()
	r.pull()
	r.pull()
	// Nowhere else to offer it. "Not now" is not a refusal: the job waits
	// for the site and says which, when, and what the site said.
	r.m.Step()
	j := r.job(no)
	if j.State != queue.Submitted || !strings.Contains(j.Note, "busy thinking") || !strings.Contains(j.Note, protocol.CodeDeclined) ||
		!strings.Contains(j.Note, "hazel is asked again at") || len(j.Declined) != 0 || j.Deferrals != 1 || j.Reschedules != 0 {
		t.Fatalf("a job the site declined for now: %s %q %+v", j.State, j.Note, j)
	}
	if n := r.inst.Count(); n != 1 {
		t.Errorf("flux has %d jobs; a declined job must not be submitted", n)
	}
	// The site asked to be left for two minutes, and is.
	d.answer = siteagent.Decision{Accept: true}
	r.advance(time.Minute)
	r.pull()
	r.pull()
	if len(d.asked) != 2 {
		t.Fatalf("the site was asked again before the time it gave: asked %d times", len(d.asked))
	}
	// When the time is up it is offered the same job again, as a new attempt.
	r.advance(61 * time.Second)
	r.pull()
	r.pull()
	r.pull()
	if len(d.asked) != 3 {
		t.Fatalf("the site was asked %d times; want a third, after its two minutes", len(d.asked))
	}
	if got := r.job(no); got.RemoteHandle != no+"#2" {
		t.Errorf("the second offer is attempt 2: handle %q (%s %q)", got.RemoteHandle, got.State, got.Note)
	}
	if res := r.inst.WaitResult(r.inst.WaitCount(2)[0].ID); res != "COMPLETED" {
		t.Errorf("the job, taken the second time, ended %s", res)
	}
}

// A site can give back work it took. hazel takes a job, its queue does not
// move, and after the site's own limit the agent removes the job from the
// queue and hands it back unstarted. The job is not failed and hazel is not
// struck off: it is left alone for a while and then asked again.
func TestSiteHandsBackAJobThatDoesNotStart(t *testing.T) {
	r := newRig(t)
	r.agent.ReturnAfter = 10 * time.Minute
	r.pull()
	r.inst.Hold() // the site's queue stops moving

	id := r.submit(jobJSON(1, 60, "hostname"))
	r.m.Step()
	r.pull()
	r.pull()
	r.want(id, queue.Pending)
	native := r.inst.WaitCount(1)[0].ID

	// Inside the limit it is left where it is.
	r.advance(9 * time.Minute)
	r.pull()
	r.want(id, queue.Pending)
	if j, _ := r.inst.Job(native); j.State == "INACTIVE" {
		t.Fatalf("the job was removed before the limit: %+v", j)
	}

	// Past it, the agent takes it out of the queue: Flux itself says so.
	r.advance(2 * time.Minute)
	r.pull()
	if res := r.inst.WaitResult(native); res != "CANCELED" {
		t.Fatalf("the job handed back is %s at the site, want CANCELED", res)
	}
	r.pull() // the scheduler confirms it gone; the agent reports it returned
	r.m.Step()
	j := r.job(id)
	if j.State != queue.Submitted || len(j.Declined) != 0 || j.Deferrals != 1 || j.Reschedules != 0 ||
		!strings.Contains(j.Note, "handed the job back unstarted") || !strings.Contains(j.Note, "hazel is asked again at") {
		t.Fatalf("a job handed back: %s %q %+v", j.State, j.Note, j)
	}
	if at := j.NotBefore["hazel"]; at.Sub(r.clock()) < 9*time.Minute || at.Sub(r.clock()) > 10*time.Minute {
		t.Errorf("hazel is left alone until %s (now %s); want about its ten minutes", at, r.clock())
	}
	// Nothing was learned about the queue from a job that never started.
	if seen := r.agent.WaitObservations(); len(seen) != 0 {
		t.Errorf("a returned job was recorded as an observed wait: %+v", seen)
	}

	// The queue moves again; when hazel's time is up the job goes back
	// there and runs.
	r.inst.Release()
	r.advance(10*time.Minute + time.Second)
	r.pull()
	r.pull()
	r.pull()
	jobs := r.inst.WaitCount(2)
	var second string
	for _, fj := range jobs {
		if fj.ID != native {
			second = fj.ID
		}
	}
	if res := r.inst.WaitResult(second); res != "COMPLETED" {
		t.Fatalf("the job, offered again, ended %s", res)
	}
	r.pull()
	r.pull()
	r.want(id, queue.Completed)
}

// A site that will not take work that would sit in its queue: hazel is deep
// with other people's jobs and declines, and the job runs at birch.
func TestSiteDeclinesWorkThatWouldWaitTooLong(t *testing.T) {
	r := newRig(t)
	r.agent.Decider = siteagent.DeclineOverWait{MaxWaitS: 300}
	busy := r.inst.Flux("submit", "-N4", "-t", "10m", "sleep", "600")
	r.inst.WaitState(busy, "RUN")
	r.pull()

	// Signed for hazel alone, it has nowhere else to go. It is not failed:
	// it waits for hazel, and says why.
	id := r.submitFor(jobJSON(1, 60, "hostname"), "hazel")
	r.m.Step()
	r.pull()
	r.pull()
	r.m.Step() // nowhere else to offer it
	if j := r.job(id); j.State != queue.Submitted || !strings.Contains(j.Note, "takes no work that would wait over 300s") ||
		!strings.Contains(j.Note, "hazel is asked again at") {
		t.Fatalf("declined for now at its only site: %s %q", j.State, j.Note)
	}
	if n := r.inst.Count(); n != 1 {
		t.Fatalf("hazel's flux has %d jobs, want only the one that was there", n)
	}

	// Signed for hazel or birch, and offered to hazel first because birch has
	// not reported yet: hazel declines, and it runs at birch.
	birchFlux, birchInst := site(t, 4)
	birch := r.enroll("birch", filepath.Join(t.TempDir(), "birch"), birchFlux)
	id = r.submit(jobJSON(1, 60, "hostname"))
	r.m.Step()
	if j := r.want(id, queue.Offered); j.ClusterID != "hazel" {
		t.Fatalf("offered to %s; this test needs it offered to hazel first", j.ClusterID)
	}
	r.pull() // hazel declines
	r.step(birch)
	r.pull()
	r.m.Step()
	if j := r.want(id, queue.Offered); j.ClusterID != "birch" {
		t.Fatalf("after hazel declined it should be offered to birch, not %s (%s)", j.ClusterID, j.Note)
	}
	r.step(birch)
	if res := birchInst.WaitResult(birchInst.WaitCount(1)[0].ID); res != "COMPLETED" {
		t.Fatalf("the job at birch ended %s", res)
	}
	r.inst.Flux("cancel", "--all")
}

// A site may say what a node costs. It is the site's statement, made in its
// options, carried on its heartbeat, and shown beside its wait when the
// control plane is asked where a job could go.
func TestSiteStatesItsPrice(t *testing.T) {
	r := newRig(t)
	r.pull()
	spec := mustSpec(t, jobJSON(1, 60, "hostname"))
	if c := r.m.Satisfy(spec); len(c) != 1 || c[0].PricePerNodeHour != nil {
		t.Fatalf("a site that has said nothing about price: %+v", c)
	}
	price := 1.5
	r.agent.Price = &price
	r.advance(time.Second) // a heartbeat no newer than the last is not read
	r.pull()
	c := r.m.Satisfy(spec)
	if len(c) != 1 || c[0].PricePerNodeHour == nil || *c[0].PricePerNodeHour != 1.5 {
		t.Fatalf("after the site stated 1.5: %+v", c)
	}
	// With the cost scorer the price is what the site scores: one node for
	// a minute at 1.5 an hour, and no wait.
	r.m.Scorer = score.Cost{WaitValuePerHour: 10}
	if c := r.m.Satisfy(spec); c[0].Score != -1.5/60 {
		t.Errorf("score %v, want %v", c[0].Score, -1.5/60)
	}
	r.agent.Price = nil
	r.advance(time.Second)
	r.pull()
	if c := r.m.Satisfy(spec); c[0].PricePerNodeHour != nil {
		t.Errorf("a price the site stopped stating is still shown: %v", *c[0].PricePerNodeHour)
	}
}

// A job that started and failed: the site says what should happen next, and
// only the site can. A program that exits badly is the job's failure and the
// job is failed. A job Flux ends because of something under it is not: the
// site starts it again itself and says so, and if that fails the same way
// it advises running it somewhere else. Every step is real Flux.
func TestSiteAdvisesWhatToDoWithAFailedJob(t *testing.T) {
	r := newRig(t)
	r.pull()

	// The program itself fails.
	bad := r.submit(jobJSON(1, 60, "false"))
	r.m.Step()
	r.pull()
	native := r.inst.WaitCount(1)[0].ID
	r.inst.WaitResult(native)
	r.pull()
	r.m.Step()
	if j := r.want(bad, queue.Failed); j.Reschedules != 0 || j.Deferrals != 0 || !strings.Contains(j.Note, "exit 1") {
		t.Fatalf("a program that exits 1: %q %+v", j.Note, j)
	}

	// Flux ends a running job with an exec exception, as it does when a
	// node is lost under it.
	id := r.submit(jobJSON(1, 600, "sleep", "300"))
	r.m.Step()
	r.pull()
	first := r.inst.WaitFor("the second job", func(js []fluxtest.Job) bool { return len(js) == 2 })
	var one string
	for _, j := range first {
		if j.ID != native {
			one = j.ID
		}
	}
	r.inst.WaitState(one, "RUN")
	r.pull()
	r.m.Step()
	r.want(id, queue.Running)
	r.inst.Flux("job", "raise", "--type=exec", "--severity=0", one)
	r.inst.WaitResult(one)
	r.pull()
	r.m.Step()
	// The site starts it again itself, as a new Flux job in the same
	// attempt, and tells the control plane. Nothing is placed again.
	all := r.inst.WaitFor("the third job", func(js []fluxtest.Job) bool { return len(js) == 3 })
	var two string
	for _, x := range all {
		if x.ID != native && x.ID != one {
			two = x.ID
		}
	}
	r.m.Step()
	j := r.job(id)
	if j.State != queue.Pending || j.Deferrals != 0 || j.Reschedules != 0 || len(j.Declined) != 0 ||
		!strings.Contains(j.Note, "started again at the site") || !strings.Contains(j.Note, "start 2 of 4 here") {
		t.Fatalf("after the site lost the job once: %s %q %+v", j.State, j.Note, j)
	}
	r.inst.WaitState(two, "RUN")
	r.pull()
	r.m.Step()
	r.want(id, queue.Running)
	r.inst.Flux("job", "raise", "--type=exec", "--severity=0", two)
	r.inst.WaitResult(two)
	r.pull()
	r.m.Step()
	// Twice is enough: the site says to take it somewhere else, and is
	// struck off for this job. Here there is nowhere else, so it is over,
	// and the note says why.
	r.m.Step()
	j = r.job(id)
	if j.State != queue.Failed || !strings.Contains(j.Note, "somewhere else") || len(j.Declined) != 1 || j.Declined[0] != "hazel" {
		t.Fatalf("after the site lost the job twice: %s %q %+v", j.State, j.Note, j)
	}

	// A tool running a workflow reads all of this from the event log, and
	// has to be able to tell the two failures apart: the first is its own
	// step's and it may run the step again; the second was the sites'.
	evs, kinds := r.jobEvents(bad)
	// The control plane sees a site's states only at each pull, so a job
	// this short may never be seen pending or running.
	if !strings.HasPrefix(kinds, "submitted matched dispatching offered") || !strings.HasSuffix(kinds, " failed") {
		t.Errorf("events of the job whose program failed: %s", kinds)
	}
	if last := evs[len(evs)-1]; last.Cause != "exit" || last.Exit == nil || *last.Exit != 1 || last.Cluster != "hazel" || !last.Terminal() {
		t.Errorf("its last event must say the program exited 1 at hazel: %+v", last)
	}
	if j := r.job(bad); j.Cause != "exit" || j.Exit == nil || *j.Exit != 1 {
		t.Errorf("the job record must say so too: cause %q exit %v", j.Cause, j.Exit)
	}
	evs, kinds = r.jobEvents(id)
	if kinds != "submitted matched dispatching offered running pending running requeued failed" {
		t.Errorf("events of the job the site lost twice: %s", kinds)
	}
	for _, e := range evs {
		switch {
		case e.Kind == "job.requeued" && (e.Cluster != "hazel" || e.Attempt != 1 || e.From != "running"):
			t.Errorf("the requeue must name the attempt that ended and where: %+v", e)
		case e.Kind == "job.failed" && (e.Cause == "exit" || e.Exit != nil):
			t.Errorf("a job the sites failed must not read as its program's failure: %+v", e)
		}
	}
	// What the site itself said is in the same log, in order with it.
	code, out := r.call(r.owner, "GET", "/v1/events?kind=site.update&limit=1000&job="+id, nil)
	var page events.Page
	if code != http.StatusOK || json.Unmarshal(out, &page) != nil {
		t.Fatalf("site events: %d %s", code, out)
	}
	causes := 0
	for _, e := range page.Events {
		if e.Cause == "node" && e.Cluster == "hazel" {
			causes++
		}
	}
	if causes < 2 {
		t.Errorf("the site's two reports of a job lost under it must be in the log with their cause, got %d in %+v", causes, page.Events)
	}
}

// A reader waiting on the event log hears of a job's end as it is recorded,
// without asking again.
func TestEventLogWakesAWaitingReader(t *testing.T) {
	r := newRig(t)
	r.pull()
	_, out := r.call(r.owner, "GET", "/v1/events?after=-1", nil)
	var start events.Page
	if err := json.Unmarshal(out, &start); err != nil || start.Next == 0 {
		t.Fatalf("after=-1 must give the present cursor: %s", out)
	}
	type answer struct {
		page events.Page
		took time.Duration
	}
	heard := make(chan answer, 1)
	go func() {
		t0 := time.Now()
		req, _ := http.NewRequest("GET", fmt.Sprintf("%s/v1/events?after=%d&kind=job.completed&wait=30", r.srv.URL, start.Next), nil)
		identity.SignRequest(req, nil, identity.KeyID(r.pub), r.owner, r.clock())
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			heard <- answer{}
			return
		}
		defer resp.Body.Close()
		var p events.Page
		_ = json.NewDecoder(resp.Body).Decode(&p)
		heard <- answer{p, time.Since(t0)}
	}()
	id := r.submit(jobJSON(1, 60, "true"))
	r.m.Step()
	r.pull()
	r.inst.WaitResult(r.inst.WaitCount(1)[0].ID)
	select {
	case a := <-heard:
		t.Fatalf("the reader was answered before the job ended: %+v", a.page)
	default:
	}
	r.pull()
	r.m.Step()
	r.want(id, queue.Completed)
	select {
	case a := <-heard:
		if len(a.page.Events) != 1 || a.page.Events[0].Job != id || a.page.Events[0].Exit == nil || *a.page.Events[0].Exit != 0 {
			t.Fatalf("want the one completion, of %s, with exit 0: %+v", id, a.page)
		}
		if a.page.Next < a.page.Events[0].Seq {
			t.Errorf("the next cursor (%d) must not be behind the event given (%d)", a.page.Next, a.page.Events[0].Seq)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("a waiting reader must be answered when the event is recorded, not at its timeout")
	}
}

// fullAtFirst is a backend that has no room for the first jobs it is given
// (a provisioner whose node groups all hold a job) and can hold one at once.
type fullAtFirst struct {
	siteagent.Backend
	turnedAway, left int
}

func (f *fullAtFirst) Submit(native []byte) (string, error) {
	if f.left > 0 {
		f.left--
		f.turnedAway++
		return "", &siteagent.NoRoom{Detail: "every instance type that could run this job is in use by a job here", RetryAfterS: 60}
	}
	return f.Backend.Submit(native)
}
func (f *fullAtFirst) MostJobs() (int, bool) { return 1, true }

// A backend with no room at the moment is "not now": the job waits for the
// site and is taken when it is offered again, with the same signature, and
// being turned away has used up none of the attempts the signature allows.
// The site also tells the control plane how many jobs it can hold at once,
// where that is fewer than its policy allows.
func TestABackendWithNoRoomNowIsAskedAgain(t *testing.T) {
	r := newRig(t)
	// Turned away more times than one signature allows attempts.
	const turns = identity.DefaultMaxAttempts + 1
	be := &fullAtFirst{Backend: r.flux, left: turns}
	a, err := siteagent.Open(r.dir, be, log.New(io.Discard, "", 0))
	if err != nil {
		t.Fatal(err)
	}
	a.Now = r.clock
	r.agent = a
	r.pull()
	if most, known := r.link.Cap("hazel"); !known || most != 1 {
		t.Fatalf("the site can hold one job at once and its policy allows more: the control plane has %d (%v)", most, known)
	}

	id := r.submitFor(jobJSON(1, 60, "hostname"), "hazel")
	for turn := 1; turn <= turns; turn++ {
		// As many cycles as it takes for the offer to reach the backend
		// (after the clock moves, the site is first heard from again), and
		// two more for its answer to come back and be acted on.
		for i := 0; i < 6 && be.turnedAway < turn; i++ {
			r.pull()
		}
		r.pull()
		r.pull()
		j := r.job(id)
		if j.State != queue.Submitted || !strings.Contains(j.Note, "in use by a job here") || !strings.Contains(j.Note, "hazel is asked again at") {
			t.Fatalf("turned away %d times: want it waiting for hazel, got %s %q", turn, j.State, j.Note)
		}
		if len(j.Declined) != 0 || j.Reschedules != 0 {
			t.Fatalf("no room now is not a refusal: declined %v, reschedules %d", j.Declined, j.Reschedules)
		}
		if be.turnedAway != turn {
			t.Fatalf("the backend was asked %d times, want %d", be.turnedAway, turn)
		}
		r.advance(61 * time.Second)
	}
	for i := 0; i < 6 && r.inst.Count() == 0; i++ {
		r.pull()
	}
	if got := r.inst.WaitCount(1); r.inst.WaitResult(got[0].ID) != "COMPLETED" {
		t.Fatalf("offered again after the time the site gave, it should have run")
	}
}

// A job is not left in a queue that does not move. hazel takes a job and its
// queue stops. Past the control plane's patience the job is asked back, the
// site takes it out of its queue unstarted, and it runs at birch. hazel has
// broken no promise: it gave back what it was asked for.
func TestAJobThatDoesNotStartIsMovedToAnotherSite(t *testing.T) {
	r := newRig(t)
	r.m.SetMove(manager.MovePolicy{Patience: 5 * time.Minute})
	r.pull()
	r.inst.Hold() // hazel's queue stops moving
	// birch has joined and has not yet said what it has: nothing is sent
	// to it until it does.
	birchFlux, birchInst := site(t, 4)
	birch := r.enroll("birch", filepath.Join(t.TempDir(), "birch"), birchFlux)

	id := r.submit(jobJSON(1, 60, "hostname"))
	r.m.Step()
	r.pull()
	r.pull()
	if j := r.want(id, queue.Pending); j.ClusterID != "hazel" {
		t.Fatalf("placed at %s; this test needs it at hazel", j.ClusterID)
	}
	native := r.inst.WaitCount(1)[0].ID

	// With nowhere else to send it, it is left where it is however long it
	// waits: a place in a queue is not given up for nothing.
	r.advance(6 * time.Minute)
	r.pull()
	r.advance(time.Minute)
	r.pull()
	r.pull()
	r.want(id, queue.Pending)
	if j, _ := r.inst.Job(native); j.State == "INACTIVE" {
		t.Fatalf("the job was taken out of hazel's queue with no other site to run it: %+v", j)
	}

	// birch reports. Now there is somewhere, and hazel is asked for it back.
	r.step(birch)
	r.advance(time.Minute)
	r.step(birch)
	r.pull() // hazel reports; the control plane asks for the job back
	r.pull() // hazel hears, and takes it out of its queue
	if res := r.inst.WaitResult(native); res != "CANCELED" {
		t.Fatalf("the job asked back is %s at hazel, want CANCELED", res)
	}
	r.pull() // Flux confirms it gone; hazel reports it returned
	r.m.Step()
	j := r.job(id)
	if j.ClusterID == "hazel" || len(j.Declined) != 0 || j.Deferrals != 1 || j.Reschedules != 0 {
		t.Fatalf("a job taken back: %s at %q, %q %+v", j.State, j.ClusterID, j.Note, j)
	}
	if at := j.NotBefore["hazel"]; at.Sub(r.clock()) < 4*time.Minute || at.Sub(r.clock()) > 5*time.Minute {
		t.Errorf("hazel is left alone until %s (now %s); want about the five minutes of patience", at, r.clock())
	}
	r.m.Step()
	r.step(birch)
	r.m.Step()
	if j := r.job(id); j.ClusterID != "birch" {
		t.Fatalf("after hazel gave it back it should be at birch, not %q (%s %q)", j.ClusterID, j.State, j.Note)
	}
	if res := birchInst.WaitResult(birchInst.WaitCount(1)[0].ID); res != "COMPLETED" {
		t.Fatalf("the job at birch ended %s", res)
	}
	r.step(birch)
	r.m.Step()
	r.step(birch)
	r.m.Step()
	r.want(id, queue.Completed)

	// It is all in the log, in order, and the site was not blamed.
	_, kinds := r.jobEvents(id)
	if !strings.Contains(kinds, "pending requeued") || !strings.HasSuffix(kinds, "completed") {
		t.Errorf("the job's events: %s", kinds)
	}
	if s, ok := r.link.Standing("hazel", 1); ok && s.FailedInARow != 0 {
		t.Errorf("hazel was blamed for giving back a job it was asked for: %+v", s)
	}
	r.inst.Release()
}

// A job that no site starts goes round the fleet once, never back and forth.
// hazel and birch both take it and neither queue moves. Past the patience it
// goes from hazel to birch, and there it stays however long it waits: hazel
// has had it, and a place in birch's queue is not given up for a site that
// did not start it. How long hazel is left alone has long worn off by then;
// that it had the job has not. When cedar joins, a site that has not had the
// job, it is taken from birch and runs there. Each site was offered it once.
//
// Before this was remembered, two real sites that both stated short waits
// handed one job back and forth every fifteen minutes for an hour, and it
// never reached the clouds below them in the ranking that would have run it.
func TestAJobNoSiteStartsGoesRoundOnceNotBackAndForth(t *testing.T) {
	r := newRig(t)
	r.m.SetMove(manager.MovePolicy{Patience: 5 * time.Minute})
	r.pull()
	r.inst.Hold() // hazel's queue stops moving
	birchFlux, birchInst := site(t, 4)
	birchInst.Hold() // and so does birch's
	birch := r.enroll("birch", filepath.Join(t.TempDir(), "birch"), birchFlux)
	// cedar has joined and does not say what it has until later: nothing is
	// sent to it until it does.
	cedarFlux, cedarInst := site(t, 4)
	cedar := r.enroll("cedar", filepath.Join(t.TempDir(), "cedar"), cedarFlux)
	others := []*siteagent.Agent{birch}
	// round is half a minute at every site and the control plane.
	round := func() {
		r.advance(30 * time.Second)
		for _, a := range others {
			r.step(a)
		}
		r.pull()
	}

	id := r.submit(jobJSON(1, 60, "hostname"))
	r.m.Step()
	r.pull()
	r.pull()
	if j := r.want(id, queue.Pending); j.ClusterID != "hazel" {
		t.Fatalf("placed at %s; this test needs it at hazel", j.ClusterID)
	}

	// Past the patience it is taken from hazel and birch has it.
	for i := 0; i < 30; i++ {
		round()
		if j := r.job(id); j.ClusterID == "birch" && j.State == queue.Pending {
			break
		}
	}
	j := r.want(id, queue.Pending)
	if j.ClusterID != "birch" || len(j.TakenFrom) != 1 || j.TakenFrom[0] != "hazel" {
		t.Fatalf("after hazel's patience: at %q, taken from %v (%q)", j.ClusterID, j.TakenFrom, j.Note)
	}
	atBirch := j.RemoteHandle
	native := birchInst.WaitCount(1)[0].ID

	// Twenty minutes more: four times the patience, and four times as long
	// as hazel was to be left alone. It is still the same attempt at birch.
	for i := 0; i < 40; i++ {
		round()
		if j := r.job(id); j.ClusterID != "birch" || j.RemoteHandle != atBirch {
			t.Fatalf("round %d: the job left birch for %q (%s, attempt %s, %q): it went back to a site that had it",
				i, j.ClusterID, j.State, j.RemoteHandle, j.Note)
		}
	}
	if j, _ := birchInst.Job(native); j.State == "INACTIVE" {
		t.Fatalf("the job was taken out of birch's queue with no site left that has not had it: %+v", j)
	}

	// cedar reports: somewhere that has not had it. birch is asked for it
	// back and it runs at cedar.
	others = append(others, cedar)
	for i := 0; i < 30 && r.job(id).State != queue.Completed; i++ {
		round()
	}
	j = r.want(id, queue.Completed)
	if j.ClusterID != "cedar" {
		t.Fatalf("it should have run at cedar, not %q (%q)", j.ClusterID, j.Note)
	}
	if got := strings.Join(j.TakenFrom, " "); got != "hazel birch" {
		t.Errorf("taken from %q, want hazel then birch", got)
	}
	if res := cedarInst.WaitResult(cedarInst.WaitCount(1)[0].ID); res != "COMPLETED" {
		t.Errorf("the job at cedar ended %s", res)
	}
	evs, _ := r.jobEvents(id)
	offers := map[string]int{}
	for _, e := range evs {
		if e.Kind == "job.offered" {
			offers[e.Cluster]++
		}
	}
	if offers["hazel"] != 1 || offers["birch"] != 1 || offers["cedar"] != 1 {
		t.Errorf("each site should have been offered the job once: %v", offers)
	}
	r.inst.Release()
	birchInst.Release()
}

// Asking for a job back never stops a job that is running. A job that has
// started is not asked for; and one that starts between the asking and the
// site's hearing of it is left to run.
func TestAskingForAJobBackNeverStopsOneThatIsRunning(t *testing.T) {
	r := newRig(t)
	r.pull()
	cmd, open := gated(t)
	id := r.submit(jobJSON(1, 600, cmd...))
	r.m.Step()
	r.pull()
	native := r.inst.WaitCount(1)[0].ID
	r.inst.WaitState(native, "RUN")
	r.pull()
	j := r.want(id, queue.Running)
	work, attempt := id, j.Reschedules+j.Deferrals+1
	if asked, err := r.link.Withdraw(work, attempt, "test", time.Minute); err != nil || asked {
		t.Fatalf("a running job was asked back: %v %v", asked, err)
	}
	open()
	if res := r.inst.WaitResult(native); res != "COMPLETED" {
		t.Fatalf("the running job ended %s", res)
	}
	r.pull()
	r.pull()
	r.want(id, queue.Completed)

	// The race: asked for while it waits, started before the site hears.
	r.inst.Hold()
	cmd, open = gated(t)
	id = r.submit(jobJSON(1, 600, cmd...))
	r.m.Step()
	r.pull()
	r.pull()
	j = r.want(id, queue.Pending)
	second := ""
	for _, fj := range r.inst.WaitCount(2) {
		if fj.ID != native {
			second = fj.ID
		}
	}
	if asked, err := r.link.Withdraw(id, j.Reschedules+j.Deferrals+1, "test", time.Minute); err != nil || !asked {
		t.Fatalf("a waiting job could not be asked back: %v %v", asked, err)
	}
	r.inst.Release() // the queue moves before the agent pulls
	r.inst.WaitState(second, "RUN")
	r.pull() // the agent hears the withdraw, asks Flux, and leaves the job
	r.pull()
	r.want(id, queue.Running)
	if fj, _ := r.inst.Job(second); fj.State != "RUN" {
		t.Fatalf("the job that had started was touched: %+v", fj)
	}
	open()
	if res := r.inst.WaitResult(second); res != "COMPLETED" {
		t.Fatalf("the job asked back too late ended %s", res)
	}
	r.pull()
	r.pull()
	r.want(id, queue.Completed)
}

// Where a job is placed is decided again while it has not started. The rule
// ranks sites on the control plane's own estimate of their waits, which is
// learned from the event log. hazel takes a job and its queue stops; minutes
// of waiting with nothing started are evidence, the estimate of hazel grows,
// and when the rule would now send the job to birch and expects it to start
// there in under half the time, it is moved. No limit on patience is needed.
func TestTheRuleMovesAJobWhenAnotherSiteIsExpectedToStartItSooner(t *testing.T) {
	r := newRig(t)
	est, err := estimate.Named(estimate.NameMixed)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.events.Feed(est); err != nil {
		t.Fatal(err)
	}
	r.m.Estimator = est
	waits, err := manager.ParseWaits(estimate.NameMixed, "", 0)
	if err != nil {
		t.Fatal(err)
	}
	wait, err := score.Named("wait", 0)
	if err != nil {
		t.Fatal(err)
	}
	r.m.SetRule(wait, waits)
	r.m.SetMove(manager.MovePolicy{After: 2 * time.Minute})
	r.pull()
	r.inst.Hold()
	birchFlux, birchInst := site(t, 4)
	birch := r.enroll("birch", filepath.Join(t.TempDir(), "birch"), birchFlux)

	id := r.submit(jobJSON(1, 60, "hostname"))
	r.m.Step()
	r.pull()
	r.pull()
	if j := r.want(id, queue.Pending); j.ClusterID != "hazel" {
		t.Fatalf("placed at %s; this test needs it at hazel", j.ClusterID)
	}
	native := r.inst.WaitCount(1)[0].ID
	r.step(birch)

	// A minute in, the rule is not asked yet.
	r.advance(time.Minute)
	r.step(birch)
	r.pull()
	r.pull()
	r.want(id, queue.Pending)
	if j, _ := r.inst.Job(native); j.State == "INACTIVE" {
		t.Fatalf("the job was moved before the rule was to be asked: %+v", j)
	}
	spec := mustSpec(t, jobJSON(1, 60, "hostname"))
	early := map[string]int{}
	for _, c := range r.m.Satisfy(spec) {
		if c.ExpectedWaitS != nil {
			early[c.Cluster] = *c.ExpectedWaitS
		}
	}

	// Six minutes in, hazel has started nothing and that has been learned.
	r.advance(5 * time.Minute)
	r.step(birch)
	r.step(r.agent)
	late := map[string]int{}
	from := map[string]string{}
	for _, c := range r.m.Satisfy(spec) {
		if c.ExpectedWaitS != nil {
			late[c.Cluster], from[c.Cluster] = *c.ExpectedWaitS, c.WaitFrom
		}
	}
	if late["hazel"] <= early["hazel"] || late["hazel"] < 2*late["birch"] || !strings.Contains(from["hazel"], "the control plane's estimate") {
		t.Fatalf("hazel's expected wait did not grow as its job waited: %v then %v (%s)", early, late, from["hazel"])
	}
	r.pull() // the control plane asks hazel for the job back
	r.pull() // hazel takes it out of its queue
	if res := r.inst.WaitResult(native); res != "CANCELED" {
		t.Fatalf("the job asked back is %s at hazel, want CANCELED", res)
	}
	r.pull()
	r.m.Step()
	if j := r.job(id); !strings.Contains(j.Note, "the rule would now send it to birch") && j.ClusterID != "birch" {
		t.Fatalf("a job the rule moved: %s at %q %q", j.State, j.ClusterID, j.Note)
	}
	r.m.Step()
	r.step(birch)
	r.m.Step()
	if j := r.job(id); j.ClusterID != "birch" {
		t.Fatalf("it should be at birch, not %q (%s %q)", j.ClusterID, j.State, j.Note)
	}
	if res := birchInst.WaitResult(birchInst.WaitCount(1)[0].ID); res != "COMPLETED" {
		t.Fatalf("the job at birch ended %s", res)
	}
	r.step(birch)
	r.m.Step()
	r.step(birch)
	r.m.Step()
	r.want(id, queue.Completed)
	// What hazel did is remembered after the job has gone from it: the
	// next job is not sent there on the strength of an empty queue.
	for _, c := range r.m.Satisfy(spec) {
		if c.Cluster == "hazel" && (c.ExpectedWaitS == nil || *c.ExpectedWaitS < 120) {
			got := -1
			if c.ExpectedWaitS != nil {
				got = *c.ExpectedWaitS
			}
			t.Errorf("with the job gone hazel is taken to be quick again: %d s (%s; offline %q)", got, c.WaitFrom, c.Offline)
		}
	}
	r.inst.Release()
}

// prologSite is a real Flux instance with a prolog: before each job's
// program it waits for the test to open the gate, and then fails if the
// test said it should.
func prologSite(t *testing.T) (flux siteagent.Flux, inst *fluxtest.Instance, open func(fail bool)) {
	t.Helper()
	gate := filepath.Join(t.TempDir(), "gate")
	inst = fluxtest.StartProlog(t, 4, "sh", "-c", `until [ -e "$0" ]; do sleep 0.1; done; [ ! -e "$0.fail" ]`, gate)
	return siteagent.Flux{URI: inst.URI, Timeout: 30 * time.Second}, inst, func(fail bool) {
		if fail {
			if err := os.WriteFile(gate+".fail", nil, 0o644); err != nil {
				t.Fatal(err)
			}
		}
		if err := os.WriteFile(gate, nil, 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

// A job a site has given nodes to has not started until its program has.
// Flux calls it running while the site's prolog makes the nodes ready, and
// a prolog can hang for half an hour. The control plane is told the truth:
// the job is still waiting, nothing is learned of a start, and when it has
// waited too long it is taken back and runs somewhere else. Every step is
// real Flux, with a real prolog that does not end.
func TestAJobStuckInASitesPrologHasNotStartedAndIsMoved(t *testing.T) {
	flux, inst, _ := prologSite(t)
	r := newRigAt(t, matcher.NewSim(nil), flux, inst)
	r.m.SetMove(manager.MovePolicy{Patience: 5 * time.Minute})
	r.pull()
	birchFlux, birchInst := site(t, 4)
	birch := r.enroll("birch", filepath.Join(t.TempDir(), "birch"), birchFlux)

	id := r.submit(jobJSON(1, 60, "hostname"))
	r.m.Step()
	r.pull()
	r.pull()
	if j := r.want(id, queue.Pending); j.ClusterID != "hazel" {
		t.Fatalf("placed at %s; this test needs it at hazel", j.ClusterID)
	}
	native := r.inst.WaitCount(1)[0].ID
	r.inst.InProlog(native) // Flux: RUN. Its program: not started.
	r.pull()
	r.pull()
	r.m.Step()
	r.want(id, queue.Pending)
	if _, kinds := r.jobEvents(id); strings.Contains(kinds, "running") {
		t.Fatalf("a job in its prolog was called running: %s", kinds)
	}

	// birch reports, the job's patience runs out, and hazel is asked for it.
	r.step(birch)
	r.advance(6 * time.Minute)
	r.step(birch)
	r.pull()
	r.advance(time.Minute)
	r.step(birch)
	r.pull() // hazel reports; the control plane asks for the job back
	r.pull() // hazel hears, and takes it out of its queue, prolog and all
	if res := r.inst.WaitResult(native); res != "CANCELED" {
		t.Fatalf("the job asked back is %s at hazel, want CANCELED", res)
	}
	r.pull()
	r.m.Step()
	r.m.Step()
	r.step(birch)
	r.m.Step()
	if j := r.job(id); j.ClusterID != "birch" {
		t.Fatalf("after hazel gave it back it should be at birch, not %q (%s %q)", j.ClusterID, j.State, j.Note)
	}
	if res := birchInst.WaitResult(birchInst.WaitCount(1)[0].ID); res != "COMPLETED" {
		t.Fatalf("the job at birch ended %s", res)
	}
	r.step(birch)
	r.m.Step()
	r.step(birch)
	r.m.Step()
	r.want(id, queue.Completed)
	// What was learned: one start, at birch. hazel started nothing.
	evs, _ := r.jobEvents(id)
	for _, e := range evs {
		if e.Kind == "site.started" && e.Cluster != "birch" {
			t.Errorf("a start was recorded at %s, where the job's program never ran: %+v", e.Cluster, e)
		}
	}
}

// A job that reaches its time limit is over, unless the site says otherwise.
// A job can hang at a site, in its launch or on a bad node, and be ended by
// its limit having done nothing; to Flux that is a timeout like any other.
// A site whose operator sets `on_timeout: elsewhere` has such a job run at
// another site and not sent back; a site that says nothing leaves it failed,
// as before. The hang and the limit are real Flux.
func TestAJobThatReachesItsTimeLimitRunsElsewhereOnlyWhereTheSiteSaysSo(t *testing.T) {
	for _, elsewhere := range []bool{true, false} {
		name := map[bool]string{true: "on_timeout elsewhere", false: "on_timeout stop, the default"}[elsewhere]
		t.Run(name, func(t *testing.T) {
			r := newRig(t)
			opt := siteagent.Options{}
			if elsewhere {
				text := "elsewhere"
				opt.OnTimeout = &text
			}
			resolved, err := opt.Resolve()
			if err != nil {
				t.Fatal(err)
			}
			r.agent.OnFailure = nil
			if resolved.TimeoutElsewhere {
				r.agent.OnFailure = siteagent.TimeoutElsewhere
			}
			r.pull()
			birchFlux, birchInst := site(t, 4)
			birch := r.enroll("birch", filepath.Join(t.TempDir(), "birch"), birchFlux)

			cmd, open := gated(t) // hangs until opened
			id := r.submit(jobJSON(1, 3, cmd...))
			r.m.Step()
			r.pull()
			r.pull()
			if j := r.job(id); j.ClusterID != "hazel" {
				t.Fatalf("placed at %s; this test needs it at hazel", j.ClusterID)
			}
			native := r.inst.WaitCount(1)[0].ID
			r.step(birch)
			if res := r.inst.WaitResult(native); res != "TIMEOUT" {
				t.Fatalf("a job that hung past its limit is %s in Flux, want TIMEOUT", res)
			}
			open() // wherever it runs next, it does not hang
			for i := 0; i < 12; i++ {
				r.pull()
				r.step(birch)
				r.m.Step()
				if st := r.job(id).State; st == queue.Completed || st == queue.Failed {
					break
				}
			}
			j := r.job(id)
			if !elsewhere {
				if j.State != queue.Failed || j.ClusterID != "hazel" || birchInst.Count() != 0 {
					t.Fatalf("with nothing said the job is over where it timed out: %s at %q, %d jobs at birch (%q)",
						j.State, j.ClusterID, birchInst.Count(), j.Note)
				}
				return
			}
			if j.State != queue.Completed || j.ClusterID != "birch" {
				t.Fatalf("it should have run at birch: %s at %q, declined %v (%q)", j.State, j.ClusterID, j.Declined, j.Note)
			}
			if len(j.Declined) != 1 || j.Declined[0] != "hazel" {
				t.Errorf("hazel is not to be sent it again: declined %v", j.Declined)
			}
			evs, _ := r.jobEvents(id)
			said := false
			for _, e := range evs {
				if e.Cluster == "hazel" && strings.Contains(e.Detail, "time limit") {
					said = true
				}
			}
			if !said {
				t.Errorf("nothing in the job's events says it reached its time limit at hazel: %+v", evs)
			}
		})
	}
}

// A prolog that fails: Flux ends the job with a prolog exception and its
// program never ran. That is the site's failing, not the job's. The site
// says to run it somewhere else, and it is: nobody resubmits it.
func TestAJobWhosePrologFailsRunsSomewhereElse(t *testing.T) {
	flux, inst, open := prologSite(t)
	r := newRigAt(t, matcher.NewSim(nil), flux, inst)
	r.pull()
	birchFlux, birchInst := site(t, 4)
	birch := r.enroll("birch", filepath.Join(t.TempDir(), "birch"), birchFlux)

	id := r.submit(jobJSON(1, 60, "hostname"))
	r.m.Step()
	r.pull()
	r.pull()
	if j := r.want(id, queue.Pending); j.ClusterID != "hazel" {
		t.Fatalf("placed at %s; this test needs it at hazel", j.ClusterID)
	}
	native := r.inst.WaitCount(1)[0].ID
	r.inst.InProlog(native)
	r.step(birch)
	r.advance(time.Minute)
	r.step(birch)
	open(true) // the prolog ends, badly
	if res := r.inst.WaitResult(native); res != "FAILED" {
		t.Fatalf("a job whose prolog failed is %s in Flux, want FAILED", res)
	}
	r.pull()
	r.m.Step()
	r.m.Step()
	j := r.job(id)
	if j.State == queue.Failed || len(j.Declined) != 1 || j.Declined[0] != "hazel" {
		t.Fatalf("after the prolog failed: %s at %q, declined %v, %q", j.State, j.ClusterID, j.Declined, j.Note)
	}
	r.step(birch)
	r.m.Step()
	if j := r.job(id); j.ClusterID != "birch" {
		t.Fatalf("it should be at birch, not %q (%s %q)", j.ClusterID, j.State, j.Note)
	}
	if res := birchInst.WaitResult(birchInst.WaitCount(1)[0].ID); res != "COMPLETED" {
		t.Fatalf("the job at birch ended %s", res)
	}
	r.step(birch)
	r.m.Step()
	r.step(birch)
	r.m.Step()
	r.want(id, queue.Completed)
	// The log says what happened at hazel, and no start was learned there.
	evs, _ := r.jobEvents(id)
	said := false
	for _, e := range evs {
		if e.Kind == "site.started" && e.Cluster != "birch" {
			t.Errorf("a start was recorded at %s, where the job's program never ran: %+v", e.Cluster, e)
		}
		if e.Cluster == "hazel" && strings.Contains(e.Detail, "prolog exception") {
			said = true
		}
	}
	if !said {
		t.Errorf("nothing in the job's events says its prolog failed at hazel: %+v", evs)
	}
}
