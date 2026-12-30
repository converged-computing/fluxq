package provisioner_test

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

	"github.com/converged-computing/fluxq/pkg/agentlink"
	"github.com/converged-computing/fluxq/pkg/api"
	"github.com/converged-computing/fluxq/pkg/cluster"
	"github.com/converged-computing/fluxq/pkg/events"
	"github.com/converged-computing/fluxq/pkg/graph"
	"github.com/converged-computing/fluxq/pkg/identity"
	"github.com/converged-computing/fluxq/pkg/manager"
	"github.com/converged-computing/fluxq/pkg/matcher"
	"github.com/converged-computing/fluxq/pkg/policy"
	"github.com/converged-computing/fluxq/pkg/protocol"
	"github.com/converged-computing/fluxq/pkg/provisioner"
	"github.com/converged-computing/fluxq/pkg/queue"
	"github.com/converged-computing/fluxq/pkg/siteagent"
	"github.com/converged-computing/fluxq/pkg/transform"
)

// plane is a real control plane (manager, agent link, API, event log) with a
// clock the test moves. Only the cloud behind the provisioner is a stand-in,
// and its answers are a real cloud's (testdata/aws-hpc7a-attempts.csv).
type plane struct {
	t      *testing.T
	mu     sync.Mutex
	now    time.Time
	m      *manager.Manager
	link   *agentlink.Link
	events *events.Log
	srv    *httptest.Server
	owner  ed25519.PrivateKey
	pub    ed25519.PublicKey
}

func (p *plane) clock() time.Time {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.now
}

func (p *plane) advance(d time.Duration) {
	p.mu.Lock()
	p.now = p.now.Add(d)
	p.mu.Unlock()
}

func newPlane(t *testing.T) *plane {
	t.Helper()
	p := &plane{t: t, now: time.Now()}
	p.pub, p.owner, _ = identity.GenerateKey()
	p.events = events.New(events.NewMemory(0))
	p.m = &manager.Manager{Fleet: graph.NewFleet(), Queue: events.Recording(queue.NewMemory(), p.events),
		Matcher: matcher.NewSim(nil), Policy: policy.FCFS{}, Trans: transform.Stub{},
		Drivers: cluster.NewEmulatedRegistry(cluster.EmulatorConfig{}), Logger: log.New(io.Discard, "", 0)}
	p.link = agentlink.New(agentlink.NewMemory(), agentlink.Config{HeartbeatInterval: 10 * time.Second})
	p.link.Now, p.m.Now = p.clock, p.clock
	p.link.OnRecord = events.FromLink(p.events, p.m.Queue)
	agentlink.Wire(p.link, p.m)
	server := api.NewServer(p.m)
	server.Auth = api.NewAuth(p.pub)
	server.Auth.Verifier.Now = p.clock
	server.Link, server.Events = p.link, p.events
	p.srv = httptest.NewServer(server.Routes())
	t.Cleanup(p.srv.Close)
	return p
}

// enroll enrolls an agent directory with the scopes given and writes the
// site's policy: generous for jobs, and with or without a provision section.
func (p *plane) enroll(name string, provision *siteagent.ProvisionPolicy, scopes ...string) string {
	p.t.Helper()
	dir := filepath.Join(p.t.TempDir(), name)
	secret, _, err := p.link.Enroll(agentlink.EnrollRequest{Cluster: name, Manager: "provisioner", Scopes: scopes}, identity.KeyID(p.pub))
	if err != nil {
		p.t.Fatal(err)
	}
	token := protocol.Bootstrap{URL: p.srv.URL, Secret: secret}.Encode()
	if _, err := siteagent.Init(siteagent.InitOptions{Dir: dir, Token: token,
		Principal: identity.EncodePublic(p.pub), AllowPlainHTTP: true}); err != nil {
		p.t.Fatalf("agent init: %v", err)
	}
	pol := siteagent.DefaultPolicy(identity.EncodePublic(p.pub))
	pol.MaxNodes, pol.MaxWalltimeS, pol.MaxCoresPerNode, pol.Provision = 8, 7200, 192, provision
	blob, _ := json.Marshal(pol)
	if err := os.WriteFile(siteagent.PolicyPath(dir), blob, 0o600); err != nil {
		p.t.Fatal(err)
	}
	return dir
}

func (p *plane) call(method, path string, body any) (int, []byte) {
	p.t.Helper()
	var raw []byte
	if body != nil {
		raw, _ = json.Marshal(body)
	}
	req, _ := http.NewRequest(method, p.srv.URL+path, bytes.NewReader(raw))
	identity.SignRequest(req, raw, identity.KeyID(p.pub), p.owner, p.clock())
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		p.t.Fatal(err)
	}
	defer resp.Body.Close()
	out, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, out
}

func (p *plane) submit(js []byte) string {
	p.t.Helper()
	signed, err := identity.SignJobspec(p.owner, js, identity.SignOptions{Now: p.clock()})
	if err != nil {
		p.t.Fatal(err)
	}
	code, out := p.call("POST", "/v1/jobs/submit", signed)
	if code != http.StatusOK {
		p.t.Fatalf("submit: %d %s", code, out)
	}
	var resp struct{ ID string }
	_ = json.Unmarshal(out, &resp)
	return resp.ID
}

func (p *plane) eventsOf(id string) ([]events.Event, string) {
	p.t.Helper()
	code, out := p.call("GET", "/v1/events?limit=1000&job="+id, nil)
	if code != http.StatusOK {
		p.t.Fatalf("events: %d %s", code, out)
	}
	var page events.Page
	_ = json.Unmarshal(out, &page)
	var kinds []string
	for _, e := range page.Events {
		if strings.HasPrefix(e.Kind, "job.") {
			kinds = append(kinds, strings.TrimPrefix(e.Kind, "job."))
		}
	}
	return page.Events, strings.Join(kinds, " ")
}

func jobJSON(nodes, cores int, repack bool) []byte {
	return []byte(fmt.Sprintf(`{"version":1,
	 "resources":[{"type":"node","count":%d,"with":[{"type":"slot","count":1,"label":"default","with":[{"type":"core","count":%d}]}]}],
	 "tasks":[{"command":["lmp"],"slot":"default","count":{"per_slot":1}}],
	 "attributes":{"system":{"duration":600,"job":{"name":"t"}},"user":{"repack":%v,"workflow":"run-1"}},
	 "requires":{}}`, nodes, cores, repack))
}

func hpc7a() *siteagent.ProvisionPolicy {
	return &siteagent.ProvisionPolicy{Types: []string{"hpc7a.96xlarge", "hpc7a.48xlarge", "hpc7a.24xlarge", "hpc7a.12xlarge"},
		MaxInstances: 8, MaxPricePerHour: 60, MaxSpendPerJob: 100}
}

func (p *plane) backend(dir string, pol *siteagent.ProvisionPolicy, s provisioner.Strategy) *provisioner.Backend {
	p.t.Helper()
	attempts, err := provisioner.ReadAttempts("testdata/aws-hpc7a-attempts.csv", true)
	if err != nil {
		p.t.Fatal(err)
	}
	cloud := provisioner.NewReplayCloud(provisioner.HPC7a(), attempts)
	cloud.Now = p.clock
	return &provisioner.Backend{Cloud: cloud, Dir: dir, Policy: pol, Strategy: s, Now: p.clock}
}

var provisionerScopes = []string{protocol.ScopeReport, protocol.ScopeAcceptWork, protocol.ScopeProvision}

// A site agent is not a provisioner: it takes both the owner's word at
// enrollment and the site's own policy for an agent to create anything.
func TestOnlyAProvisionerMayProvision(t *testing.T) {
	p := newPlane(t)
	quiet := log.New(io.Discard, "", 0)

	plain := p.enroll("plain", hpc7a()) // an ordinary site agent, whatever its policy file says
	if _, err := siteagent.Open(plain, p.backend(plain, hpc7a(), nil), quiet); err == nil || !strings.Contains(err.Error(), "not enrolled as a provisioner") {
		t.Errorf("an agent enrolled as a site agent must not be given a provisioning backend: %v", err)
	}
	bare := p.enroll("bare", nil, provisionerScopes...) // enrolled as one, but the site has allowed nothing
	if _, err := siteagent.Open(bare, p.backend(bare, nil, nil), quiet); err == nil || !strings.Contains(err.Error(), "no provision section") {
		t.Errorf("a provisioner whose site policy allows nothing must not start: %v", err)
	}
	both := p.enroll("both", hpc7a(), provisionerScopes...)
	if _, err := siteagent.Open(both, p.backend(both, hpc7a(), nil), quiet); err != nil {
		t.Errorf("enrolled as a provisioner, with a policy: %v", err)
	}
	// A policy that leaves a limit out denies everything, as every limit does.
	half := p.enroll("half", &siteagent.ProvisionPolicy{Types: []string{"hpc7a.96xlarge"}, MaxInstances: 1}, provisionerScopes...)
	if _, err := siteagent.Open(half, p.backend(half, hpc7a(), nil), quiet); err == nil {
		t.Error("a provision policy with no price or spend limit must be refused")
	}
}

// A signed job goes from the control plane to a provisioner as to any site.
// The provisioner asks for fleets until one comes, and the job's events say
// where it ran; the provisioner's own record says what that took.
func TestAJobRunsThroughAProvisioner(t *testing.T) {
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
	id := p.submit(jobJSON(4, 48, true))
	var j queue.Job
	for i := 0; i < 240 && !j.State.Terminal(); i++ {
		step()
		p.advance(30 * time.Second)
		j, _ = p.m.Queue.Get(id)
	}
	if j.State != queue.Completed || j.ClusterID != "cloud" || j.Exit == nil || *j.Exit != 0 {
		t.Fatalf("want the job completed at cloud with exit 0: %s at %q (%s)", j.State, j.ClusterID, j.Note)
	}
	// Two fleets did not come before one did, and the control plane was not
	// asked about either: trying another fleet is the provisioner's own.
	tries := be.Tries()
	if len(tries) != 3 || tries[0].Outcome != "gave_up" || tries[1].Outcome != "gave_up" || tries[2].Outcome != "delivered" ||
		tries[2].Fleet.String() != "2 x hpc7a.48xlarge" {
		t.Fatalf("the provisioner's record: %+v", tries)
	}
	_, kinds := p.eventsOf(id)
	if strings.Contains(kinds, "requeued") || !strings.HasSuffix(kinds, "running completed") {
		t.Errorf("one attempt at one site, as the control plane saw it: %s", kinds)
	}
}

// When no fleet comes the job is handed back, and the event says what the
// provisioner asked for, what came, and what it cost.
func TestAProvisionerHandsBackWhatItCouldNotGet(t *testing.T) {
	p := newPlane(t)
	dir := p.enroll("cloud", hpc7a(), provisionerScopes...)
	be := p.backend(dir, hpc7a(), nil)
	agent, err := siteagent.Open(dir, be, log.New(io.Discard, "", 0))
	if err != nil {
		t.Fatal(err)
	}
	agent.Now = p.clock
	if _, err := agent.Step(0); err != nil {
		t.Fatal(err)
	}
	p.m.Step()
	// Eight nodes of 24 cores, as signed: the fleet that never came.
	id := p.submit(jobJSON(8, 24, false))
	back := false
	for i := 0; i < 80 && !back; i++ {
		if _, err := agent.Step(0); err != nil {
			t.Fatal(err)
		}
		p.m.Step()
		p.advance(30 * time.Second)
		_, kinds := p.eventsOf(id)
		back = strings.Contains(kinds, "requeued")
	}
	if !back {
		_, kinds := p.eventsOf(id)
		t.Fatalf("the job must come back to be placed again: %s", kinds)
	}
	evs, _ := p.eventsOf(id)
	said := false
	for _, e := range evs {
		if e.Kind == "job.requeued" {
			if e.Cluster != "cloud" || !strings.Contains(e.Detail, "of 8 came") || !strings.Contains(e.Detail, "$") {
				t.Errorf("the requeue must carry the provisioner's account: %+v", e)
			}
			said = true
		}
	}
	if j, _ := p.m.Queue.Get(id); !said || j.State.Terminal() || j.Deferrals != 1 {
		t.Errorf("handed back is not failed: the job waits to be placed again: %s deferrals=%d", j.State, j.Deferrals)
	}
	if tries := be.Tries(); len(tries) != 1 || tries[0].Supplied != 1 || tries[0].Dollars <= 0 {
		t.Errorf("one request, one instance of eight, paid for: %+v", tries)
	}
}
