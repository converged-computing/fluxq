package api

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
	"testing"
	"time"

	"github.com/converged-computing/fluxq/pkg/agentlink"
	"github.com/converged-computing/fluxq/pkg/cluster"
	"github.com/converged-computing/fluxq/pkg/graph"
	"github.com/converged-computing/fluxq/pkg/identity"
	"github.com/converged-computing/fluxq/pkg/manager"
	"github.com/converged-computing/fluxq/pkg/matcher"
	"github.com/converged-computing/fluxq/pkg/policy"
	"github.com/converged-computing/fluxq/pkg/protocol"
	"github.com/converged-computing/fluxq/pkg/queue"
	"github.com/converged-computing/fluxq/pkg/transform"
)

const jobHostname = `{"version":1,
 "resources":[{"type":"node","count":1,"with":[{"type":"slot","count":1,"label":"default","with":[{"type":"core","count":1}]}]}],
 "tasks":[{"command":["hostname"],"slot":"default","count":{"per_slot":1}}],
 "attributes":{"system":{"duration":60,"job":{"name":"hostname"}}}}`

// harness is a manager behind the API, served over HTTP.
type harness struct {
	t      *testing.T
	m      *manager.Manager
	link   *agentlink.Link
	server *Server
	srv    *httptest.Server
	owner  ed25519.PrivateKey
	pub    ed25519.PublicKey
}

func newManager() *manager.Manager {
	return &manager.Manager{Fleet: graph.NewFleet(), Queue: queue.NewMemory(), Matcher: matcher.NewSim(nil),
		Policy: policy.FCFS{}, Trans: transform.Stub{},
		Drivers: cluster.NewEmulatedRegistry(cluster.EmulatorConfig{}), Logger: log.New(io.Discard, "", 0)}
}

// open is the prototype server: no owner key.
func open(t *testing.T) *harness {
	t.Helper()
	h := &harness{t: t, m: newManager()}
	h.server = NewServer(h.m)
	h.srv = httptest.NewServer(h.server.Routes())
	t.Cleanup(h.srv.Close)
	return h
}

// hardened is the server as `serve --owner-key` builds it.
func hardened(t *testing.T) *harness {
	t.Helper()
	h := &harness{t: t, m: newManager()}
	h.pub, h.owner, _ = identity.GenerateKey()
	h.link = agentlink.New(agentlink.NewMemory(), agentlink.Config{HeartbeatInterval: 10 * time.Second})
	agentlink.Wire(h.link, h.m)
	h.server = NewServer(h.m)
	h.server.Auth = NewAuth(h.pub)
	h.server.Link = h.link
	h.server.TLSPin = "sha256:test-pin"
	h.srv = httptest.NewServer(h.server.Routes())
	t.Cleanup(h.srv.Close)
	return h
}

// request builds a request with a JSON body (nil: none).
func (h *harness) request(method, path string, body any) (*http.Request, []byte) {
	h.t.Helper()
	var raw []byte
	switch b := body.(type) {
	case nil:
	case []byte:
		raw = b
	case string:
		raw = []byte(b)
	default:
		raw, _ = json.Marshal(b)
	}
	req, err := http.NewRequest(method, h.srv.URL+path, bytes.NewReader(raw))
	if err != nil {
		h.t.Fatal(err)
	}
	return req, raw
}

func (h *harness) send(req *http.Request) (int, []byte) {
	h.t.Helper()
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		h.t.Fatal(err)
	}
	defer resp.Body.Close()
	out, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, out
}

// call sends a request signed by key (nil: unsigned).
func (h *harness) call(key ed25519.PrivateKey, method, path string, body any) (int, []byte) {
	h.t.Helper()
	req, raw := h.request(method, path, body)
	if key != nil {
		identity.SignRequest(req, raw, identity.KeyID(key.Public().(ed25519.PublicKey)), key, time.Now())
	}
	return h.send(req)
}

// callAs signs as an explicit key id (an agent signs as its agent id).
func (h *harness) callAs(key ed25519.PrivateKey, keyID, method, path string, body any) (int, []byte) {
	h.t.Helper()
	req, raw := h.request(method, path, body)
	identity.SignRequest(req, raw, keyID, key, time.Now())
	return h.send(req)
}

// enroll asks for a token over the API and returns the decoded bootstrap.
func (h *harness) enroll(cluster string) protocol.Bootstrap {
	h.t.Helper()
	code, out := h.call(h.owner, "POST", "/v1/agents/enroll", map[string]any{"cluster": cluster, "manager": "flux", "ttl_s": 600})
	if code != http.StatusCreated {
		h.t.Fatalf("enroll %s: %d %s", cluster, code, out)
	}
	var resp EnrollResponse
	if err := json.Unmarshal(out, &resp); err != nil {
		h.t.Fatal(err)
	}
	boot, err := protocol.DecodeBootstrap(resp.Token)
	if err != nil {
		h.t.Fatalf("enroll returned a token that does not decode: %v", err)
	}
	return boot
}

// register spends a token for a new agent key.
func (h *harness) register(secret string) (protocol.RegisterResponse, ed25519.PrivateKey) {
	h.t.Helper()
	pub, priv, _ := identity.GenerateKey()
	code, out := h.call(priv, "POST", "/v1/agents/register",
		protocol.RegisterRequest{Token: secret, AgentVersion: "test", PublicKey: identity.EncodePublic(pub)})
	if code != http.StatusCreated {
		h.t.Fatalf("register: %d %s", code, out)
	}
	var reg protocol.RegisterResponse
	if err := json.Unmarshal(out, &reg); err != nil {
		h.t.Fatal(err)
	}
	return reg, priv
}

func heartbeat(t *testing.T, agent string) protocol.Batch {
	t.Helper()
	g := graph.BuildContainment("hazel", "flux", "agent://hazel", []graph.NodeSpec{{Count: 2, Cores: 4}}, nil)
	raw, _ := json.Marshal(g)
	sum := identityHash(raw)
	env, err := protocol.Pack(protocol.TypeHeartbeat, agent, 0, time.Now(),
		protocol.Heartbeat{AsOf: time.Now(), Slice: protocol.Slice{Format: "jgf", Hash: sum, Graph: raw}})
	if err != nil {
		t.Fatal(err)
	}
	return protocol.Batch{V: protocol.Version, Agent: agent, Messages: []protocol.Envelope{env}}
}

// ---- hardened mode: who gets in ----

func TestEnrollRegisterSyncRevokeOverHTTP(t *testing.T) {
	h := hardened(t)
	h.server.PublicURL = "https://control.example.org:8443"

	boot := h.enroll("hazel")
	if boot.URL != "https://control.example.org:8443" || boot.Pin != "sha256:test-pin" || boot.Secret == "" {
		t.Fatalf("the token must carry the public URL, the TLS pin and a secret: %+v", boot)
	}
	reg, agentKey := h.register(boot.Secret)
	if reg.Cluster != "hazel" || reg.Manager != "flux" || !strings.HasPrefix(reg.Agent, "agt_") || reg.HeartbeatIntervalS != 10 {
		t.Fatalf("register response: %+v", reg)
	}
	sync := "/v1/agents/" + reg.Agent + "/sync"

	// The agent's first pull carries its resources.
	code, out := h.callAs(agentKey, reg.Agent, "POST", sync, heartbeat(t, reg.Agent))
	if code != http.StatusOK {
		t.Fatalf("sync: %d %s", code, out)
	}
	var back protocol.Batch
	if err := json.Unmarshal(out, &back); err != nil || back.SliceHash == "" || back.HeartbeatIntervalS != 10 {
		t.Fatalf("sync response must acknowledge the graph: %+v %v", back, err)
	}
	if ok, why := h.link.Placeable("hazel"); !ok {
		t.Fatalf("hazel must be placeable after a heartbeat: %s", why)
	}

	// The owner sees it; the key itself is not listed, only its id.
	code, out = h.call(h.owner, "GET", "/v1/agents", nil)
	var infos []AgentInfo
	if code != http.StatusOK || json.Unmarshal(out, &infos) != nil || len(infos) != 1 {
		t.Fatalf("agents: %d %s", code, out)
	}
	if a := infos[0]; a.ID != reg.Agent || a.Cluster != "hazel" || !a.Placeable || !strings.HasPrefix(a.Key, "k_") || bytes.Contains(out, []byte("ed25519:")) {
		t.Fatalf("agent listing: %s", out)
	}
	code, out = h.call(h.owner, "GET", "/v1/clusters/hazel", nil)
	var ci ClusterInfo
	if code != http.StatusOK || json.Unmarshal(out, &ci) != nil || ci.Dispatch != "agent" || ci.Nodes != 2 {
		t.Fatalf("the agent's cluster must be in the fleet with its nodes: %d %s", code, out)
	}

	// The audit trail has the story so far, attributed to the owner's key.
	code, out = h.call(h.owner, "GET", "/v1/audit?n=50", nil)
	if code != http.StatusOK || !bytes.Contains(out, []byte(`"enroll"`)) || !bytes.Contains(out, []byte(`"register"`)) ||
		!bytes.Contains(out, []byte("by="+identity.KeyID(h.pub))) {
		t.Fatalf("audit: %d %s", code, out)
	}

	// Revoked: the same key no longer gets in, and the cluster is gone.
	if code, out := h.call(h.owner, "POST", "/v1/agents/"+reg.Agent+"/revoke", nil); code != http.StatusNoContent {
		t.Fatalf("revoke: %d %s", code, out)
	}
	if code, _ := h.callAs(agentKey, reg.Agent, "POST", sync, heartbeat(t, reg.Agent)); code != http.StatusUnauthorized {
		t.Errorf("a revoked agent must be refused: got %d", code)
	}
	if _, ok := h.m.Fleet.Get("hazel"); ok {
		t.Error("a revoked agent's cluster must leave the fleet")
	}
	if code, _ := h.call(h.owner, "POST", "/v1/agents/agt_nobody/revoke", nil); code != http.StatusNotFound {
		t.Errorf("revoking an unknown agent: want 404, got %d", code)
	}
	code, out = h.call(h.owner, "GET", "/v1/agents", nil)
	if code != http.StatusOK || !bytes.Contains(out, []byte(`"revoked":true`)) || !bytes.Contains(out, []byte(`"why":"revoked"`)) {
		t.Errorf("a revoked agent stays listed, as revoked: %s", out)
	}
}

// Without --public-url the token names the address the owner reached.
func TestEnrollTokenFallsBackToTheRequestHost(t *testing.T) {
	h := hardened(t)
	boot := h.enroll("hazel")
	if boot.URL != h.srv.URL {
		t.Errorf("token URL: want %s, got %s", h.srv.URL, boot.URL)
	}
	for name, body := range map[string]any{
		"bad cluster name": map[string]any{"cluster": "Not A Name", "manager": "flux"},
		"no manager":       map[string]any{"cluster": "oak"},
		"unknown scope":    map[string]any{"cluster": "oak", "manager": "flux", "scopes": []string{"root"}},
		"name in use":      map[string]any{"cluster": "hazel2", "manager": "flux"},
		"not json":         "{",
	} {
		if name == "name in use" {
			reg, _ := h.register(h.enroll("hazel2").Secret)
			_ = reg
		}
		if code, out := h.call(h.owner, "POST", "/v1/agents/enroll", body); code != http.StatusBadRequest {
			t.Errorf("%s: want 400, got %d %s", name, code, out)
		}
	}
}

func TestRegistrationNeedsALiveTokenAndProofOfTheKey(t *testing.T) {
	h := hardened(t)
	boot := h.enroll("hazel")
	pub, priv, _ := identity.GenerateKey()
	_, other, _ := identity.GenerateKey()
	good := protocol.RegisterRequest{Token: boot.Secret, PublicKey: identity.EncodePublic(pub)}

	// Signed by a key other than the one being registered: the caller has not
	// shown it holds the private half. The token must survive the attempt.
	req, raw := h.request("POST", "/v1/agents/register", good)
	identity.SignRequest(req, raw, identity.KeyID(pub), other, time.Now())
	if code, _ := h.send(req); code != http.StatusUnauthorized {
		t.Fatalf("registering a key without holding it: want 401, got %d", code)
	}
	if code, _ := h.call(nil, "POST", "/v1/agents/register", good); code != http.StatusUnauthorized {
		t.Errorf("an unsigned registration: want 401")
	}
	for name, body := range map[string]any{
		"not json":       "{",
		"no key":         protocol.RegisterRequest{Token: boot.Secret},
		"not a key":      protocol.RegisterRequest{Token: boot.Secret, PublicKey: "ed25519:AAAA"},
		"key of an rsa?": protocol.RegisterRequest{Token: boot.Secret, PublicKey: "ssh-rsa AAAA"},
	} {
		if code, _ := h.call(priv, "POST", "/v1/agents/register", body); code != http.StatusBadRequest {
			t.Errorf("%s: want 400, got %d", name, code)
		}
	}
	// A wrong token, correctly signed.
	bad := protocol.RegisterRequest{Token: "guess", PublicKey: identity.EncodePublic(pub)}
	if code, out := h.call(priv, "POST", "/v1/agents/register", bad); code != http.StatusUnauthorized || bytes.Contains(out, []byte("hazel")) {
		t.Errorf("a wrong token: want 401 that says nothing about the cluster, got %d %s", code, out)
	}

	// The real thing works once.
	if code, out := h.call(priv, "POST", "/v1/agents/register", good); code != http.StatusCreated {
		t.Fatalf("register: %d %s", code, out)
	}
	pub2, priv2, _ := identity.GenerateKey()
	again := protocol.RegisterRequest{Token: boot.Secret, PublicKey: identity.EncodePublic(pub2)}
	if code, _ := h.call(priv2, "POST", "/v1/agents/register", again); code != http.StatusUnauthorized {
		t.Errorf("a token must be single use: second registration got %d", code)
	}
	if n := len(h.link.Agents()); n != 1 {
		t.Errorf("want exactly one agent, got %d", n)
	}
}

// The registration request arrives before its sender is known, and names a
// public key. That text must never be treated as a path on the control plane.
func TestRegistrationNeverReadsAFileNamedInTheRequest(t *testing.T) {
	h := hardened(t)
	boot := h.enroll("hazel")
	pub, priv, _ := identity.GenerateKey()
	onDisk := filepath.Join(t.TempDir(), "some.pub")
	if err := os.WriteFile(onDisk, []byte(identity.EncodePublic(pub)), 0o644); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{onDisk, "/dev/zero", "/etc/hostname"} {
		code, out := h.call(priv, "POST", "/v1/agents/register", protocol.RegisterRequest{Token: boot.Secret, PublicKey: path})
		if code != http.StatusBadRequest {
			t.Errorf("public_key=%s: want 400, got %d %s", path, code, out)
		}
	}
	if n := len(h.link.Agents()); n != 0 {
		t.Fatalf("a key read from a server-side file was registered (%d agents)", n)
	}
}

// trackedBody reports whether the server read any of a request body.
type trackedBody struct {
	r    io.Reader
	read int
}

func (b *trackedBody) Read(p []byte) (int, error) {
	n, err := b.r.Read(p)
	b.read += n
	return n, err
}
func (b *trackedBody) Close() error { return nil }

// Nothing is read from a caller who has not named a key the server knows: the
// signature check needs the whole body in memory, and a body can be large.
func TestBodiesAreNotReadBeforeTheCallerIsKnown(t *testing.T) {
	h := hardened(t)
	routes := h.server.Routes()
	reg, agentKey := h.register(h.enroll("hazel").Secret)
	_, stranger, _ := identity.GenerateKey()
	payload := bytes.Repeat([]byte("x"), 1<<20)

	try := func(name, path string, sign func(*http.Request)) (int, int) {
		body := &trackedBody{r: bytes.NewReader(payload)}
		req := httptest.NewRequest("POST", path, body)
		if sign != nil {
			sign(req)
		}
		rec := httptest.NewRecorder()
		routes.ServeHTTP(rec, req)
		return rec.Code, body.read
	}
	signAs := func(key ed25519.PrivateKey, keyID string) func(*http.Request) {
		return func(r *http.Request) { identity.SignRequest(r, payload, keyID, key, time.Now()) }
	}
	strangerID := identity.KeyID(stranger.Public().(ed25519.PublicKey))
	for name, c := range map[string]struct {
		path string
		sign func(*http.Request)
	}{
		"owner route, unsigned":           {"/v1/jobs/submit", nil},
		"owner route, unknown key":        {"/v1/jobs/submit", signAs(stranger, strangerID)},
		"sync, unsigned":                  {"/v1/agents/" + reg.Agent + "/sync", nil},
		"sync, unknown agent":             {"/v1/agents/agt_nobody/sync", signAs(stranger, "agt_nobody")},
		"sync, another agent's key id":    {"/v1/agents/" + reg.Agent + "/sync", signAs(stranger, strangerID)},
		"sync, owner key is not an agent": {"/v1/agents/" + reg.Agent + "/sync", signAs(h.owner, identity.KeyID(h.pub))},
	} {
		code, read := try(name, c.path, c.sign)
		if code != http.StatusUnauthorized {
			t.Errorf("%s: want 401, got %d", name, code)
		}
		if read != 0 {
			t.Errorf("%s: %d bytes of the body were read before the caller was known", name, read)
		}
	}
	// A known caller's body is read (and here fails to parse).
	if code, read := try("agent", "/v1/agents/"+reg.Agent+"/sync", signAs(agentKey, reg.Agent)); code != http.StatusBadRequest || read == 0 {
		t.Errorf("a known agent's body must be read and judged: code %d, read %d", code, read)
	}

	// Registration is the one request read before its sender is known, so it
	// is small: a megabyte is refused outright.
	if code, read := try("register", "/v1/agents/register", nil); code != http.StatusRequestEntityTooLarge || read > maxRegisterBody+4096 {
		t.Errorf("an oversized registration: want 413 after at most %d bytes, got %d after %d", maxRegisterBody, code, read)
	}
}

func TestAgentsCannotSpeakForEachOther(t *testing.T) {
	h := hardened(t)
	hazel, hazelKey := h.register(h.enroll("hazel").Secret)
	birch, birchKey := h.register(h.enroll("birch").Secret)

	// birch's key, hazel's endpoint: claiming either id.
	for _, id := range []string{birch.Agent, hazel.Agent} {
		if code, _ := h.callAs(birchKey, id, "POST", "/v1/agents/"+hazel.Agent+"/sync", heartbeat(t, hazel.Agent)); code != http.StatusUnauthorized {
			t.Errorf("birch signing as %s on hazel's endpoint: want 401, got %d", id, code)
		}
	}
	// An agent key is not an owner key.
	if code, _ := h.callAs(hazelKey, hazel.Agent, "GET", "/v1/jobs", nil); code != http.StatusUnauthorized {
		t.Errorf("an agent on an owner endpoint: want 401, got %d", code)
	}
	if code, _ := h.callAs(hazelKey, hazel.Agent, "POST", "/v1/agents/enroll", map[string]any{"cluster": "x", "manager": "flux"}); code != http.StatusUnauthorized {
		t.Errorf("an agent enrolling another agent: want 401, got %d", code)
	}
	// Each on its own endpoint is fine; a body that is not a batch is not.
	if code, out := h.callAs(birchKey, birch.Agent, "POST", "/v1/agents/"+birch.Agent+"/sync?wait=0", heartbeat(t, birch.Agent)); code != http.StatusOK {
		t.Errorf("birch on its own endpoint: %d %s", code, out)
	}
	if code, _ := h.callAs(hazelKey, hazel.Agent, "POST", "/v1/agents/"+hazel.Agent+"/sync", "not a batch"); code != http.StatusBadRequest {
		t.Errorf("a body that is not a batch: want 400, got %d", code)
	}
}

// An agent enrolled only to report cannot answer offers.
func TestSyncEnforcesScopes(t *testing.T) {
	h := hardened(t)
	code, out := h.call(h.owner, "POST", "/v1/agents/enroll",
		map[string]any{"cluster": "hazel", "manager": "flux", "scopes": []string{protocol.ScopeAcceptWork}})
	if code != http.StatusCreated {
		t.Fatalf("enroll: %d %s", code, out)
	}
	var resp EnrollResponse
	_ = json.Unmarshal(out, &resp)
	boot, _ := protocol.DecodeBootstrap(resp.Token)
	reg, key := h.register(boot.Secret)
	if code, _ := h.callAs(key, reg.Agent, "POST", "/v1/agents/"+reg.Agent+"/sync", heartbeat(t, reg.Agent)); code != http.StatusForbidden {
		t.Errorf("a heartbeat from an agent without the report scope: want 403, got %d", code)
	}
}

// A long poll is held for at most one heartbeat, whatever the agent asks for.
func TestLongPollIsBoundedByTheHeartbeat(t *testing.T) {
	h := hardened(t)
	h.link = agentlink.New(agentlink.NewMemory(), agentlink.Config{HeartbeatInterval: 200 * time.Millisecond})
	agentlink.Wire(h.link, h.m)
	h.server.Link = h.link
	h.srv.Config.Handler = h.server.Routes()
	reg, key := h.register(h.enroll("hazel").Secret)
	path := "/v1/agents/" + reg.Agent + "/sync"
	if code, out := h.callAs(key, reg.Agent, "POST", path, heartbeat(t, reg.Agent)); code != http.StatusOK {
		t.Fatalf("first sync: %d %s", code, out)
	}
	started := time.Now()
	code, out := h.callAs(key, reg.Agent, "POST", path+"?wait=3600", protocol.Batch{V: protocol.Version, Agent: reg.Agent})
	if code != http.StatusOK {
		t.Fatalf("long poll: %d %s", code, out)
	}
	if held := time.Since(started); held > 5*time.Second {
		t.Errorf("a pull asking to wait an hour was held %s; the limit is one heartbeat", held)
	}
}

func TestOwnerRequestsMustBeSignedForThisServer(t *testing.T) {
	h := hardened(t)
	_, stranger, _ := identity.GenerateKey()

	if code, out := h.call(nil, "GET", "/v1/jobs", nil); code != http.StatusUnauthorized || !bytes.Contains(out, []byte("FLUXQ_KEY")) {
		t.Errorf("unsigned: want 401 that says how to sign, got %d %s", code, out)
	}
	if code, _ := h.call(stranger, "GET", "/v1/jobs", nil); code != http.StatusUnauthorized {
		t.Errorf("a stranger: want 401, got %d", code)
	}
	if code, _ := h.call(nil, "GET", "/healthz", nil); code != http.StatusOK {
		t.Errorf("the health check is open: got %d", code)
	}

	// The same signed request twice is a replay.
	req, raw := h.request("POST", "/v1/jobs/cancel", nil)
	identity.SignRequest(req, raw, identity.KeyID(h.pub), h.owner, time.Now())
	if code, out := h.send(req); code != http.StatusOK {
		t.Fatalf("first use: %d %s", code, out)
	}
	replay, _ := h.request("POST", "/v1/jobs/cancel", nil)
	replay.Header = req.Header.Clone()
	if code, out := h.send(replay); code != http.StatusUnauthorized || !bytes.Contains(out, []byte("replay")) {
		t.Errorf("replay: want 401, got %d %s", code, out)
	}

	// Signed long ago.
	req, raw = h.request("GET", "/v1/jobs", nil)
	identity.SignRequest(req, raw, identity.KeyID(h.pub), h.owner, time.Now().Add(-time.Hour))
	if code, _ := h.send(req); code != http.StatusUnauthorized {
		t.Errorf("a stale signature: want 401, got %d", code)
	}

	// Signed by the owner for another control plane that trusts the same key
	// ("staging"), then presented here by whoever received it, Host header
	// and all. This server knows its own name, so it is refused.
	h.server.Auth.Verifier.Hosts = []string{identity.PublicHost(h.srv.URL)}
	replayed := func() *http.Request {
		req, raw := h.request("POST", "/v1/agents/enroll", map[string]any{"cluster": "hazel", "manager": "flux"})
		req.Host = "staging.example.org"
		identity.SignRequest(req, raw, identity.KeyID(h.pub), h.owner, time.Now())
		return req
	}
	if code, out := h.send(replayed()); code != http.StatusUnauthorized || !bytes.Contains(out, []byte("staging.example.org")) {
		t.Fatalf("a request signed for another server: want 401 naming the host, got %d %s", code, out)
	}
	req = replayed()
	req.Host = "" // sent with this server's own Host header instead
	if code, _ := h.send(req); code != http.StatusUnauthorized {
		t.Fatalf("a request signed for another server, under this server's Host header: want 401, got %d", code)
	}
	if n := len(h.link.Store.AuditTail(0)); n != 0 {
		t.Fatalf("a replayed enrollment must not mint a token (%d audit records)", n)
	}
	// Requests signed for this server still work, including through a proxy
	// that rewrites the Host header.
	if code, out := h.call(h.owner, "GET", "/v1/jobs", nil); code != http.StatusOK {
		t.Errorf("a request signed for this server: want 200, got %d %s", code, out)
	}
	req, raw = h.request("GET", "/v1/jobs", nil)
	identity.SignRequest(req, raw, identity.KeyID(h.pub), h.owner, time.Now())
	req.Host = "internal-lb:8080"
	if code, out := h.send(req); code != http.StatusOK {
		t.Errorf("a request signed for the public host, behind a proxy: want 200, got %d %s", code, out)
	}

	// Body changed in flight.
	req, raw = h.request("POST", "/v1/agents/enroll", map[string]any{"cluster": "hazel", "manager": "flux"})
	identity.SignRequest(req, raw, identity.KeyID(h.pub), h.owner, time.Now())
	req.Body = io.NopCloser(strings.NewReader(`{"cluster":"mallory","manager":"flux"}`))
	req.ContentLength = -1
	if code, _ := h.send(req); code != http.StatusUnauthorized {
		t.Errorf("a body changed after signing: want 401, got %d", code)
	}
}

// The verified principal travels inward in a header. A client must not be able
// to set it.
func TestClientCannotNameItsOwnPrincipal(t *testing.T) {
	h := hardened(t)
	req, raw := h.request("POST", "/v1/agents/enroll", map[string]any{"cluster": "hazel", "manager": "flux"})
	req.Header.Set(principalHeader, "k_somebody_else")
	identity.SignRequest(req, raw, identity.KeyID(h.pub), h.owner, time.Now())
	if code, out := h.send(req); code != http.StatusCreated {
		t.Fatalf("enroll: %d %s", code, out)
	}
	recs := h.link.Store.AuditTail(10)
	if len(recs) == 0 || !strings.Contains(recs[len(recs)-1].Detail, "by="+identity.KeyID(h.pub)) {
		t.Fatalf("the enrollment must be attributed to the key that signed it: %+v", recs)
	}

	// And in open mode nothing sets it at all.
	o := open(t)
	seen := "unset"
	mux := http.NewServeMux()
	mux.Handle("/", o.server.Routes())
	probe := httptest.NewRequest("GET", "/healthz", nil)
	probe.Header.Set(principalHeader, "k_somebody_else")
	o.server.Routes().ServeHTTP(httptest.NewRecorder(), probe)
	seen = principal(probe)
	if seen != "" {
		t.Errorf("a client-sent principal header must be removed, saw %q", seen)
	}
}

func TestSignedSubmit(t *testing.T) {
	h := hardened(t)
	_, stranger, _ := identity.GenerateKey()
	sign := func(key ed25519.PrivateKey, opt identity.SignOptions) *identity.SignedJobspec {
		s, err := identity.SignJobspec(key, []byte(jobHostname), opt)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}

	if code, _ := h.call(h.owner, "POST", "/v1/jobs/submit", jobHostname); code != http.StatusBadRequest {
		t.Errorf("a plain jobspec: want 400, got %d", code)
	}
	// The request is the owner's, but the work inside is signed by someone else.
	if code, _ := h.call(h.owner, "POST", "/v1/jobs/submit", sign(stranger, identity.SignOptions{})); code != http.StatusUnauthorized {
		t.Errorf("work signed by a stranger: want 401, got %d", code)
	}
	old := sign(h.owner, identity.SignOptions{Now: time.Now().Add(-30 * 24 * time.Hour)})
	if code, _ := h.call(h.owner, "POST", "/v1/jobs/submit", old); code != http.StatusUnauthorized {
		t.Errorf("an expired statement: want 401, got %d", code)
	}
	tampered := sign(h.owner, identity.SignOptions{})
	tampered.Payload = bytes.Replace(tampered.Payload, []byte("hostname"), []byte("evilcmd!"), 1)
	if code, _ := h.call(h.owner, "POST", "/v1/jobs/submit", tampered); code != http.StatusUnauthorized {
		t.Errorf("a tampered statement: want 401, got %d", code)
	}
	notJob, _ := identity.SignJobspec(h.owner, []byte(`"just a string"`), identity.SignOptions{})
	if code, _ := h.call(h.owner, "POST", "/v1/jobs/submit", notJob); code != http.StatusBadRequest {
		t.Errorf("signed JSON that is not a jobspec: want 400, got %d", code)
	}

	good := sign(h.owner, identity.SignOptions{Sites: []string{"hazel"}})
	code, out := h.call(h.owner, "POST", "/v1/jobs/submit", good)
	var resp map[string]string
	if code != http.StatusOK || json.Unmarshal(out, &resp) != nil || resp["id"] == "" || resp["principal"] != identity.KeyID(h.pub) {
		t.Fatalf("signed submit: %d %s", code, out)
	}
	j, ok := h.m.Queue.Get(resp["id"])
	if !ok || j.Signed == nil || j.StatementID != resp["statement"] || len(j.Sites) != 1 || j.Sites[0] != "hazel" {
		t.Fatalf("the queued job must carry the signature and its sites: %+v", j)
	}
	if code, out := h.call(h.owner, "POST", "/v1/jobs/submit", good); code != http.StatusConflict || !bytes.Contains(out, []byte(resp["id"])) {
		t.Errorf("the same statement twice: want 409 naming the first job, got %d %s", code, out)
	}
}

// ---- open mode ----

func TestOpenServerHostsNoAgents(t *testing.T) {
	h := open(t)
	for _, c := range [][2]string{
		{"POST", "/v1/agents/enroll"}, {"GET", "/v1/agents"}, {"POST", "/v1/agents/register"},
		{"POST", "/v1/agents/agt_x/sync"}, {"POST", "/v1/agents/agt_x/revoke"}, {"GET", "/v1/audit"},
	} {
		if code, _ := h.call(nil, c[0], c[1], map[string]string{}); code != http.StatusNotFound {
			t.Errorf("%s %s on an open server: want 404, got %d", c[0], c[1], code)
		}
	}
	// A hardened server with no link does not serve them either.
	h.server.Auth = NewAuth()
	h.srv.Config.Handler = h.server.Routes()
	if code, _ := h.call(nil, "POST", "/v1/agents/register", map[string]string{}); code != http.StatusNotFound {
		t.Errorf("agent endpoints without a link: want 404, got %d", code)
	}
}

func TestClusterLifecycleAndItsSecret(t *testing.T) {
	h := open(t)
	post := func(path string, body any, secret string) (int, []byte) {
		req, _ := h.request("POST", path, body)
		if secret != "" {
			req.Header.Set("Authorization", "Bearer "+secret)
		}
		return h.send(req)
	}
	del := func(path, secret string) (int, []byte) {
		req, _ := h.request("DELETE", path, nil)
		if secret != "" {
			req.Header.Set("Authorization", "Bearer "+secret)
		}
		return h.send(req)
	}

	for name, body := range map[string]any{
		"no name":             RegisterRequest{Manager: "flux-operator"},
		"not json":            "{",
		"reserved config key": RegisterRequest{Name: "x", Manager: "flux-operator", Config: map[string]string{"agent": "agt_1"}},
	} {
		if code, _ := post("/v1/clusters/register", body, ""); code != http.StatusBadRequest {
			t.Errorf("%s: want 400, got %d", name, code)
		}
	}
	code, out := post("/v1/clusters/register", RegisterRequest{Name: "alpha", Manager: "flux-operator"}, "")
	var reg RegisterResponse
	if code != http.StatusCreated || json.Unmarshal(out, &reg) != nil || reg.Secret == "" || reg.Handle != "flux-operator://alpha" {
		t.Fatalf("register: %d %s", code, out)
	}
	if code, _ := post("/v1/clusters/register", RegisterRequest{Name: "alpha", Manager: "flux-operator"}, ""); code != http.StatusConflict {
		t.Errorf("registering over a name: want 409, got %d", code)
	}
	code, out = post("/v1/clusters/register", RegisterRequest{Name: "beta", Handle: "custom://x"}, "")
	var beta RegisterResponse
	if code != http.StatusCreated || json.Unmarshal(out, &beta) != nil || beta.Handle != "custom://x" || beta.Secret == reg.Secret {
		t.Fatalf("register beta: %d %s", code, out)
	}

	// Edits need the cluster's own secret.
	g := graph.BuildContainment("alpha", "flux-operator", "flux-operator://alpha", []graph.NodeSpec{{Count: 3, Cores: 8}}, nil)
	spec := SubsystemSpec{Graph: g}
	sub := "/v1/clusters/alpha/subsystems/" + graph.ContainmentSubsystem
	for name, secret := range map[string]string{"none": "", "wrong": "nope", "another cluster's": beta.Secret, "a prefix": reg.Secret[:10]} {
		if code, _ := post(sub, spec, secret); code != http.StatusUnauthorized {
			t.Errorf("subsystem edit with %s secret: want 401, got %d", name, code)
		}
	}
	if code, _ := post("/v1/clusters/nowhere/subsystems/x", spec, reg.Secret); code != http.StatusUnauthorized {
		t.Errorf("an edit to an unknown cluster: want 401, got %d", code)
	}
	if code, _ := post(sub, SubsystemSpec{}, reg.Secret); code != http.StatusBadRequest {
		t.Errorf("a subsystem with no graph: want 400, got %d", code)
	}
	if code, _ := post(sub, "{", reg.Secret); code != http.StatusBadRequest {
		t.Errorf("a subsystem that is not json: want 400, got %d", code)
	}
	if code, out := post(sub, spec, reg.Secret); code != http.StatusCreated {
		t.Fatalf("subsystem register: %d %s", code, out)
	}

	// Reads.
	code, out = h.call(nil, "GET", "/v1/clusters", nil)
	var list []ClusterInfo
	if code != http.StatusOK || json.Unmarshal(out, &list) != nil || len(list) != 2 {
		t.Fatalf("clusters: %d %s", code, out)
	}
	code, out = h.call(nil, "GET", "/v1/clusters/alpha", nil)
	var ci ClusterInfo
	if code != http.StatusOK || json.Unmarshal(out, &ci) != nil || ci.Nodes != 3 || ci.Dispatch != "emulated" {
		t.Fatalf("cluster alpha: %d %s", code, out)
	}
	if code, _ := h.call(nil, "GET", "/v1/clusters/nowhere", nil); code != http.StatusNotFound {
		t.Errorf("an unknown cluster: want 404, got %d", code)
	}
	if code, out := h.call(nil, "GET", "/v1/managers", nil); code != http.StatusOK || !bytes.Contains(out, []byte("flux-operator")) {
		t.Errorf("managers: %d %s", code, out)
	}
	if code, out := h.call(nil, "GET", "/v1/vocabulary", nil); code != http.StatusOK {
		t.Errorf("vocabulary: %d %s", code, out)
	}

	// Removal, with the secret.
	if code, _ := del(sub, "nope"); code != http.StatusUnauthorized {
		t.Errorf("subsystem removal with a wrong secret: want 401, got %d", code)
	}
	// Containment is the cluster's resources: it is replaced, never removed.
	if code, _ := del(sub, reg.Secret); code != http.StatusNotFound {
		t.Errorf("removing containment: want 404, got %d", code)
	}
	arch := "/v1/clusters/alpha/subsystems/architecture"
	if code, out := post(arch, SubsystemSpec{Descriptive: true, Graph: g}, reg.Secret); code != http.StatusCreated {
		t.Fatalf("descriptive subsystem register: %d %s", code, out)
	}
	if code, out := del(arch, reg.Secret); code != http.StatusNoContent {
		t.Errorf("subsystem removal: %d %s", code, out)
	}
	if code, _ := del(arch, reg.Secret); code != http.StatusNotFound {
		t.Errorf("removing a subsystem twice: want 404, got %d", code)
	}
	if code, _ := post("/v1/clusters/alpha/unregister", nil, beta.Secret); code != http.StatusUnauthorized {
		t.Errorf("unregister with another cluster's secret: want 401, got %d", code)
	}
	if code, out := post("/v1/clusters/alpha/unregister", nil, reg.Secret); code != http.StatusNoContent {
		t.Fatalf("unregister: %d %s", code, out)
	}
	// The secret went with the cluster.
	if code, _ := post("/v1/clusters/alpha/unregister", nil, reg.Secret); code != http.StatusUnauthorized {
		t.Errorf("a removed cluster's secret must stop working: got %d", code)
	}
}

func TestJobsOverTheOpenAPI(t *testing.T) {
	h := open(t)
	g := graph.BuildContainment("alpha", "flux-operator", "flux-operator://alpha", []graph.NodeSpec{{Count: 2, Cores: 8}}, nil)
	if err := h.m.RegisterCluster(graph.ClusterGraph{ID: "alpha", Manager: graph.FluxOperator, Handle: "flux-operator://alpha",
		Subsystems: map[string]*graph.JGF{}, Descriptive: map[string]bool{}}); err != nil {
		t.Fatal(err)
	}
	if err := h.m.RegisterSubsystem("alpha", graph.ContainmentSubsystem, g, false); err != nil {
		t.Fatal(err)
	}

	for _, path := range []string{"/v1/jobs/submit", "/v1/jobs/satisfy"} {
		if code, _ := h.call(nil, "POST", path, "{"); code != http.StatusBadRequest {
			t.Errorf("%s with a body that is not json: want 400, got %d", path, code)
		}
	}
	code, out := h.call(nil, "POST", "/v1/jobs/satisfy", jobHostname)
	var cands []matcher.Candidate
	if code != http.StatusOK || json.Unmarshal(out, &cands) != nil || len(cands) != 1 {
		t.Fatalf("satisfy: %d %s", code, out)
	}
	if code, out := h.call(nil, "POST", "/v1/jobs/satisfy?dispatchable=1", jobHostname); code != http.StatusOK {
		t.Errorf("satisfy dispatchable: %d %s", code, out)
	}
	code, out = h.call(nil, "POST", "/v1/jobs/satisfy?trace=1", jobHostname)
	var receipt SatisfyReceipt
	if code != http.StatusOK || json.Unmarshal(out, &receipt) != nil || len(receipt.Candidates) != 1 {
		t.Fatalf("satisfy with a trace: %d %s", code, out)
	}

	code, out = h.call(nil, "POST", "/v1/jobs/submit", jobHostname)
	var resp map[string]string
	if code != http.StatusOK || json.Unmarshal(out, &resp) != nil || resp["id"] == "" {
		t.Fatalf("submit: %d %s", code, out)
	}
	id := resp["id"]
	code, out = h.call(nil, "GET", "/v1/jobs/"+id, nil)
	var j queue.Job
	if code != http.StatusOK || json.Unmarshal(out, &j) != nil || j.ID != id {
		t.Fatalf("job: %d %s", code, out)
	}
	code, out = h.call(nil, "GET", "/v1/jobs", nil)
	var all []queue.Job
	if code != http.StatusOK || json.Unmarshal(out, &all) != nil || len(all) != 1 {
		t.Fatalf("jobs: %d %s", code, out)
	}
	if code, _ := h.call(nil, "GET", "/v1/jobs/job-nope", nil); code != http.StatusNotFound {
		t.Errorf("an unknown job: want 404, got %d", code)
	}
	if code, _ := h.call(nil, "GET", "/v1/jobs/job-nope/log", nil); code != http.StatusNotFound {
		t.Errorf("the log of an unknown job: want 404, got %d", code)
	}

	// A client that has a user key signs what it submits, even to an open
	// server. The server checks no signature, but it must queue the job that
	// was signed, not an empty one.
	_, priv, _ := identity.GenerateKey()
	envelope, err := identity.SignJobspec(priv, []byte(jobHostname), identity.SignOptions{})
	if err != nil {
		t.Fatal(err)
	}
	code, out = h.call(nil, "POST", "/v1/jobs/submit", envelope)
	if code != http.StatusOK || json.Unmarshal(out, &resp) != nil {
		t.Fatalf("a signed jobspec to an open server: %d %s", code, out)
	}
	if sj, ok := h.m.Queue.Get(resp["id"]); !ok || sj.Spec.Name() != "hostname" || len(sj.Spec.Resources) != 1 || len(sj.Spec.Command()) != 1 {
		t.Fatalf("the job inside the envelope was not the one queued: %+v", sj.Spec)
	}
	if code, out := h.call(nil, "POST", "/v1/jobs/satisfy", envelope); code != http.StatusOK || !bytes.Contains(out, []byte("alpha")) {
		t.Errorf("satisfy of a signed jobspec: %d %s", code, out)
	}
	// Neither an envelope with nothing in it nor JSON that is not a job.
	for name, body := range map[string]string{
		"an envelope around nothing":   `{"payload":"e30=","sig":"AA=="}`,
		"an envelope that is not json": `{"payload":"bm9wZQ==","sig":"AA=="}`,
		"json with nothing of a job":   `{"hello":"world"}`,
		"an empty object":              `{}`,
	} {
		before := len(h.m.Queue.All())
		if code, _ := h.call(nil, "POST", "/v1/jobs/submit", body); code != http.StatusBadRequest {
			t.Errorf("%s: want 400, got %d", name, code)
		}
		if len(h.m.Queue.All()) != before {
			t.Errorf("%s: a job was queued", name)
		}
	}

	// Dispatch it (emulated), then read its log and cancel everything.
	h.m.Step()
	if code, out := h.call(nil, "GET", "/v1/jobs/"+id+"/log", nil); code != http.StatusOK {
		t.Errorf("log: %d %s", code, out)
	}
	if code, _ := h.call(nil, "POST", "/v1/jobs/job-nope/cancel", nil); code != http.StatusNotFound {
		t.Errorf("cancelling an unknown job: want 404, got %d", code)
	}
	second, _ := h.m.Submit(j.Spec)
	if code, out := h.call(nil, "POST", "/v1/jobs/"+second+"/cancel", nil); code != http.StatusOK || !bytes.Contains(out, []byte(second)) {
		t.Errorf("cancel: %d %s", code, out)
	}
	code, out = h.call(nil, "POST", "/v1/jobs/cancel", nil)
	var cancelled struct {
		Cancelled []string `json:"cancelled"`
		Count     int      `json:"count"`
	}
	if code != http.StatusOK || json.Unmarshal(out, &cancelled) != nil || cancelled.Cancelled == nil || cancelled.Count != len(cancelled.Cancelled) {
		t.Errorf("cancel all: %d %s", code, out)
	}

	var table bytes.Buffer
	RenderTable(&table, h.m.Queue.All())
	if !strings.Contains(table.String(), "JOBID") || !strings.Contains(table.String(), id) {
		t.Errorf("job table:\n%s", table.String())
	}
}

// jobAuth and clusterAuth are the seams a deployment plugs its own checks in.
type denyJobs struct{}

func (denyJobs) AuthenticateJob(*http.Request, jobspecT) error { return errDenied }

func TestPluggableJobAuthIsConsulted(t *testing.T) {
	h := open(t)
	h.server.JobAuth = denyJobs{}
	h.srv.Config.Handler = h.server.Routes()
	for _, path := range []string{"/v1/jobs/submit", "/v1/jobs/satisfy"} {
		if code, _ := h.call(nil, "POST", path, jobHostname); code != http.StatusUnauthorized {
			t.Errorf("%s refused by JobAuth: want 401, got %d", path, code)
		}
	}
	if len(h.m.Queue.All()) != 0 {
		t.Error("a job refused by JobAuth must not be queued")
	}
}

// Registration is the one endpoint a stranger can sign for, with a key made
// up for the purpose. Without a live token such a request must leave nothing
// behind: no remembered nonce, no audit record.
func TestStrangersCannotMakeTheServerRememberThem(t *testing.T) {
	h := hardened(t)
	h.enroll("hazel") // a live token exists; the stranger does not have it
	nonces, audit := h.server.Auth.Verifier.Remembered(), len(h.link.Store.AuditTail(1<<20))
	for i := 0; i < 200; i++ {
		pub, priv, _ := identity.GenerateKey()
		code, _ := h.call(priv, "POST", "/v1/agents/register",
			protocol.RegisterRequest{Token: fmt.Sprintf("guess-%d", i), PublicKey: identity.EncodePublic(pub)})
		if code != http.StatusUnauthorized {
			t.Fatalf("a guessed token: %d", code)
		}
	}
	if got := h.server.Auth.Verifier.Remembered(); got != nonces {
		t.Errorf("%d nonces were remembered for strangers", got-nonces)
	}
	if got := len(h.link.Store.AuditTail(1 << 20)); got != audit {
		t.Errorf("%d audit records were written for strangers", got-audit)
	}
}

// Naming a known key is not enough to have a body read: a key id is public.
// The signature headers must be whole and the timestamp current first.
func TestBodiesAreNotReadForARequestThatCouldNeverVerify(t *testing.T) {
	h := hardened(t)
	routes := h.server.Routes()
	reg, agentKey := h.register(h.enroll("hazel").Secret)
	payload := bytes.Repeat([]byte("x"), 1<<20)
	ownerID := identity.KeyID(h.pub)
	for name, c := range map[string]struct {
		path   string
		key    ed25519.PrivateKey
		id     string
		change func(*http.Request)
	}{
		"owner, stale timestamp":     {"/v1/jobs/submit", h.owner, ownerID, func(r *http.Request) { r.Header.Set(identity.HeaderTimestamp, "1000000000") }},
		"owner, no signature":        {"/v1/jobs/submit", h.owner, ownerID, func(r *http.Request) { r.Header.Del(identity.HeaderSignature) }},
		"owner, signature not b64":   {"/v1/jobs/submit", h.owner, ownerID, func(r *http.Request) { r.Header.Set(identity.HeaderSignature, "!!!") }},
		"owner, signature too short": {"/v1/jobs/submit", h.owner, ownerID, func(r *http.Request) { r.Header.Set(identity.HeaderSignature, "AAAA") }},
		"owner, no nonce":            {"/v1/jobs/submit", h.owner, ownerID, func(r *http.Request) { r.Header.Del(identity.HeaderNonce) }},
		"agent, stale timestamp":     {"/v1/agents/" + reg.Agent + "/sync", agentKey, reg.Agent, func(r *http.Request) { r.Header.Set(identity.HeaderTimestamp, "1000000000") }},
		"agent, signature not b64":   {"/v1/agents/" + reg.Agent + "/sync", agentKey, reg.Agent, func(r *http.Request) { r.Header.Set(identity.HeaderSignature, "!!!") }},
	} {
		body := &trackedBody{r: bytes.NewReader(payload)}
		req := httptest.NewRequest("POST", c.path, body)
		identity.SignRequest(req, payload, c.id, c.key, time.Now())
		c.change(req)
		rec := httptest.NewRecorder()
		routes.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized || body.read != 0 {
			t.Errorf("%s: want 401 with nothing read, got %d after %d bytes", name, rec.Code, body.read)
		}
	}
}
