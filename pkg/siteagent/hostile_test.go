package siteagent_test

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/converged-computing/fluxq/pkg/agentlink"
	"github.com/converged-computing/fluxq/pkg/identity"
	"github.com/converged-computing/fluxq/pkg/protocol"
	"github.com/converged-computing/fluxq/pkg/siteagent"
)

// hostile is a control plane that has been taken over: the test decides
// exactly what it answers, and sees exactly what the agent sent.
type hostile struct {
	answer func(out protocol.Batch) protocol.Batch
	sent   []protocol.Batch
}

func (h *hostile) Exchange(out protocol.Batch, wait time.Duration) (protocol.Batch, error) {
	h.sent = append(h.sent, out)
	return h.answer(out), nil
}

func envelope(t *testing.T, typ protocol.Type, seq uint64, body any) protocol.Envelope {
	t.Helper()
	env, err := protocol.Pack(typ, "agt_x", seq, time.Now(), body)
	if err != nil {
		t.Fatal(err)
	}
	return env
}

// A sequence number far ahead is remembered across restarts, so believing one
// would make the agent deaf to every real message after it. It is refused, and
// the agent still hears the next real message.
func TestAHugeSequenceNumberDoesNotDeafenTheAgent(t *testing.T) {
	r := newRig(t)
	r.pull()
	h := &hostile{answer: func(protocol.Batch) protocol.Batch {
		return protocol.Batch{Messages: []protocol.Envelope{
			envelope(t, protocol.TypeCancel, 1<<40, protocol.Cancel{Work: "w-none", Attempt: 1})}}
	}}
	r.agent.Transport = h
	if _, err := r.agent.Step(0); err == nil {
		t.Fatal("a sequence number 2^40 ahead must be refused")
	}
	// Reopen from disk: nothing of it was kept.
	r.agent.Transport = nil
	id := r.submit(jobJSON(1, 60, "hostname"))
	for i := 0; i < 4; i++ {
		r.pull()
	}
	if n := len(r.inst.WaitCount(1)); n != 1 {
		t.Fatalf("after the bad message the agent no longer takes real work (job %s: %s)", id, r.job(id).State)
	}
}

// Every cancel for work the agent never saw costs an answer, kept until it is
// acknowledged. A control plane that sends them without end and acknowledges
// nothing must not be able to grow the agent's state without end.
func TestAFloodOfMessagesDoesNotGrowTheAgentWithoutBound(t *testing.T) {
	r := newRig(t)
	r.pull()
	seq := uint64(0)
	h := &hostile{answer: func(protocol.Batch) protocol.Batch {
		var b protocol.Batch // Ack stays 0: nothing is ever acknowledged
		for i := 0; i < 3000; i++ {
			seq++
			b.Messages = append(b.Messages, envelope(t, protocol.TypeCancel, seq, protocol.Cancel{Work: fmt.Sprintf("w%d", seq), Attempt: 1}))
		}
		return b
	}}
	r.agent.Transport = h
	for i := 0; i < 8; i++ {
		seq = 0 // the same messages again, as an honest resend would be
		if i > 0 {
			seq = uint64(i) * 3000 // and then ever more new ones
		}
		if _, err := r.agent.Step(0); err != nil {
			t.Fatal(err)
		}
	}
	last := h.sent[len(h.sent)-1]
	if n := len(last.Messages); n > 4096+1 {
		t.Errorf("the agent is holding %d unacknowledged answers", n-1)
	}
	if info, err := os.Stat(filepath.Join(r.dir, "state.json")); err != nil || info.Size() > 8<<20 {
		t.Errorf("state.json grew to %d bytes: %v", info.Size(), err)
	}
	// One pull takes a bounded number of messages, however many arrive.
	if got := len(h.sent[1].Messages) - 1; got > 1024 {
		t.Errorf("the first pull was answered with %d messages at once", got)
	}
}

// Work ids are recorded, logged and sent back; one that is not an id is dropped.
func TestWorkIDsFromTheControlPlaneAreChecked(t *testing.T) {
	r := newRig(t)
	r.pull()
	signed, _ := identity.SignJobspec(r.owner, jobJSON(1, 60, "hostname"), identity.SignOptions{Now: r.clock()})
	bad := []string{"", "\x1b[2Jwiped", "w 1", "w\n1", strings.Repeat("w", 257), "../../etc/passwd"}
	h := &hostile{answer: func(protocol.Batch) protocol.Batch { return protocol.Batch{} }}
	seq := uint64(0)
	h.answer = func(protocol.Batch) protocol.Batch {
		var b protocol.Batch
		for _, id := range bad {
			seq++
			b.Messages = append(b.Messages, envelope(t, protocol.TypeCancel, seq, protocol.Cancel{Work: id, Attempt: 1}))
			seq++
			b.Messages = append(b.Messages, envelope(t, protocol.TypeOffer, seq, protocol.Offer{Work: id, Attempt: 1,
				Kind: protocol.KindJob, Target: protocol.TargetShared, ExpiresAt: r.clock().Add(time.Hour), Signed: signed}))
		}
		seq++
		b.Messages = append(b.Messages, envelope(t, protocol.TypeOffer, seq, protocol.Offer{Work: "w1", Attempt: -1,
			Kind: protocol.KindJob, Target: protocol.TargetShared, ExpiresAt: r.clock().Add(time.Hour), Signed: signed}))
		return b
	}
	r.agent.Transport = h
	for i := 0; i < 2; i++ {
		if _, err := r.agent.Step(0); err != nil {
			t.Fatal(err)
		}
	}
	if n := len(h.sent[1].Messages) - 1; n != 0 {
		t.Errorf("the agent answered %d messages whose work id is not valid", n)
	}
	if r.inst.Count() != 0 {
		t.Error("an offer with a bad work id reached the scheduler")
	}
	state, _ := os.ReadFile(filepath.Join(r.dir, "state.json"))
	if strings.Contains(string(state), "wiped") || strings.Contains(string(state), "passwd") {
		t.Error("a bad work id was written to the agent's state")
	}
}

// What the control plane says at registration is checked too.
func TestInitChecksTheRegistrationAnswer(t *testing.T) {
	pub, _, _ := identity.GenerateKey()
	principal := identity.EncodePublic(pub)
	answer := protocol.RegisterResponse{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusCreated)
		json.NewEncoder(w).Encode(answer)
	}))
	defer srv.Close()
	token := protocol.Bootstrap{URL: srv.URL, Secret: "s"}.Encode()
	try := func(resp protocol.RegisterResponse, cluster string) (siteagent.Config, error) {
		answer = resp
		return siteagent.Init(siteagent.InitOptions{Dir: filepath.Join(t.TempDir(), "agent"), Token: token,
			Principal: principal, AllowPlainHTTP: true, Cluster: cluster})
	}
	for name, resp := range map[string]protocol.RegisterResponse{
		"an agent id that is a path":  {Agent: "agt_x/../../v1/jobs", Cluster: "hazel"},
		"an agent id with an escape":  {Agent: "agt_\x1b[2J", Cluster: "hazel"},
		"no agent id":                 {Cluster: "hazel"},
		"a cluster name with a space": {Agent: "agt_abc", Cluster: "hazel prod"},
	} {
		if _, err := try(resp, ""); err == nil {
			t.Errorf("%s: init must fail", name)
		}
	}
	if _, err := try(protocol.RegisterResponse{Agent: "agt_abc", Cluster: "birch"}, "hazel"); err == nil || !strings.Contains(err.Error(), "birch") {
		t.Errorf("a token for another cluster than the one expected: %v", err)
	}
	for sent, want := range map[int]int{0: 15, -4: 15, 20: 20, 1 << 40: 3600} {
		cfg, err := try(protocol.RegisterResponse{Agent: "agt_abc", Cluster: "hazel", Manager: "flux\x1b[0m", HeartbeatIntervalS: sent}, "hazel")
		if err != nil || cfg.HeartbeatS != want {
			t.Errorf("heartbeat %d: got %d, want %d (%v)", sent, cfg.HeartbeatS, want, err)
		}
		if strings.ContainsRune(cfg.Manager, 0x1b) {
			t.Error("the manager name kept its escape sequence")
		}
	}
	// An error body from the control plane is cut and cleaned before it is shown.
	loud := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "\x1b[2J"+strings.Repeat("A", 1<<16), http.StatusConflict)
	}))
	defer loud.Close()
	_, err := siteagent.Init(siteagent.InitOptions{Dir: filepath.Join(t.TempDir(), "agent"),
		Token: protocol.Bootstrap{URL: loud.URL, Secret: "s"}.Encode(), Principal: principal, AllowPlainHTTP: true})
	if err == nil || len(err.Error()) > 1024 || strings.ContainsRune(err.Error(), 0x1b) {
		t.Errorf("a long error with an escape was passed on: %d bytes", len(fmt.Sprint(err)))
	}
}

// A policy already in the directory is kept. If it does not trust the
// principal being enrolled, init stops before the token is spent.
func TestInitKeepsAnExistingPolicyOnlyIfItTrustsThePrincipal(t *testing.T) {
	r := newRig(t)
	secret, _, err := r.link.Enroll(agentlink.EnrollRequest{Cluster: "birch", Manager: "flux"}, "k")
	if err != nil {
		t.Fatal(err)
	}
	token := protocol.Bootstrap{URL: r.srv.URL, Secret: secret}.Encode()
	other, _, _ := identity.GenerateKey()
	dir := filepath.Join(t.TempDir(), "agent")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	policy := siteagent.DefaultPolicy(identity.EncodePublic(other))
	policy.MaxNodes = 7
	blob, _ := json.Marshal(policy)
	if err := os.WriteFile(siteagent.PolicyPath(dir), blob, 0o600); err != nil {
		t.Fatal(err)
	}
	opt := siteagent.InitOptions{Dir: dir, Token: token, Principal: identity.EncodePublic(r.pub), AllowPlainHTTP: true}
	if _, err := siteagent.Init(opt); err == nil {
		t.Fatal("init with a policy that trusts somebody else must be refused")
	}
	if !r.link.TokenLive(secret) {
		t.Fatal("the refusal spent the token")
	}
	policy.Principals = append(policy.Principals, identity.EncodePublic(r.pub))
	blob, _ = json.Marshal(policy)
	if err := os.WriteFile(siteagent.PolicyPath(dir), blob, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := siteagent.Init(opt); err != nil {
		t.Fatal(err)
	}
	kept, _, err := siteagent.LoadPolicy(siteagent.PolicyPath(dir))
	if err != nil || kept.MaxNodes != 7 {
		t.Errorf("the existing policy was replaced: %+v %v", kept, err)
	}
}
