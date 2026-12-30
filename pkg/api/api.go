// Package api exposes the queue manager over HTTP under /v1 with explicit,
// named actions (no ambiguous verbs on collections). Registration and
// subsystem-attach are separate concerns: registering a cluster creates an
// EMPTY named cluster and returns a per-cluster secret; resources arrive only
// as JGF subsystems (containment included). Everything ingested is JGF or a
// jobspec — the server never synthesizes graphs from ad-hoc fields.
package api

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"text/tabwriter"
	"time"

	"github.com/converged-computing/fluxq/pkg/agentlink"
	"github.com/converged-computing/fluxq/pkg/events"
	"github.com/converged-computing/fluxq/pkg/graph"
	"github.com/converged-computing/fluxq/pkg/hold"
	"github.com/converged-computing/fluxq/pkg/identity"
	"github.com/converged-computing/fluxq/pkg/jobspec"
	"github.com/converged-computing/fluxq/pkg/manager"
	"github.com/converged-computing/fluxq/pkg/matcher"
	"github.com/converged-computing/fluxq/pkg/queue"
	"github.com/converged-computing/fluxq/pkg/score"
	"github.com/converged-computing/fluxq/pkg/vocabulary"
)

// JobAuthenticator gates submit/assess. Default: allow all.
type JobAuthenticator interface {
	AuthenticateJob(r *http.Request, js jobspec.Jobspec) error
}

// ClusterAuthenticator gates cluster edits (add/remove subsystem, unregister).
// Default: the register-issued per-cluster secret, presented as a bearer token.
type ClusterAuthenticator interface {
	AuthenticateClusterEdit(r *http.Request, cluster string) error
}

type Server struct {
	M           *manager.Manager
	JobAuth     JobAuthenticator
	ClusterAuth ClusterAuthenticator

	// Auth turns on hardened mode (see auth.go). Link hosts site agents and is
	// only served when Auth is set: an open server must not hand out
	// enrollment tokens.
	Auth *Auth
	Link *agentlink.Link
	// PublicURL and TLSPin go into enrollment tokens: where agents should
	// call, and which TLS key they must find there.
	PublicURL string
	TLSPin    string
	// JoinOpen admits a site that asks to join (POST /v1/agents/join) at
	// once, with no answer from the owner. Otherwise it waits to be approved.
	JoinOpen bool
	// Events is the control plane's event log, served at /v1/events when set.
	Events *events.Log
}

// NewServer wires the default auth: allow-all jobs, secret-gated cluster edits.
func NewServer(m *manager.Manager) *Server {
	return &Server{M: m, JobAuth: allowAllJobs{}, ClusterAuth: newSecretStore()}
}

func (s *Server) Routes() *http.ServeMux {
	if s.JobAuth == nil {
		s.JobAuth = allowAllJobs{}
	}
	if s.ClusterAuth == nil {
		s.ClusterAuth = newSecretStore()
	}
	mux := http.NewServeMux()
	// Remove anything a client sent in the header we use to pass the verified
	// principal inward, before any handler can read it.
	handle := func(pattern string, h http.HandlerFunc) {
		mux.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) {
			r.Header.Del(principalHeader)
			h(w, r)
		})
	}
	o := s.owner
	handle("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok\n")) })
	// clusters
	handle("POST /v1/clusters/register", o(s.registerCluster))
	handle("POST /v1/clusters/{name}/unregister", o(s.unregisterCluster))
	handle("GET /v1/clusters", o(s.clusters))
	handle("GET /v1/managers", o(s.managers))
	handle("GET /v1/clusters/{name}", o(s.cluster))
	// subsystems (POST/DELETE on the typed subresource = add/remove)
	handle("GET /v1/vocabulary", o(s.vocabulary))
	handle("GET /v1/clusters/{name}/subsystems/{sub}", o(s.subsystem))
	handle("GET /v1/clusters/{name}/preferences", o(s.preferences))
	handle("POST /v1/clusters/{name}/subsystems/{sub}", o(s.registerSubsystem))
	handle("DELETE /v1/clusters/{name}/subsystems/{sub}", o(s.unregisterSubsystem))
	// jobs
	if s.Auth != nil {
		handle("POST /v1/jobs/submit", o(s.submitSigned))
	} else {
		handle("POST /v1/jobs/submit", s.submit)
	}
	handle("POST /v1/jobs/satisfy", o(s.satisfy))
	handle("GET /v1/jobs", o(s.jobs))
	handle("GET /v1/jobs/{id}", o(s.job))
	handle("GET /v1/jobs/{id}/log", o(s.log))
	handle("POST /v1/jobs/{id}/cancel", o(s.cancelJob))
	handle("POST /v1/jobs/cancel", o(s.cancelAll))
	// how the control plane chooses between clusters, read and changed
	handle("GET /v1/rule", o(s.rule))
	handle("POST /v1/rule", o(s.setRule))
	if s.Events != nil {
		handle("GET /v1/events", o(s.events))
	}
	// site agents: only with hardened auth
	if s.Auth != nil && s.Link != nil {
		handle("POST /v1/agents/enroll", o(s.enroll))
		handle("GET /v1/agents", o(s.agents))
		handle("POST /v1/agents/{id}/revoke", o(s.revokeAgent))
		handle("GET /v1/audit", o(s.audit))
		handle("POST /v1/agents/register", s.registerAgent) // enrollment token + proof of the new key
		handle("POST /v1/agents/join", s.joinAgent)         // no token: proof of a new key, then the owner's approval
		handle("GET /v1/agents/joins", o(s.joins))
		handle("POST /v1/agents/joins/{cluster}/approve", o(s.approveJoin))
		handle("POST /v1/agents/joins/{cluster}/deny", o(s.denyJoin))
		handle("POST /v1/agents/joins/{cluster}/expect", o(s.expectJoin)) // approval ahead of the request
		handle("POST /v1/agents/{id}/sync", s.syncAgent)                  // the agent's own key
	}
	return mux
}

// ---- cluster registration (creates an empty cluster, returns a secret) ----

type RegisterRequest struct {
	Name    string `json:"name"`
	Manager string `json:"manager"`
	Handle  string `json:"handle,omitempty"`
	// Config is backend-interpreted dispatch metadata (agnostic to the core).
	// Providing it opts a cluster into REAL dispatch; omitting it emulates.
	// Flux: {"uri":"local"} or {"uri":"ssh://host/run/flux/local"}.
	// Kubernetes (future): {"kubeconfig":"/path/to/kubeconfig"}.
	Config map[string]string `json:"config,omitempty"`
	// Discover: after registering, read the cluster's nodes and auto-create
	// descriptive subsystems (architecture, gpu vendor, network).
	Discover bool `json:"discover,omitempty"`
}

type RegisterResponse struct {
	Name          string   `json:"name"`
	Handle        string   `json:"handle"`
	Secret        string   `json:"secret"`
	Discovered    []string `json:"discovered,omitempty"`
	DiscoverError string   `json:"discover_error,omitempty"`
}

func (s *Server) registerCluster(w http.ResponseWriter, r *http.Request) {
	var req RegisterRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if req.Name == "" {
		http.Error(w, "cluster name is required", http.StatusBadRequest)
		return
	}
	// A name is an identity. Registering over one would hand its work, and a
	// fresh secret for it, to whoever asked last.
	if _, taken := s.M.Fleet.Get(req.Name); taken {
		http.Error(w, fmt.Sprintf("cluster %q is already registered; unregister it first", req.Name), http.StatusConflict)
		return
	}
	if _, reserved := req.Config[agentlink.ConfigKey]; reserved {
		http.Error(w, "the \"agent\" config key is set by agent enrollment, not by registration", http.StatusBadRequest)
		return
	}
	// handle is the driver's native connection target. It defaults to the
	// human-readable manager://name, but stays opaque and free-form — a real
	// driver may need richer coordinates (namespace, endpoint, kube-context,
	// flux URI), so the caller can override it. manager remains its own
	// authoritative field; we never parse it back out of the handle.
	handle := req.Handle
	if handle == "" {
		if req.Manager != "" {
			handle = req.Manager + "://" + req.Name
		} else {
			handle = req.Name
		}
	}
	cg := graph.ClusterGraph{
		ID: req.Name, Manager: graph.ManagerType(req.Manager), Handle: handle,
		Config:     req.Config,
		Subsystems: map[string]*graph.JGF{}, Descriptive: map[string]bool{},
	}
	if err := s.M.RegisterCluster(cg); err != nil {
		code := http.StatusInternalServerError
		if errors.Is(err, manager.ErrNotImplemented) {
			code = http.StatusNotImplemented
		}
		http.Error(w, err.Error(), code)
		return
	}
	secret := ""
	if ss, ok := s.ClusterAuth.(*secretStore); ok {
		secret = ss.issue(req.Name)
	}
	resp := RegisterResponse{Name: req.Name, Handle: handle, Secret: secret}
	if req.Discover {
		// best-effort: the cluster is registered regardless; report what we found
		// (or why we couldn't). Dispatch is by driver capability, not manager name.
		names, derr := s.M.DiscoverCluster(req.Name)
		if derr != nil {
			resp.DiscoverError = derr.Error()
		}
		resp.Discovered = names
	}
	w.WriteHeader(http.StatusCreated)
	writeJSON(w, resp)
}

func (s *Server) unregisterCluster(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	if err := s.ClusterAuth.AuthenticateClusterEdit(r, name); err != nil {
		http.Error(w, err.Error(), http.StatusUnauthorized)
		return
	}
	if !s.M.UnregisterCluster(name) {
		http.Error(w, "not found", http.StatusNotFound)
		return
	}
	if ss, ok := s.ClusterAuth.(*secretStore); ok {
		ss.forget(name)
	}
	w.WriteHeader(http.StatusNoContent)
}

// ---- reads ----

type ClusterInfo struct {
	Name     string `json:"name"`
	Manager  string `json:"manager"`
	Dispatch string `json:"dispatch"` // emulated | real | not-implemented
	Handle   string `json:"handle,omitempty"`
	Nodes    int    `json:"nodes"`
	// Subsystems maps each registered subsystem to the values it advertises,
	// read from the graphs the matcher actually traverses (e.g.
	// {"architecture": ["arm64"], "network": ["efa"]}). A `requires` section
	// matches these by type. There is no separate capability list: a parallel
	// flat set could drift from the graphs and match nothing.
	Subsystems map[string][]string `json:"subsystems,omitempty"`
}

func infoOf(cg graph.ClusterGraph) ClusterInfo {
	subs := map[string][]string{}
	for name, g := range cg.Subsystems {
		subs[name] = vocabulary.Values(g)
	}
	nodes := 0
	if g := cg.Containment(); g != nil {
		nodes = len(g.VerticesOfTypeExported("node"))
	}
	return ClusterInfo{Name: cg.ID, Manager: string(cg.Manager), Handle: cg.Handle, Nodes: nodes, Subsystems: subs}
}

// ManagerInfo reports a manager type and whether this server can dispatch to it
// for real (a backend driver is wired in) and/or emulate it.
type ManagerInfo struct {
	Manager  string `json:"manager"`
	Real     bool   `json:"real"`
	Emulated bool   `json:"emulated"`
}

func (s *Server) managers(w http.ResponseWriter, r *http.Request) {
	out := []ManagerInfo{}
	for _, ms := range s.M.SupportedManagers() {
		out = append(out, ManagerInfo{Manager: string(ms.Manager), Real: ms.Real, Emulated: ms.Emulated})
	}
	writeJSON(w, out)
}

func (s *Server) clusters(w http.ResponseWriter, r *http.Request) {
	out := []ClusterInfo{}
	for _, cg := range s.M.Clusters() {
		ci := infoOf(cg)
		ci.Dispatch = s.M.DispatchMode(cg)
		out = append(out, ci)
	}
	writeJSON(w, out)
}

func (s *Server) cluster(w http.ResponseWriter, r *http.Request) {
	cg, ok := s.M.Fleet.Get(r.PathValue("name"))
	if !ok {
		http.Error(w, "not found", http.StatusNotFound)
		return
	}
	ci := infoOf(cg)
	ci.Dispatch = s.M.DispatchMode(cg)
	writeJSON(w, ci)
}

// ---- subsystems (JGF only) ----

type SubsystemSpec struct {
	Descriptive bool       `json:"descriptive"`
	Graph       *graph.JGF `json:"graph"`
}

// subsystem returns one of a cluster's graphs whole: what `GET /v1/clusters`
// gives of it is only the set of its types, which loses that 12.1.0 is a
// version of gcc.
func (s *Server) subsystem(w http.ResponseWriter, r *http.Request) {
	cg, ok := s.M.Fleet.Get(r.PathValue("name"))
	if !ok {
		http.Error(w, "not found", http.StatusNotFound)
		return
	}
	sub := r.PathValue("sub")
	g := cg.Subsystems[sub]
	if g == nil {
		http.Error(w, "not found", http.StatusNotFound)
		return
	}
	writeJSON(w, SubsystemSpec{Descriptive: cg.IsDescriptive(sub), Graph: g})
}

// PreferencesSpec is how the owner of the account at a site wants work
// submitted and run there, as the site's agent passed it on.
type PreferencesSpec struct {
	Cluster string `json:"cluster"`
	Text    string `json:"text"`
}

func (s *Server) preferences(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	if s.Link == nil {
		http.Error(w, "not found", http.StatusNotFound)
		return
	}
	text, ok := s.Link.Preferences(name)
	if !ok {
		http.Error(w, "not found", http.StatusNotFound)
		return
	}
	writeJSON(w, PreferencesSpec{Cluster: name, Text: text})
}

func (s *Server) registerSubsystem(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	if err := s.ClusterAuth.AuthenticateClusterEdit(r, name); err != nil {
		http.Error(w, err.Error(), http.StatusUnauthorized)
		return
	}
	var spec SubsystemSpec
	if err := json.NewDecoder(r.Body).Decode(&spec); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if spec.Graph == nil {
		http.Error(w, "subsystem graph (JGF) is required", http.StatusBadRequest)
		return
	}
	sub := r.PathValue("sub")
	if err := s.M.RegisterSubsystem(name, sub, spec.Graph, spec.Descriptive); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	w.WriteHeader(http.StatusCreated)
	writeJSON(w, map[string]any{"cluster": name, "subsystem": sub, "descriptive": spec.Descriptive})
}

func (s *Server) unregisterSubsystem(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	if err := s.ClusterAuth.AuthenticateClusterEdit(r, name); err != nil {
		http.Error(w, err.Error(), http.StatusUnauthorized)
		return
	}
	if err := s.M.UnregisterSubsystem(name, r.PathValue("sub")); err != nil {
		http.Error(w, err.Error(), http.StatusNotFound)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// ---- jobs ----

func (s *Server) submit(w http.ResponseWriter, r *http.Request) {
	js, err := decodeJob(w, r)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if err := s.JobAuth.AuthenticateJob(r, js); err != nil {
		http.Error(w, err.Error(), http.StatusUnauthorized)
		return
	}
	id, err := s.M.Submit(js)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSON(w, map[string]string{"id": id})
}

func (s *Server) satisfy(w http.ResponseWriter, r *http.Request) {
	js, err := decodeJob(w, r)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if err := s.JobAuth.AuthenticateJob(r, js); err != nil {
		http.Error(w, err.Error(), http.StatusUnauthorized)
		return
	}
	// ?trace=1 returns the decision alongside the ranking: every cluster
	// considered, what each rejected one was missing, and the score in terms.
	// Default off so the existing shape is unchanged for existing callers.
	if r.URL.Query().Get("trace") != "" {
		ranked, tr := s.M.SatisfyWithTrace(js)
		writeJSON(w, SatisfyReceipt{Candidates: ranked, Trace: tr})
		return
	}
	// ?dispatchable=1 keeps only clusters the job could be sent to right now,
	// which is what a client needs to choose the site it signs a job for.
	if r.URL.Query().Get("dispatchable") != "" {
		writeJSON(w, s.M.SatisfyDispatchable(js))
		return
	}
	writeJSON(w, s.M.Satisfy(js))
}

// SatisfyReceipt is the ranked candidates and the record of how they were ranked.
type SatisfyReceipt struct {
	Candidates []matcher.Candidate `json:"candidates"`
	Trace      score.Trace         `json:"trace"`
}

// decodeJob reads a jobspec from a request body. A client that has a user key
// signs what it submits, whichever kind of server it is talking to. An open
// server checks no signatures, but it has to run the job that was signed: the
// envelope has none of a jobspec's fields, and decoding it as one would queue
// an empty job without a word.
func decodeJob(w http.ResponseWriter, r *http.Request) (jobspec.Jobspec, error) {
	var js jobspec.Jobspec
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBody))
	if err != nil {
		return js, errors.New("request body too large or unreadable")
	}
	var signed identity.SignedJobspec
	if json.Unmarshal(raw, &signed) == nil && len(signed.Payload) > 0 {
		var st identity.Statement
		if err := json.Unmarshal(signed.Payload, &st); err != nil || len(st.Jobspec) == 0 {
			return js, errors.New("signed jobspec is malformed")
		}
		raw = st.Jobspec
	}
	if err := json.Unmarshal(raw, &js); err != nil {
		return js, err
	}
	if len(js.Resources) == 0 && len(js.Tasks) == 0 {
		return js, errors.New("not a jobspec: no resources and no tasks")
	}
	return js, nil
}

func (s *Server) job(w http.ResponseWriter, r *http.Request) {
	j, ok := s.M.Queue.Get(r.PathValue("id"))
	if !ok {
		http.Error(w, "not found", http.StatusNotFound)
		return
	}
	writeJSON(w, s.view(j))
}

// jobs lists every job, or with ?workflow=LABEL the jobs of one workflow run.
func (s *Server) jobs(w http.ResponseWriter, r *http.Request) {
	all := s.M.Queue.All()
	if wf := r.URL.Query().Get("workflow"); wf != "" {
		kept := []queue.Job{}
		for _, j := range all {
			if j.Spec.Workflow() == wf {
				kept = append(kept, j)
			}
		}
		all = kept
	}
	views := make([]JobView, len(all))
	for i, j := range all {
		views[i] = s.view(j)
	}
	writeJSON(w, views)
}

// maxEventWait is the longest one request for events is held open.
const maxEventWait = 60 * time.Second

// events serves the event log to a reader that keeps a cursor:
//
//	GET /v1/events?after=N[&job=ID][&workflow=LABEL][&kind=job.][&limit=100][&wait=30]
//
// It answers with the events after N that the filter takes and the cursor
// for the next request. With wait (seconds, at most 60) and nothing to give,
// it holds the request until an event arrives, so a reader hears at once
// and asks seldom. after=-1 is "from now": only the cursor comes back.
func (s *Server) events(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	f := events.Filter{Job: q.Get("job"), Workflow: q.Get("workflow"), Kind: q.Get("kind")}
	limit, _ := strconv.Atoi(q.Get("limit"))
	if limit <= 0 || limit > 1000 {
		limit = 100
	}
	if q.Get("after") == "-1" {
		writeJSON(w, events.Page{Events: []events.Event{}, Next: s.Events.Head()})
		return
	}
	var after uint64
	if v := q.Get("after"); v != "" {
		n, err := strconv.ParseUint(v, 10, 64)
		if err != nil {
			http.Error(w, "after: want the number of the last event seen, or -1 for now", http.StatusBadRequest)
			return
		}
		after = n
	}
	wait := time.Duration(0)
	if n, err := strconv.Atoi(q.Get("wait")); err == nil && n > 0 {
		wait = min(time.Duration(n)*time.Second, maxEventWait)
	}
	var page events.Page
	var err error
	if wait > 0 {
		ctx, cancel := context.WithTimeout(r.Context(), wait)
		defer cancel()
		page, err = s.Events.Wait(ctx, after, f, limit)
	} else {
		page, err = s.Events.Read(after, f, limit)
	}
	if err != nil {
		http.Error(w, "the event log could not be read", http.StatusInternalServerError)
		return
	}
	writeJSON(w, page)
}

func (s *Server) log(w http.ResponseWriter, r *http.Request) {
	out, err := s.M.Logs(r.PathValue("id"))
	if err != nil {
		http.Error(w, err.Error(), http.StatusNotFound)
		return
	}
	w.Header().Set("Content-Type", "text/plain")
	_, _ = w.Write([]byte(out))
}

// ---- default auth ----

type allowAllJobs struct{}

func (allowAllJobs) AuthenticateJob(*http.Request, jobspec.Jobspec) error { return nil }

// secretStore is the default ClusterAuthenticator: register mints a per-cluster
// secret; edits must present it as `Authorization: Bearer <secret>`. In-memory
// only (not persisted across restarts) — a real deployment plugs in its own
// ClusterAuthenticator.
type secretStore struct {
	mu sync.Mutex
	m  map[string]string
}

func newSecretStore() *secretStore { return &secretStore{m: map[string]string{}} }

func (s *secretStore) issue(cluster string) string {
	b := make([]byte, 24)
	_, _ = rand.Read(b)
	secret := hex.EncodeToString(b)
	s.mu.Lock()
	s.m[cluster] = secret
	s.mu.Unlock()
	return secret
}

func (s *secretStore) forget(cluster string) {
	s.mu.Lock()
	delete(s.m, cluster)
	s.mu.Unlock()
}

func (s *secretStore) AuthenticateClusterEdit(r *http.Request, cluster string) error {
	s.mu.Lock()
	want, ok := s.m[cluster]
	s.mu.Unlock()
	if !ok {
		return fmt.Errorf("unknown cluster %q", cluster)
	}
	if subtle.ConstantTimeCompare([]byte(bearer(r)), []byte(want)) != 1 {
		return fmt.Errorf("invalid or missing cluster secret")
	}
	return nil
}

func bearer(r *http.Request) string {
	h := r.Header.Get("Authorization")
	if strings.HasPrefix(h, "Bearer ") {
		return strings.TrimSpace(h[len("Bearer "):])
	}
	return ""
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}

// RenderTable prints a flux-jobs-like table (handy from the demo / CLI).
func RenderTable(w io.Writer, jobs []queue.Job) {
	views := make([]JobView, len(jobs))
	for i, j := range jobs {
		views[i] = JobView{Job: j}
	}
	RenderJobs(w, views, time.Now())
}

// SiteAttempt is what the control plane knows of a job's current attempt at
// a site an agent answers for.
type SiteAttempt struct {
	Agent      string     `json:"agent"`
	Attempt    int        `json:"attempt"`
	Native     string     `json:"native,omitempty"` // the job's id in the site's own scheduler
	OfferedAt  *time.Time `json:"offered_at,omitempty"`
	AcceptedAt *time.Time `json:"accepted_at,omitempty"`
	// EstWaitS is the wait the site reported for a job like this when it
	// was offered, if it reported one. ExpectedStart is when the site's own
	// scheduler last said it would start this job, while it waits there; it
	// is absent where the scheduler has not said.
	EstWaitS      *int       `json:"est_wait_s,omitempty"`
	ExpectedStart *time.Time `json:"expected_start,omitempty"`
	// LearnedWaitS is what the control plane itself expected the job to
	// wait there when it was offered, from the jobs it had seen start
	// (absent when it had nothing to go on), and Ahead how many of our
	// jobs were at the site and not started then.
	LearnedWaitS *int   `json:"learned_wait_s,omitempty"`
	Ahead        int    `json:"ahead,omitempty"`
	Restarts     int    `json:"restarts,omitempty"`
	Cause        string `json:"cause,omitempty"`
}

// JobView is a job as the API gives it: the job, and its attempt at a site.
type JobView struct {
	queue.Job
	Site *SiteAttempt `json:",omitempty"`
}

func (s *Server) view(j queue.Job) JobView {
	v := JobView{Job: j}
	i := strings.LastIndex(j.RemoteHandle, "#")
	if s.Link == nil || i < 0 {
		return v
	}
	attempt, err := strconv.Atoi(j.RemoteHandle[i+1:])
	if err != nil {
		return v
	}
	w, ok := s.Link.Store.GetWork(j.RemoteHandle[:i], attempt)
	if !ok {
		return v
	}
	a := &SiteAttempt{Agent: w.Agent, Attempt: w.Attempt, Native: w.Native, EstWaitS: w.EstWaitS, LearnedWaitS: w.LearnedS, Ahead: w.Ahead, Restarts: w.Restarts, Cause: w.Cause,
		ExpectedStart: w.ExpectedStart}
	if !w.OfferedAt.IsZero() {
		t := w.OfferedAt
		a.OfferedAt = &t
	}
	if !w.AcceptedAt.IsZero() {
		t := w.AcceptedAt
		a.AcceptedAt = &t
	}
	v.Site = a
	return v
}

// RenderJobs is the table of jobs. ETA is for a job waiting at a site: the
// start time the site's own scheduler has planned for it, and "-" where the
// scheduler has not said.
func RenderJobs(w io.Writer, jobs []JobView, now time.Time) {
	tw := tabwriter.NewWriter(w, 0, 2, 2, ' ', 0)
	fmt.Fprintln(tw, "JOBID\tNAME\tSTATE\tCLUSTER\tETA\tHANDLE\tNOTE")
	for _, j := range jobs {
		eta := "-"
		if j.Site != nil && j.Site.ExpectedStart != nil && j.State == queue.Pending {
			if d := j.Site.ExpectedStart.Sub(now).Round(time.Second); d >= 0 {
				eta = "in " + short(d)
			} else {
				eta = "due " + short(-d) + " ago"
			}
		}
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\t%s\n",
			j.ID, j.Spec.Name(), j.State, dash(j.ClusterID), eta, dash(j.RemoteHandle), dash(j.Note))
	}
	_ = tw.Flush()
}

// short is a duration to the two largest units: 18m10s, 2h5m, 3d4h.
func short(d time.Duration) string {
	switch {
	case d < time.Hour:
		return d.Round(time.Second).String()
	case d < 24*time.Hour:
		d = d.Round(time.Minute)
		return fmt.Sprintf("%dh%dm", int(d.Hours()), int(d.Minutes())%60)
	}
	d = d.Round(time.Hour)
	return fmt.Sprintf("%dd%dh", int(d.Hours())/24, int(d.Hours())%24)
}

func dash(s string) string {
	if s == "" {
		return "-"
	}
	return s
}

// vocabulary derives the agent's allowed label set from the registered fleet:
// arch/network values present, gpu vendor only if heterogeneous, memory as
// contiguous quantile ranges over node sizes. Read-only.
func (s *Server) vocabulary(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, vocabulary.Derive(s.M.Clusters()))
}

// cancelJob stops one job and releases what it held.
func (s *Server) cancelJob(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if err := s.M.Cancel(id); err != nil {
		http.Error(w, err.Error(), http.StatusNotFound)
		return
	}
	writeJSON(w, map[string]string{"cancelled": id})
}

// cancelAll stops every job still in flight.
// RuleInfo is how the control plane chooses between the clusters a job
// could run on.
type RuleInfo struct {
	Scorer string `json:"scorer"`
	Waits  string `json:"waits"`
	// Hold is what decides which waiting jobs are let go to a site.
	Hold string `json:"hold,omitempty"`
	// Forgot is how many sites had what was learned of them dropped, in the
	// answer to a change that asked for it.
	Forgot *int `json:"forgot,omitempty"`
	// Move is when a job that has not started is taken back to be placed
	// again.
	Move string `json:"move,omitempty"`
	// History, in the answer to a change, is what was done to the estimate
	// of waits.
	History string `json:"history,omitempty"`
}

// RuleChange asks for another rule. What is left out keeps its default,
// not what is in force: a change says the whole rule.
type RuleChange struct {
	Scorer      string  `json:"scorer"`
	WaitValue   float64 `json:"wait_value,omitempty"`
	WaitFrom    string  `json:"wait_from,omitempty"`
	UnknownWait string  `json:"unknown_wait,omitempty"`
	Explore     float64 `json:"explore,omitempty"`
	// Forget also drops what was learned of every site from work sent
	// there (waits and trust), so the new rule starts as the first did.
	Forget bool `json:"forget,omitempty"`
	// History says what the control plane's estimate of waits (wait_from
	// mixed and its parts) starts the rule knowing. It is learned from the
	// event log and from nothing else, so this is a choice of events:
	// "none" for nothing, "all" for the whole log, or "FROM..TO" for the
	// events so numbered, taken as if the last of them had just happened.
	// The last is for an experiment: every arm given the same stretch
	// starts from the same history. Left out, the estimate stays as it is,
	// or with Forget becomes "none".
	History string `json:"history,omitempty"`
	// MoveAfter and Patience say when a job a site has taken and not
	// started is asked back to be placed again (manager.MovePolicy), as
	// durations such as 3m. Like the rest of the rule, left out they are
	// off: a job stays where it is placed.
	MoveAfter string `json:"move_after,omitempty"`
	Patience  string `json:"patience,omitempty"`
	// Hold changes what decides which waiting jobs are let go (hold.Names).
	// It answers another question than the rule does, so unlike the rest,
	// left out it stays as it is.
	Hold string `json:"hold,omitempty"`
}

// historyOf reads a History: whether anything is to be done, and the events.
func historyOf(h string) (act bool, from, to uint64, err error) {
	switch h {
	case "":
		return false, 0, 0, nil
	case "none":
		return true, 1, 0, errNoHistory
	case "all":
		return true, 0, 0, nil
	}
	a, b, ok := strings.Cut(h, "..")
	if ok {
		from, err = strconv.ParseUint(a, 10, 64)
		if err == nil {
			to, err = strconv.ParseUint(b, 10, 64)
		}
	}
	if !ok || err != nil || from == 0 || to < from {
		return false, 0, 0, fmt.Errorf("history %q (want none, all, or FROM..TO: two event numbers, as `fluxq events` gives them)", h)
	}
	return true, from, to, nil
}

// errNoHistory marks the history that is nothing; it is not a failure.
var errNoHistory = errors.New("none")

func (s *Server) ruleInfo() RuleInfo {
	sc, w := s.M.Rule()
	return RuleInfo{Scorer: sc.Name(), Waits: w.String(), Hold: s.M.HoldName(), Move: s.M.MoveRule().String()}
}

func (s *Server) rule(w http.ResponseWriter, _ *http.Request) { writeJSON(w, s.ruleInfo()) }

func (s *Server) setRule(w http.ResponseWriter, r *http.Request) {
	var c RuleChange
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4<<10)).Decode(&c); err != nil {
		http.Error(w, "the rule: "+err.Error(), http.StatusBadRequest)
		return
	}
	sc, err := score.Named(c.Scorer, c.WaitValue)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	waits, err := manager.ParseWaits(c.WaitFrom, c.UnknownWait, c.Explore)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	move, err := manager.ParseMove(c.MoveAfter, c.Patience)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	history := c.History
	if history == "" && c.Forget {
		history = "none"
	}
	relearn, from, to, err := historyOf(history)
	if err != nil && err != errNoHistory {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	none := err == errNoHistory
	if relearn && (s.M.Estimator == nil || s.Events == nil) {
		if c.History != "" {
			http.Error(w, "history: this control plane keeps no estimate of waits", http.StatusBadRequest)
			return
		}
		relearn = false
	}
	// Everything asked for is checked before anything is changed.
	var newHold hold.Hold
	if c.Hold != "" {
		if newHold, err = hold.Named(c.Hold); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
	}
	var forgot *int
	if c.Forget {
		if s.Link == nil {
			closeHold(newHold)
			http.Error(w, "nothing is learned of sites here: this control plane has no site agents", http.StatusBadRequest)
			return
		}
		n, err := s.Link.Forget()
		if err != nil {
			closeHold(newHold)
			http.Error(w, "forget: "+err.Error(), http.StatusInternalServerError)
			return
		}
		forgot = &n
	}
	learned := ""
	if relearn {
		switch {
		case none:
			s.M.Estimator.Reset()
			learned = "the estimate of waits starts from nothing"
		default:
			asOf := time.Time{}
			if to != 0 {
				asOf = time.Now().UTC() // one stretch, as fresh to this rule as to any other given it
			}
			n, err := s.Events.Relearn(s.M.Estimator, from, to, asOf)
			if err != nil {
				closeHold(newHold)
				http.Error(w, "history: "+err.Error(), http.StatusInternalServerError)
				return
			}
			learned = fmt.Sprintf("the estimate of waits was learned again from %d events of the log (%s)", n, history)
		}
	}
	s.M.SetRule(sc, waits)
	s.M.SetMove(move)
	if newHold != nil {
		closeHold(s.M.SetHold(newHold))
	}
	info := s.ruleInfo()
	info.Forgot = forgot
	info.History = learned
	writeJSON(w, info)
}

// closeHold lets go of a hold that is no longer used, where it holds a
// connection (one served elsewhere).
func closeHold(h hold.Hold) {
	if c, ok := h.(io.Closer); ok {
		_ = c.Close()
	}
}

func (s *Server) cancelAll(w http.ResponseWriter, r *http.Request) {
	ids := s.M.CancelAll()
	if ids == nil {
		ids = []string{}
	}
	writeJSON(w, map[string]any{"cancelled": ids, "count": len(ids)})
}
