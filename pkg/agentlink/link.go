// Package agentlink is the control plane's half of the site-agent protocol:
// who is enrolled, what has been offered to whom, and what each agent last
// said. It never opens a connection. Agents pull (Sync), hand over their
// reports, and take away whatever is waiting for them.
//
// A Link assumes it is the only writer of its Store: one control plane
// process. Every change is made under one lock, which is what makes spending
// an enrollment token and numbering the outbox atomic.
package agentlink

import (
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/converged-computing/fluxq/pkg/waitmodel"
	"log"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/converged-computing/fluxq/pkg/graph"
	"github.com/converged-computing/fluxq/pkg/identity"
	"github.com/converged-computing/fluxq/pkg/jobspec"
	"github.com/converged-computing/fluxq/pkg/matcher"
	"github.com/converged-computing/fluxq/pkg/protocol"
	"github.com/converged-computing/fluxq/pkg/queue"
)

// Config tunes timing. The zero value is usable.
type Config struct {
	HeartbeatInterval time.Duration // what agents are told to use (default 15s)
	// OfferTTL is how long an offer waits for an answer before it counts as a
	// rejection (default 4 heartbeats).
	OfferTTL time.Duration
	// StaleAfter: with no sync for this long the cluster is offline: its
	// resources are assumed gone and nothing new is placed on it until the
	// agent is heard from again (default 3 heartbeats).
	StaleAfter time.Duration
	// LostAfter: with no sync for this long, work the agent held is declared
	// lost and replanned (default 8 heartbeats).
	LostAfter time.Duration
	// TrustWindow is how many of the jobs a site last took are remembered,
	// and TrustHalfLife how fast each of them stops counting (see Trust).
	// Defaults: 12 jobs, 30 minutes. A negative TrustHalfLife keeps no
	// record, and sites are then ranked on what they say alone.
	TrustWindow   int
	TrustHalfLife time.Duration
	// LearnHalfLife is how fast what we have learned of a site's wait stops
	// counting (waitmodel). Default two hours.
	LearnHalfLife time.Duration
	// TrustFloor: a site where a job is less likely than this to start is
	// held, and sent nothing but an occasional job to find out whether it
	// has recovered. Default 0.25; negative never holds a site.
	TrustFloor float64
}

func (c Config) withDefaults() Config {
	if c.HeartbeatInterval <= 0 {
		c.HeartbeatInterval = 15 * time.Second
	}
	if c.OfferTTL <= 0 {
		c.OfferTTL = 4 * c.HeartbeatInterval
	}
	if c.StaleAfter <= 0 {
		c.StaleAfter = 3 * c.HeartbeatInterval
	}
	if c.LostAfter <= 0 {
		c.LostAfter = 8 * c.HeartbeatInterval
	}
	if c.TrustHalfLife == 0 {
		c.TrustHalfLife = DefaultTrustHalfLife
	}
	if c.LearnHalfLife <= 0 {
		c.LearnHalfLife = waitmodel.DefaultHalfLife
	}
	if c.TrustFloor == 0 {
		c.TrustFloor = DefaultTrustFloor
	}
	if c.TrustWindow <= 0 {
		c.TrustWindow = DefaultTrustWindow
	}
	c.TrustWindow = min(c.TrustWindow, maxTrustWindow)
	if c.LostAfter < c.StaleAfter {
		c.LostAfter = c.StaleAfter // work is never given up on while new work is still being sent
	}
	return c
}

// Hooks connect the link to the fleet without importing the manager.
type Hooks struct {
	// ClusterExists reports a cluster name already taken in the fleet.
	ClusterExists func(name string) bool
	// AddCluster puts a (still empty) agent cluster in the fleet.
	AddCluster func(a Agent) error
	// RemoveCluster takes it out again (revocation).
	RemoveCluster func(cluster string)
	// SetSlice replaces the cluster's containment graph from a heartbeat.
	SetSlice func(a Agent, g *graph.JGF) error
	// AddAllocation puts an allocation the agent holds in the fleet, as an
	// owned cluster of its own with these resources. RemoveCluster takes it
	// out when it ends.
	AddAllocation func(a Agent, cluster, alloc string, g *graph.JGF) error
	// SetSubsystem replaces one of the graphs a site describes itself with
	// (software, network, ...), which jobs are matched against and never
	// allocated from. DropSubsystem takes one out that the site no longer
	// reports.
	SetSubsystem  func(a Agent, name string, g *graph.JGF) error
	DropSubsystem func(a Agent, name string)
}

// allocation is one an agent reports, as the fleet cluster it became.
type allocation struct {
	Agent     string
	Site      string // the agent's own cluster
	Name      string // the allocation's name at the site
	Cluster   string // its name in the fleet
	Native    string
	State     string
	Hash      string // of the graph the fleet holds; empty until it is in the fleet
	ExpiresAt time.Time
}

type Link struct {
	Store  Store
	Hooks  Hooks
	Logger *log.Logger
	Now    func() time.Time
	// OnRecord, when set, is given every line of the audit trail as it is
	// written (the control plane's event log). It is called with the link
	// locked and must not call back into it.
	OnRecord func(Record)

	cfg Config

	// up is when this control plane first looked at the clock: the start
	// of the time it has been there to hear agents (see silent).
	upOnce sync.Once
	up     time.Time

	mu    sync.Mutex
	slice map[string]string // agent id -> hash of the graph the fleet holds
	// subs is the same for the subsystems a site describes itself with:
	// agent id -> subsystem name -> hash. Rebuilt from heartbeats after a
	// restart, like slice.
	subs map[string]map[string]string
	// prefs is what each site's owner has written about how to submit and
	// run work there: agent id -> the text and its hash. Like subs it is
	// rebuilt from heartbeats after a restart.
	prefs map[string]preferences
	// allocs is every allocation agents currently report, by fleet cluster
	// name. Like slice it is rebuilt from heartbeats after a restart;
	// heard marks the agents that have reported since then.
	allocs map[string]*allocation
	heard  map[string]bool
	wake   map[string]chan struct{} // agent id -> closed when something is queued
	// open is the work each agent's site has taken or been offered and has
	// not started, with when (see late). Memory only.
	open map[string]map[workKey]openJob
	// joins is the sites waiting for the owner's approval, by key id (join.go).
	joins map[string]*Join
	// expected is the names the owner approved before anyone asked (join.go).
	expected map[string]expectation
}

func New(store Store, cfg Config) *Link {
	return &Link{Store: store, cfg: cfg.withDefaults(),
		slice: map[string]string{}, subs: map[string]map[string]string{}, prefs: map[string]preferences{}, wake: map[string]chan struct{}{},
		allocs: map[string]*allocation{}, heard: map[string]bool{}, open: map[string]map[workKey]openJob{}}
}

func (l *Link) Config() Config { return l.cfg }

// putWork stores a work record and keeps the list of what is out at each
// site in step with it. l.mu is held.
func (l *Link) putWork(w Work) error {
	if a, ok := l.Store.GetAgent(w.Agent); ok {
		l.track(w, a.Cluster)
	}
	return l.Store.PutWork(w)
}

func (l *Link) now() time.Time {
	t := time.Now()
	if l.Now != nil {
		t = l.Now()
	}
	l.upOnce.Do(func() { l.up = t })
	return t
}

// silent is how long an agent has gone unheard while this control plane was
// there to hear it. Time the control plane itself was down is not the
// site's silence: after a restart every agent's last word is old, and the
// jobs they hold are not lost for that.
func (l *Link) silent(a Agent, now time.Time) time.Duration {
	since := a.LastSeen
	if l.up.After(since) {
		since = l.up
	}
	return now.Sub(since)
}

func (l *Link) audit(r Record) {
	r.At = l.now().UTC()
	if r.Cluster == "" && r.Agent != "" {
		if a, ok := l.Store.GetAgent(r.Agent); ok {
			r.Cluster = a.Cluster
		}
	}
	_ = l.Store.Audit(r)
	if l.OnRecord != nil {
		l.OnRecord(r)
	}
	if l.Logger != nil {
		line := "agent-link " + r.Kind
		if r.Agent != "" {
			line += " agent=" + r.Agent
		}
		if r.Work != "" {
			line += fmt.Sprintf(" work=%s#%d", r.Work, r.Attempt)
		}
		l.Logger.Println(line, r.Detail)
	}
}

// Restore puts every enrolled agent's cluster back in the fleet after a
// restart. The graphs come back with each agent's next heartbeat: the link
// forgets the slice hashes, so every agent is asked to send its graph again.
func (l *Link) Restore() error {
	for _, a := range l.Store.Agents() {
		if a.Revoked || l.Hooks.AddCluster == nil {
			continue
		}
		if err := l.Hooks.AddCluster(a); err != nil {
			return fmt.Errorf("restore agent cluster %s: %w", a.Cluster, err)
		}
	}
	return nil
}

// ---- enrollment ----

var clusterName = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,62}$`)

// EnrollRequest is the owner's invitation for one agent.
type EnrollRequest struct {
	Cluster string        `json:"cluster"`
	Manager string        `json:"manager"`
	Owned   bool          `json:"owned"`
	Scopes  []string      `json:"scopes,omitempty"`
	TTL     time.Duration `json:"ttl,omitempty"`
}

// Enroll mints a single-use secret bound to one cluster name. principal is the
// key id of the owner who asked.
func (l *Link) Enroll(req EnrollRequest, principal string) (secret string, expires time.Time, err error) {
	if !clusterName.MatchString(req.Cluster) {
		return "", time.Time{}, errors.New("cluster name must be lowercase letters, digits, '.', '_' or '-'")
	}
	if req.Manager == "" {
		return "", time.Time{}, errors.New("manager is required")
	}
	if len(req.Scopes) == 0 {
		req.Scopes = []string{protocol.ScopeReport, protocol.ScopeAcceptWork}
	}
	for _, s := range req.Scopes {
		switch s {
		case protocol.ScopeReport, protocol.ScopeAcceptWork, protocol.ScopeAllocate, protocol.ScopeProvision:
		default:
			return "", time.Time{}, fmt.Errorf("unknown scope %q", s)
		}
	}
	if req.TTL <= 0 || req.TTL > 24*time.Hour {
		req.TTL = 15 * time.Minute
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if err := l.nameFree(req.Cluster); err != nil {
		return "", time.Time{}, err
	}
	now := l.now()
	secret = identity.RandomToken(32)
	e := Enrollment{TokenHash: identity.HashToken(secret), Cluster: req.Cluster, Manager: req.Manager,
		Owned: req.Owned, Scopes: req.Scopes, Principal: principal,
		CreatedAt: now.UTC(), ExpiresAt: now.Add(req.TTL).UTC()}
	if err := l.Store.PutEnrollment(e); err != nil {
		return "", time.Time{}, err
	}
	l.audit(Record{Kind: "enroll", Detail: fmt.Sprintf("cluster=%s manager=%s owned=%v by=%s", e.Cluster, e.Manager, e.Owned, principal)})
	return secret, e.ExpiresAt, nil
}

// nameFree refuses a cluster name that is in use. A name is an identity: if a
// second registration could take it over, whoever registered last would
// receive the first one's work.
func (l *Link) nameFree(name string) error {
	for _, a := range l.Store.Agents() {
		if a.Cluster == name && !a.Revoked {
			return fmt.Errorf("cluster %q already has an agent (%s); revoke it first", name, a.ID)
		}
	}
	// An allocation an agent reports is a cluster too, even before it has
	// resources. If a new agent could take its name, the two would be one
	// entry in the routing table and the first agent would get the work.
	if al := l.allocs[name]; al != nil {
		return fmt.Errorf("cluster %q is an allocation reported by agent %s; pick another name", name, al.Agent)
	}
	if l.Hooks.ClusterExists != nil && l.Hooks.ClusterExists(name) {
		return fmt.Errorf("cluster %q is already registered", name)
	}
	return nil
}

// ErrEnrollment is the one answer to every bad token, so a caller cannot learn
// whether a token was wrong, spent or expired.
var ErrEnrollment = errors.New("enrollment token is not valid")

// TokenLive reports whether a token could still be spent. It changes nothing
// and records nothing, so it is safe to ask for a caller nobody has
// identified yet.
func (l *Link) TokenLive(token string) bool {
	if token == "" {
		return false
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	e, ok := l.Store.GetEnrollment(identity.HashToken(token))
	return ok && e.SpentAt == nil && !l.now().After(e.ExpiresAt)
}

// Register spends an enrollment token and creates the agent. The caller must
// already have checked that the request was signed by pub.
func (l *Link) Register(req protocol.RegisterRequest, pub ed25519.PublicKey) (protocol.RegisterResponse, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now()
	e, ok := l.Store.GetEnrollment(identity.HashToken(req.Token))
	if !ok || e.SpentAt != nil || now.After(e.ExpiresAt) {
		// Not audited: anyone can send a made-up token, and one row per
		// guess would let a stranger fill the audit trail.
		return protocol.RegisterResponse{}, ErrEnrollment
	}
	if err := l.nameFree(e.Cluster); err != nil {
		return protocol.RegisterResponse{}, err
	}
	if e.Manager == protocol.ManagerAuto {
		// The owner left the scheduler to the agent. Nothing is spent if it
		// found none: the same token works once the site is sorted out.
		found := clean(req.Manager, 64)
		if found == "" || found == protocol.ManagerAuto {
			return protocol.RegisterResponse{}, errors.New("the enrollment leaves the scheduler to the agent, and the agent named none")
		}
		e.Manager = found
	}
	// Spend first: a token that half-worked must not work again.
	spent := now.UTC()
	e.SpentAt = &spent
	if err := l.Store.PutEnrollment(e); err != nil {
		return protocol.RegisterResponse{}, err
	}
	a, resp, err := l.admit(e, req.AgentVersion, req.Capabilities, pub)
	if err != nil {
		return protocol.RegisterResponse{}, err
	}
	l.audit(Record{Kind: "register", Agent: a.ID, Detail: fmt.Sprintf("cluster=%s key=%s", a.Cluster, identity.KeyID(pub))})
	return resp, nil
}

// admit creates the agent an enrollment or an approved request describes, and
// what it is told. The link is locked.
func (l *Link) admit(e Enrollment, version string, capabilities []string, pub ed25519.PublicKey) (Agent, protocol.RegisterResponse, error) {
	if err := l.nameFree(e.Cluster); err != nil {
		return Agent{}, protocol.RegisterResponse{}, err
	}
	now := l.now()
	a := Agent{ID: "agt_" + identity.RandomToken(9), Cluster: e.Cluster, Manager: e.Manager, Owned: e.Owned,
		PublicKey: identity.EncodePublic(pub), Scopes: e.Scopes, Principal: e.Principal,
		Version: clean(version, maxNativeLen), Capabilities: cleanAll(capabilities),
		RegisteredAt: now.UTC(), LastSeen: now.UTC()}
	if l.Hooks.AddCluster != nil {
		if err := l.Hooks.AddCluster(a); err != nil {
			return a, protocol.RegisterResponse{}, fmt.Errorf("add cluster: %w", err)
		}
	}
	if err := l.Store.PutAgent(a); err != nil {
		return a, protocol.RegisterResponse{}, err
	}
	return a, protocol.RegisterResponse{Agent: a.ID, Cluster: a.Cluster, Manager: a.Manager, Scopes: a.Scopes,
		HeartbeatIntervalS: int(l.cfg.HeartbeatInterval / time.Second)}, nil
}

func cleanAll(in []string) []string {
	if len(in) > 32 {
		in = in[:32]
	}
	out := make([]string, 0, len(in))
	for _, s := range in {
		out = append(out, clean(s, maxNativeLen))
	}
	return out
}

// AgentKey returns the key a live agent signs with.
func (l *Link) AgentKey(id string) (ed25519.PublicKey, bool) {
	a, ok := l.Store.GetAgent(id)
	if !ok || a.Revoked {
		return nil, false
	}
	pub, err := identity.ParsePublic(a.PublicKey)
	return pub, err == nil
}

// Revoke cuts an agent off: its key stops verifying, its cluster leaves the
// fleet, and work it held is reported lost on the next status check.
func (l *Link) Revoke(id string) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	a, ok := l.Store.GetAgent(id)
	if !ok {
		return fmt.Errorf("agent %q not found", id)
	}
	if a.Revoked {
		return nil
	}
	a.Revoked = true
	if err := l.Store.PutAgent(a); err != nil {
		return err
	}
	if l.Hooks.RemoveCluster != nil {
		l.Hooks.RemoveCluster(a.Cluster)
	}
	l.dropAllocations(a, nil)
	delete(l.slice, id)
	delete(l.subs, id)
	delete(l.prefs, id)
	l.audit(Record{Kind: "revoke", Agent: id, Detail: "cluster=" + a.Cluster})
	return nil
}

func (l *Link) Agents() []Agent { return l.Store.Agents() }

// agentFor finds the live agent serving a cluster.
func (l *Link) agentFor(cluster string) (Agent, bool) {
	for _, a := range l.Store.Agents() {
		if a.Cluster == cluster && !a.Revoked {
			return a, true
		}
	}
	return Agent{}, false
}

// route finds who takes work for a cluster and where at the site it goes:
// the agent's shared queue, or an allocation the agent holds. l.mu is held.
func (l *Link) route(cluster string) (a Agent, target string, al *allocation, ok bool) {
	if al = l.allocs[cluster]; al != nil {
		a, ok = l.Store.GetAgent(al.Agent)
		return a, al.Name, al, ok && !a.Revoked
	}
	a, ok = l.agentFor(cluster)
	return a, protocol.TargetShared, nil, ok
}

// Bounds on what an agent may say about its queue and its price. A price
// outside them is treated as not said.
const (
	maxWaitS     = 30 * 24 * 3600
	maxWaitNodes = 1 << 24
	maxPrice     = 1e9
)

// Price is what the site last said one of its nodes costs for an hour. It is
// unknown for a cluster with no agent and for a site that has not said. An
// allocation the agent holds is already paid for: sending a job into it
// costs nothing more.
func (l *Link) Price(cluster string) (perNodeHour float64, known bool) {
	l.mu.Lock()
	a, _, al, ok := l.route(cluster)
	l.mu.Unlock()
	switch {
	case !ok:
		return 0, false
	case al != nil:
		return 0, true
	case a.Price == nil:
		return 0, false
	}
	return *a.Price, true
}

// Wait is how long the site last said a job of this many nodes would wait in
// its queue, in seconds. It is the site's own estimate (see siteagent's
// EstimateWait): the estimate for the smallest job size it reported that is
// at least this large. It is unknown for a cluster with no agent, for an
// allocation (which the control plane accounts for exactly), and for a site
// that reported no estimate.
func (l *Link) Wait(cluster string, nodes int) (seconds int, known bool) {
	return l.WaitAsk(cluster, Ask{Nodes: nodes})
}

// Ask is what a wait is estimated for: the job's size, the queue it names
// (if any) and its time limit in seconds (zero for none). A short job in a
// site's backfilling queue waits less than a long one of the same size.
type Ask struct {
	Nodes  int
	Queue  string
	LimitS int
}

// AskOf is the Ask of a jobspec.
func AskOf(js jobspec.Jobspec) Ask {
	return Ask{Nodes: js.Nodes(), Queue: js.Queue(), LimitS: int(js.Duration() / time.Second)}
}

// WaitAsk is Wait for a job whose queue and time limit are known.
func (l *Link) WaitAsk(cluster string, ask Ask) (seconds int, known bool) {
	l.mu.Lock()
	a, _, al, ok := l.route(cluster)
	l.mu.Unlock()
	if !ok || al != nil {
		return 0, false
	}
	return waitOf(a, ask)
}

// QueueWaits is WaitAsk for each queue the site's policy lets work into, in
// the site's order (a job that names no queue goes to the first). Nothing
// where the site lists no queues, or for an allocation, which has none.
func (l *Link) QueueWaits(cluster string, ask Ask) []matcher.QueueWait {
	l.mu.Lock()
	a, _, al, ok := l.route(cluster)
	l.mu.Unlock()
	if !ok || al != nil {
		return nil
	}
	var out []matcher.QueueWait
	for _, q := range a.Limits.QoS {
		w := matcher.QueueWait{Queue: q}
		ask.Queue = q
		if s, known := waitOf(a, ask); known {
			w.EstWaitS = &s
		}
		out = append(out, w)
	}
	return out
}

// waitOf reads a wait for a job of this many nodes out of what an agent last
// reported.
func waitOf(a Agent, ask Ask) (seconds int, known bool) {
	return protocol.WaitFor(a.ETABuckets, ask.Nodes, ask.Queue, ask.LimitS)
}

// Placeable reports whether new work may be put on a cluster right now. A
// cluster that is not agent-managed is always placeable as far as the link
// knows.
func (l *Link) Placeable(cluster string) (bool, string) {
	l.mu.Lock()
	a, _, al, ok := l.route(cluster)
	_, haveSlice := l.slice[a.ID]
	var held reading
	if ok && al == nil && l.trustOn() {
		held = l.read(a)
	}
	l.mu.Unlock()
	if !ok {
		return true, ""
	}
	if al != nil {
		haveSlice = al.Hash != ""
		if !l.now().Before(al.ExpiresAt) {
			return false, "allocation has ended"
		}
	}
	if !haveSlice {
		return false, "no resource report from its agent yet"
	}
	if silent := l.now().Sub(a.LastSeen); silent > l.cfg.StaleAfter {
		return false, fmt.Sprintf("offline: no heartbeat for %s", silent.Round(time.Second))
	}
	if !a.HasScope(protocol.ScopeAcceptWork) {
		return false, "agent is not allowed to accept work"
	}
	if a.Paused {
		return false, "paused at the site (`fluxq agent resume` there to take work again)"
	}
	if held.Held {
		return false, fmt.Sprintf("held: it has not been starting the work it takes (%d in a row); one job is tried there again at %s",
			held.Streak, held.NextTry.UTC().Format(time.RFC3339))
	}
	return true, ""
}

// allocMargin is kept free at the end of an allocation: a job must be able to
// start (one pull away) and finish before the site takes the nodes back.
const allocMargin = time.Minute

// CanRun reports whether a job of this length may be put on a cluster. Only an
// allocation has an answer: it ends, and a job that would outlive it is not
// started there. duration <= 0 is a job that did not say.
func (l *Link) CanRun(cluster string, duration time.Duration) (bool, string) {
	l.mu.Lock()
	al := l.allocs[cluster]
	var ends time.Time
	if al != nil {
		ends = al.ExpiresAt
	}
	l.mu.Unlock()
	if al == nil {
		return true, ""
	}
	left := ends.Sub(l.now())
	switch {
	case duration <= 0:
		return false, "the job sets no duration, and the allocation ends in " + left.Round(time.Second).String()
	case duration+allocMargin > left:
		return false, fmt.Sprintf("the allocation ends in %s; the job needs %s", left.Round(time.Second), duration)
	}
	return true, ""
}

// Allocations lists what an agent currently reports, by name.
func (l *Link) Allocations(agentID string) []protocol.Owned {
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []protocol.Owned
	for _, al := range l.allocs {
		if al.Agent == agentID {
			out = append(out, protocol.Owned{Alloc: al.Name, Native: al.Native, State: al.State, ExpiresAt: al.ExpiresAt, Hash: al.Hash})
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Alloc < out[j].Alloc })
	return out
}

// applyOwned brings the fleet in line with the allocations in a heartbeat. The
// heartbeat is the whole list: an allocation in the fleet that is not in it
// has ended. l.mu is held.
func (l *Link) applyOwned(a *Agent, owned []protocol.Owned) error {
	l.heard[a.ID] = true
	if !a.HasScope(protocol.ScopeAllocate) {
		if len(owned) > 0 && len(l.allocsOf(a.ID)) == 0 {
			l.audit(Record{Kind: "allocation-refused", Agent: a.ID, Detail: "agent was not enrolled with the allocate scope"})
		}
		return nil
	}
	if len(owned) > maxAllocations {
		return fmt.Errorf("heartbeat: %d allocations reported, at most %d are tracked per agent", len(owned), maxAllocations)
	}
	listed := map[string]bool{}
	for _, o := range owned {
		if !clusterName.MatchString(o.Alloc) || strings.Contains(o.Alloc, ".") {
			return fmt.Errorf("heartbeat: allocation name %q is not valid", o.Alloc)
		}
		name := protocol.AllocCluster(a.Cluster, o.Alloc)
		listed[name] = true
		al := l.allocs[name]
		if al == nil {
			if l.Hooks.ClusterExists != nil && l.Hooks.ClusterExists(name) {
				l.audit(Record{Kind: "allocation-refused", Agent: a.ID, Detail: "cluster name " + name + " is taken"})
				delete(listed, name)
				continue
			}
			al = &allocation{Agent: a.ID, Site: a.Cluster, Name: o.Alloc, Cluster: name}
			l.allocs[name] = al
			l.audit(Record{Kind: "allocation", Agent: a.ID, Detail: fmt.Sprintf("cluster=%s native=%s state=%s", name, clean(o.Native, maxNativeLen), clean(o.State, maxNativeLen))})
		}
		if al.Agent != a.ID {
			return fmt.Errorf("heartbeat: allocation %q belongs to another agent", name)
		}
		al.Native, al.State, al.ExpiresAt = clean(o.Native, maxNativeLen), clean(o.State, maxNativeLen), o.ExpiresAt.UTC()
		if o.State != protocol.AllocActive || len(o.Graph) == 0 {
			continue
		}
		sum := sha256.Sum256(o.Graph)
		hash := hex.EncodeToString(sum[:])
		if o.Hash != hash {
			return fmt.Errorf("heartbeat: allocation %q: hash does not match its graph", o.Alloc)
		}
		if al.Hash == hash {
			continue
		}
		var g graph.JGF
		if err := json.Unmarshal(o.Graph, &g); err != nil {
			return fmt.Errorf("heartbeat: allocation %q graph: %w", o.Alloc, err)
		}
		if err := safeGraph(&g); err != nil {
			return fmt.Errorf("heartbeat: allocation %q graph: %w", o.Alloc, err)
		}
		if l.Hooks.AddAllocation != nil {
			if err := l.Hooks.AddAllocation(*a, name, o.Alloc, &g); err != nil {
				return fmt.Errorf("heartbeat: allocation %q: %w", o.Alloc, err)
			}
		}
		al.Hash = hash
		l.audit(Record{Kind: "allocation-active", Agent: a.ID, Detail: fmt.Sprintf("cluster=%s vertices=%d until=%s", name, len(g.Graph.Nodes), al.ExpiresAt.Format(time.RFC3339))})
	}
	l.dropAllocations(*a, listed)
	return nil
}

// applySubsystems brings the fleet in line with the subsystems in a
// heartbeat: the graphs a site describes itself with beyond its resources.
// The heartbeat is the whole list, so one the fleet holds that is not in it
// is dropped. A graph is checked like a slice (its hash, its text) and is
// bounded in size and number, since a site that has been taken over chooses
// what is in it. The list is checked whole before any of it is applied: a
// heartbeat that is refused changes nothing. l.mu is held.
func (l *Link) applySubsystems(a *Agent, subs []protocol.Subsystem) error {
	if len(subs) > maxSubsystems {
		return fmt.Errorf("heartbeat: %d subsystems reported, at most %d are kept per agent", len(subs), maxSubsystems)
	}
	type change struct {
		name, hash string
		g          *graph.JGF
	}
	var changes []change
	held := l.subs[a.ID]
	listed := map[string]bool{}
	for _, s := range subs {
		if !clusterName.MatchString(s.Name) || s.Name == graph.ContainmentSubsystem {
			return fmt.Errorf("heartbeat: subsystem name %q is not valid", clean(s.Name, maxNativeLen))
		}
		if listed[s.Name] {
			return fmt.Errorf("heartbeat: subsystem %q is listed twice", s.Name)
		}
		listed[s.Name] = true
		if len(s.Graph) == 0 {
			// Only the hash: the site believes we hold it. If we do not (we
			// started again), it stays out of the reply and comes whole
			// with the next heartbeat.
			continue
		}
		if len(s.Graph) > maxSubsystemBytes {
			return fmt.Errorf("heartbeat: subsystem %q is %d bytes (limit %d)", s.Name, len(s.Graph), maxSubsystemBytes)
		}
		sum := sha256.Sum256(s.Graph)
		hash := hex.EncodeToString(sum[:])
		if s.Hash != hash {
			return fmt.Errorf("heartbeat: subsystem %q: hash does not match its graph", s.Name)
		}
		if held[s.Name] == hash {
			continue
		}
		var g graph.JGF
		if err := json.Unmarshal(s.Graph, &g); err != nil {
			return fmt.Errorf("heartbeat: subsystem %q graph: %w", s.Name, err)
		}
		if len(g.Graph.Nodes) == 0 {
			return fmt.Errorf("heartbeat: subsystem %q graph has no vertices", s.Name)
		}
		if err := safeGraph(&g); err != nil {
			return fmt.Errorf("heartbeat: subsystem %q graph: %w", s.Name, err)
		}
		changes = append(changes, change{s.Name, hash, &g})
	}
	for _, c := range changes {
		if l.Hooks.SetSubsystem != nil {
			if err := l.Hooks.SetSubsystem(*a, c.name, c.g); err != nil {
				return fmt.Errorf("heartbeat: subsystem %q: %w", c.name, err)
			}
		}
		if held == nil {
			held = map[string]string{}
			l.subs[a.ID] = held
		}
		held[c.name] = c.hash
		l.audit(Record{Kind: "subsystem", Agent: a.ID, Detail: fmt.Sprintf("cluster=%s name=%s vertices=%d hash=%s", a.Cluster, c.name, len(c.g.Graph.Nodes), c.hash[:12])})
	}
	for name := range held {
		if listed[name] {
			continue
		}
		delete(held, name)
		if l.Hooks.DropSubsystem != nil {
			l.Hooks.DropSubsystem(*a, name)
		}
		l.audit(Record{Kind: "subsystem-dropped", Agent: a.ID, Detail: fmt.Sprintf("cluster=%s name=%s", a.Cluster, name)})
	}
	return nil
}

// preferences is a site's preferences as the control plane holds them.
type preferences struct{ hash, text string }

// applyPreferences keeps what a site's owner has written about how to
// submit and run work there. It is text for whoever writes a job to read,
// and nothing here acts on it. Like a graph it comes whole only when we do
// not hold its hash, and it is checked: bounded, and text only, since a
// site that has been taken over chooses what is in it. l.mu is held.
func (l *Link) applyPreferences(a *Agent, p *protocol.Preferences) error {
	held, has := l.prefs[a.ID]
	if p == nil {
		if has {
			delete(l.prefs, a.ID)
			l.audit(Record{Kind: "preferences-dropped", Agent: a.ID, Detail: "cluster=" + a.Cluster})
		}
		return nil
	}
	if p.Text == "" {
		// Only the hash: the site believes we hold it. If we do not (we
		// started again), it is not in the reply and comes whole next time.
		return nil
	}
	if len(p.Text) > protocol.MaxPreferences {
		return fmt.Errorf("heartbeat: preferences are %d bytes (limit %d)", len(p.Text), protocol.MaxPreferences)
	}
	if protocol.CleanOutput(p.Text, protocol.MaxPreferences) != p.Text {
		return errors.New("heartbeat: preferences hold control characters or bytes that are not text")
	}
	hash := protocol.PreferencesHash(p.Text)
	if p.Hash != hash {
		return errors.New("heartbeat: preferences: hash does not match the text")
	}
	if has && held.hash == hash {
		return nil
	}
	l.prefs[a.ID] = preferences{hash: hash, text: p.Text}
	l.audit(Record{Kind: "preferences", Agent: a.ID, Detail: fmt.Sprintf("cluster=%s bytes=%d hash=%s", a.Cluster, len(p.Text), hash[:12])})
	return nil
}

// Preferences is what the owner of the account at a cluster's site has
// written about how to submit and run work there, and whether there is any.
func (l *Link) Preferences(cluster string) (string, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	a, ok := l.agentFor(cluster)
	if !ok {
		return "", false
	}
	p, ok := l.prefs[a.ID]
	return p.text, ok
}

// allocsOf is an agent's allocations; l.mu is held.
func (l *Link) allocsOf(agentID string) []*allocation {
	var out []*allocation
	for _, al := range l.allocs {
		if al.Agent == agentID {
			out = append(out, al)
		}
	}
	return out
}

// dropAllocations removes an agent's allocations that are not in keep.
func (l *Link) dropAllocations(a Agent, keep map[string]bool) {
	for name, al := range l.allocs {
		if al.Agent != a.ID || keep[name] {
			continue
		}
		delete(l.allocs, name)
		if al.Hash != "" && l.Hooks.RemoveCluster != nil {
			l.Hooks.RemoveCluster(name)
		}
		l.audit(Record{Kind: "allocation-ended", Agent: a.ID, Detail: "cluster=" + name})
	}
}

// ---- sync (the pull endpoint) ----

var (
	ErrUnknownAgent = errors.New("unknown or revoked agent")
	ErrScope        = errors.New("agent lacks the scope for this message")
)

// Sync is one pull: apply what the agent sent, return what is waiting for it.
// With wait > 0 and nothing waiting, it holds the call open until something is
// queued or the wait ends, so an offer does not sit for a whole heartbeat
// interval. The caller has already authenticated the agent.
func (l *Link) Sync(agentID string, in protocol.Batch, wait time.Duration) (protocol.Batch, error) {
	out, wakeCh, err := l.syncOnce(agentID, &in)
	// An agent whose graph we do not hold is answered at once, so it can
	// send the graph; holding it would delay every placement on its cluster.
	if err != nil || len(out.Messages) > 0 || wait <= 0 || out.SliceHash == "" {
		return out, err
	}
	t := time.NewTimer(wait)
	defer t.Stop()
	select {
	case <-wakeCh:
	case <-t.C:
		return out, nil
	}
	// Only collect: the agent's messages were applied above.
	out, _, err = l.syncOnce(agentID, &protocol.Batch{Ack: in.Ack})
	return out, err
}

func (l *Link) syncOnce(agentID string, in *protocol.Batch) (protocol.Batch, <-chan struct{}, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	a, ok := l.Store.GetAgent(agentID)
	if !ok || a.Revoked {
		return protocol.Batch{}, nil, ErrUnknownAgent
	}
	if len(in.Messages) > maxBatch {
		return protocol.Batch{}, nil, fmt.Errorf("%d messages in one sync, at most %d are taken", len(in.Messages), maxBatch)
	}
	now := l.now()
	a.LastSeen = now.UTC()
	// An ack can only cover what was sent. Believing a larger one would skip
	// sequence numbers the agent has yet to be given.
	if box := l.Store.Outbox(agentID); len(box) == 0 || in.Ack > box[len(box)-1].Seq {
		if len(box) == 0 {
			in.Ack = a.PeerAck
		} else {
			in.Ack = box[len(box)-1].Seq
		}
	}
	if in.Ack > a.PeerAck {
		a.PeerAck = in.Ack
		// Record the ack before trimming. The next sequence number is worked
		// out from the outbox and, when that is empty, from PeerAck: if the
		// trim were durable and the ack were lost to a later error, numbers
		// the agent has already seen would be given out again and it would
		// drop the message carrying them (a cancel, say) as a repeat.
		if err := l.Store.PutAgent(a); err != nil {
			return protocol.Batch{}, nil, err
		}
		if err := l.Store.TrimOutbox(agentID, in.Ack); err != nil {
			return protocol.Batch{}, nil, err
		}
	}
	for _, env := range in.Messages {
		if env.Type == protocol.TypeHeartbeat {
			if !a.HasScope(protocol.ScopeReport) {
				return protocol.Batch{}, nil, ErrScope
			}
			if err := l.applyHeartbeat(&a, env); err != nil {
				return protocol.Batch{}, nil, err
			}
			continue
		}
		if env.Seq <= a.RecvSeq {
			continue // already processed; the agent has not seen our ack yet
		}
		if err := l.applyReliable(&a, env); err != nil {
			return protocol.Batch{}, nil, err
		}
		a.RecvSeq = env.Seq
	}
	if err := l.Store.PutAgent(a); err != nil {
		return protocol.Batch{}, nil, err
	}
	out := protocol.Batch{V: protocol.Version, Agent: agentID, Ack: a.RecvSeq,
		Messages: l.Store.Outbox(agentID), SliceHash: l.slice[agentID],
		HeartbeatIntervalS: int(l.cfg.HeartbeatInterval / time.Second)}
	for _, al := range l.allocsOf(agentID) {
		if al.Hash != "" {
			if out.OwnedHashes == nil {
				out.OwnedHashes = map[string]string{}
			}
			out.OwnedHashes[al.Name] = al.Hash
		}
	}
	if held := l.subs[agentID]; len(held) > 0 {
		out.SubsystemHashes = make(map[string]string, len(held))
		for name, hash := range held {
			out.SubsystemHashes[name] = hash
		}
	}
	out.PreferencesHash = l.prefs[agentID].hash
	ch := l.wake[agentID]
	if ch == nil {
		ch = make(chan struct{})
		l.wake[agentID] = ch
	}
	return out, ch, nil
}

func (l *Link) applyHeartbeat(a *Agent, env protocol.Envelope) error {
	var hb protocol.Heartbeat
	if err := json.Unmarshal(env.Body, &hb); err != nil {
		return fmt.Errorf("heartbeat: %w", err)
	}
	if !hb.AsOf.After(a.AsOf) {
		return nil // older than what we have
	}
	a.AsOf = hb.AsOf.UTC()
	if hb.Paused != a.Paused {
		a.Paused = hb.Paused
		kind := "resumed"
		if a.Paused {
			kind = "paused"
		}
		l.audit(Record{Kind: kind, Agent: a.ID, Detail: "cluster=" + a.Cluster + " (at the site)"})
	}
	a.Limits = protocol.Limits{Accounts: cleanAll(hb.Limits.Accounts), QoS: cleanAll(hb.Limits.QoS), MaxJobs: hb.Limits.MaxJobs}
	if len(hb.ETABuckets) > maxBuckets {
		hb.ETABuckets = hb.ETABuckets[:maxBuckets]
	}
	for i := range hb.ETABuckets {
		b := &hb.ETABuckets[i]
		b.Partition = clean(b.Partition, maxNativeLen)
		b.Nodes = min(max(b.Nodes, 0), maxWaitNodes)
		b.EstWaitS = min(max(b.EstWaitS, 0), maxWaitS)
		b.WalltimeS = max(b.WalltimeS, 0)
	}
	a.ETABuckets = hb.ETABuckets
	a.Price = nil
	if p := hb.PricePerNodeHour; p != nil && *p >= 0 && *p <= maxPrice {
		price := *p
		a.Price = &price
	}
	if err := l.applyOwned(a, hb.Owned); err != nil {
		return err
	}
	if err := l.applySubsystems(a, hb.Subsystems); err != nil {
		return err
	}
	if err := l.applyPreferences(a, hb.Preferences); err != nil {
		return err
	}
	if len(hb.Slice.Graph) == 0 {
		return nil
	}
	sum := sha256.Sum256(hb.Slice.Graph)
	hash := hex.EncodeToString(sum[:])
	if hb.Slice.Hash != hash {
		return errors.New("heartbeat: slice hash does not match its graph")
	}
	if l.slice[a.ID] == hash {
		return nil
	}
	var g graph.JGF
	if err := json.Unmarshal(hb.Slice.Graph, &g); err != nil {
		return fmt.Errorf("heartbeat: slice graph: %w", err)
	}
	if err := safeGraph(&g); err != nil {
		return fmt.Errorf("heartbeat: slice graph: %w", err)
	}
	if l.Hooks.SetSlice != nil {
		if err := l.Hooks.SetSlice(*a, &g); err != nil {
			return fmt.Errorf("heartbeat: %w", err)
		}
	}
	l.slice[a.ID] = hash
	l.audit(Record{Kind: "slice", Agent: a.ID, Detail: fmt.Sprintf("cluster=%s vertices=%d hash=%s", a.Cluster, len(g.Graph.Nodes), hash[:12])})
	return nil
}

// Limits on text an agent reports. It ends up in the owner's terminal and in
// the audit trail, so it is bounded and stripped of control characters: a site
// that has been taken over must not be able to write escape sequences to the
// screen of whoever lists jobs.
const (
	maxNativeLen = 128
	maxDetailLen = 1024
	maxBuckets   = 512 // wait estimates: job sizes x time limits x queues
	maxListed    = 64  // entries in a list an agent reports about itself

	// maxAllocations is how many allocations one agent may report, and
	// maxBatch how many messages it may send in one sync. Both are far above
	// what a working agent does; they bound what a broken or hostile one can
	// make the control plane store and write to its audit trail per request.
	// maxRestarts is the most times a site is believed to have started one
	// attempt again. A signature allows far fewer.
	maxRestarts = 64

	maxAllocations = 64
	maxBatch       = 1024

	// maxSubsystems is how many graphs a site may describe itself with, and
	// maxSubsystemBytes how large one may be: the software of a large
	// centre, a few thousand modules, is one or two megabytes.
	maxSubsystems     = 16
	maxSubsystemBytes = 16 << 20

	maxGraphText = protocol.MaxGraphText
)

// safeGraph refuses a graph an agent sent whose text could not be shown
// safely (protocol.SafeGraph, which the agent applies to the graphs a site
// gives it before it sends them).
func safeGraph(g *graph.JGF) error { return protocol.SafeGraph(g) }

// clean makes agent-supplied text safe to store and print.
func clean(s string, max int) string { return protocol.Clean(s, max) }

// rank orders states so a late or duplicated report can never move work
// backwards.
func rank(s queue.State) int {
	switch s {
	case queue.Offered:
		return 0
	case queue.Pending:
		return 1
	case queue.Running:
		return 2
	}
	return 3 // every way of being over
}

func (l *Link) applyReliable(a *Agent, env protocol.Envelope) error {
	switch env.Type {
	case protocol.TypeAccept:
		if !a.HasScope(protocol.ScopeAcceptWork) {
			return ErrScope
		}
		var m protocol.Accept
		if err := json.Unmarshal(env.Body, &m); err != nil {
			return fmt.Errorf("accept: %w", err)
		}
		m.Native = clean(m.Native, maxNativeLen)
		w, ok := l.ownWork(a, m.Work, m.Attempt)
		if !ok {
			l.audit(Record{Kind: "accept-unknown", Agent: a.ID, Work: clean(m.Work, maxNativeLen), Attempt: m.Attempt, Seq: env.Seq})
			return nil
		}
		w.Native = m.Native
		if w.State != queue.Offered {
			// We had already given up on this attempt (it expired, or was
			// declared lost) and the job may be running somewhere else by
			// now. The site did start it, so it has to be told to stop.
			l.audit(Record{Kind: "accept-late", Agent: a.ID, Work: m.Work, Attempt: m.Attempt, Seq: env.Seq, Detail: "state=" + string(w.State)})
			if rank(w.State) == 3 {
				l.queueCancel(&w, "superseded")
			}
			return l.putWork(w)
		}
		w.State, w.Answered = queue.Pending, true
		w.Note = fmt.Sprintf("accepted by %s as %s", a.Cluster, m.Native)
		w.UpdatedAt = l.now().UTC()
		w.AcceptedAt = w.UpdatedAt
		l.audit(Record{Kind: "accept", Agent: a.ID, Work: m.Work, Attempt: m.Attempt, Seq: env.Seq, Detail: "native=" + m.Native})
		return l.putWork(w)

	case protocol.TypeReject:
		if !a.HasScope(protocol.ScopeAcceptWork) {
			return ErrScope
		}
		var m protocol.Reject
		if err := json.Unmarshal(env.Body, &m); err != nil {
			return fmt.Errorf("reject: %w", err)
		}
		m.Reason.Code, m.Reason.Detail = clean(m.Reason.Code, maxNativeLen), clean(m.Reason.Detail, maxDetailLen)
		w, ok := l.ownWork(a, m.Work, m.Attempt)
		if !ok {
			return nil
		}
		l.audit(Record{Kind: "reject", Agent: a.ID, Work: m.Work, Attempt: m.Attempt, Seq: env.Seq, Detail: m.Reason.Code + ": " + m.Reason.Detail})
		if w.State != queue.Offered {
			return nil
		}
		r := m.Reason
		w.State, w.Answered, w.Reason = queue.Rejected, true, &r
		w.Note = fmt.Sprintf("%s declined (%s): %s", a.Cluster, r.Code, r.Detail)
		if r.Code == protocol.CodePaused {
			w.Note = queue.PausedNote + a.Cluster + " is paused at the site; the job waits for it"
		}
		w.UpdatedAt = l.now().UTC()
		return l.putWork(w)

	case protocol.TypeUpdate:
		if !a.HasScope(protocol.ScopeReport) {
			return ErrScope
		}
		var m protocol.Update
		if err := json.Unmarshal(env.Body, &m); err != nil {
			return fmt.Errorf("update: %w", err)
		}
		m.Native, m.Detail = clean(m.Native, maxNativeLen), clean(m.Detail, maxDetailLen)
		w, ok := l.ownWork(a, m.Work, m.Attempt)
		if !ok {
			return nil
		}
		var st queue.State
		note := ""
		switch m.State {
		case protocol.WorkPending:
			st, note = queue.Pending, "queued at "+a.Cluster
		case protocol.WorkRunning:
			st, note = queue.Running, "running at "+a.Cluster
		case protocol.WorkCompleted:
			st, note = queue.Completed, "finished (exit 0)"
		case protocol.WorkFailed:
			st, note = queue.Failed, "failed"
			if m.Exit != nil {
				note = fmt.Sprintf("failed (exit %d)", m.Exit.Code)
			}
			// The site may say the failure was its own. Then this attempt
			// is over and the job is not: it is placed again, here or
			// somewhere else as the site advises, like work turned away.
			switch m.Next {
			case protocol.NextHere:
				st, note = queue.Rejected, note+" at "+a.Cluster+", which advises running it there again"
				w.Reason = &protocol.Reason{Code: protocol.CodeFailedHere, Detail: m.Detail, RetryAfterS: 1}
			case protocol.NextElsewhere:
				st, note = queue.Rejected, note+" at "+a.Cluster+", which advises running it somewhere else"
				w.Reason = &protocol.Reason{Code: protocol.CodeFailedSite, Detail: m.Detail}
			}
		case protocol.WorkCancelled:
			// Not with `fluxq cancel` (that is answered when it is asked):
			// someone cancelled it at the site. Its owner there meant it,
			// and that is final. Anyone else did what whoever submitted the
			// job did not ask for, and the job is placed again.
			switch m.By {
			case protocol.ByOther:
				st, note = queue.Rejected, "cancelled at "+a.Cluster+" by someone other than its owner there; it is placed again"
				w.Reason = &protocol.Reason{Code: protocol.CodeCancelledAtSite, Detail: m.Detail}
			case protocol.ByOwner:
				st, note = queue.Cancelled, "cancelled at "+a.Cluster+" by its owner there, not with fluxq cancel"
			default:
				st, note = queue.Cancelled, "cancelled at "+a.Cluster+" (the site does not say by whom)"
			}
		case protocol.WorkReturned:
			// The site had the job and gave it back unstarted. For the
			// control plane that is a rejection that came late: this attempt
			// is over and the job is placed again.
			st, note = queue.Rejected, a.Cluster+" handed the job back unstarted"
			w.Reason = &protocol.Reason{Code: protocol.CodeReturned, Detail: m.Detail,
				RetryAfterS: min(max(m.RetryAfterS, 0), int(maxRetry/time.Second))}
		default:
			return fmt.Errorf("update: unknown state %q", clean(m.State, maxNativeLen))
		}
		if m.Detail != "" {
			note += ": " + m.Detail
		}
		l.audit(Record{Kind: "update", Agent: a.ID, Work: m.Work, Attempt: m.Attempt, Seq: env.Seq, Detail: m.State,
			Cause: clean(m.Cause, 16), Exit: m.Exit})
		// A site that started the job again itself takes the same attempt
		// back to pending, once for each restart it reports.
		again := m.Restart > w.Restarts && m.Restart <= maxRestarts && st == queue.Pending && rank(w.State) != 3
		if again {
			w.Restarts = m.Restart
			note = "failed at " + a.Cluster + " and " + m.Detail
		} else if rank(w.State) == 3 || rank(st) < rank(w.State) {
			return nil // already over, or older than what we know
		}
		if c := clean(m.Cause, 16); c != "" && (st == queue.Failed || st == queue.Rejected || again) {
			w.Cause = c
		}
		// What the site did with the job is set against what it said (Trust).
		// The times are ours: when we heard, not when the site says it was.
		switch {
		case m.State == protocol.WorkReturned && w.Withdrawn:
			// We asked for it back. The site broke no promise by giving it.
		case m.State == protocol.WorkReturned:
			l.broken(a, &w, l.now().Sub(w.OfferedAt))
		case st == queue.Running || st == queue.Completed || st == queue.Failed:
			since := w.AcceptedAt
			if since.IsZero() {
				since = w.OfferedAt
			}
			// How long it waited. By our clock it is the time until we
			// heard it was running. The site's scheduler may have recorded
			// it too, which is the only word there is on a job that
			// started and ended between two reports; it is never taken for
			// more than our own clock allows.
			ours := l.now().Sub(since)
			waited, seen := ours, st == queue.Running
			if s := m.WaitedS; s != nil && *s >= 0 && *s <= maxWaitS {
				waited, seen = min(time.Duration(*s*float64(time.Second)), ours), true
			}
			if seen {
				l.learn(a, &w, waited)
			}
			// Trust sets the site's word against our clock alone.
			if st == queue.Running {
				l.kept(a, &w, ours, true)
			} else {
				l.kept(a, &w, 0, false) // it ran, and how long it waited was not seen
			}
		}
		// The scheduler's planned start, for as long as the job waits.
		w.ExpectedStart = nil
		if st == queue.Pending && m.ExpectedStart != nil {
			if t := m.ExpectedStart.UTC(); t.After(l.now().Add(-24*time.Hour)) && t.Before(l.now().Add(maxWaitS*time.Second)) {
				w.ExpectedStart = &t
				note += "; its scheduler plans to start it at " + t.Format("2006-01-02 15:04 MST")
			}
		}
		w.State, w.Note, w.Exit = st, note, m.Exit
		if m.Output != "" && (st == queue.Completed || st == queue.Failed) {
			w.Output, w.OutputCut = protocol.CleanOutput(m.Output, maxOutput), m.OutputCut || len(m.Output) > maxOutput
		}
		if m.Native != "" {
			w.Native = m.Native
		}
		w.UpdatedAt = l.now().UTC()
		return l.putWork(w)
	}
	// An agent may be newer than this control plane. Skipping a type we do
	// not know keeps the stream moving; refusing it would stall every message
	// behind it.
	l.audit(Record{Kind: "ignored", Agent: a.ID, Seq: env.Seq, Detail: "type=" + clean(string(env.Type), maxNativeLen)})
	return nil
}

// ownWork returns a work record only to the agent it was offered to: an agent
// cannot report on, or learn about, another site's work.
func (l *Link) ownWork(a *Agent, work string, attempt int) (Work, bool) {
	w, ok := l.Store.GetWork(work, attempt)
	if !ok || w.Agent != a.ID {
		return Work{}, false
	}
	return w, true
}

// ---- outbound ----

// enqueue numbers a message and stores it for the agent. Caller holds l.mu.
func (l *Link) enqueue(agentID string, t protocol.Type, body any) (uint64, error) {
	a, ok := l.Store.GetAgent(agentID)
	if !ok {
		return 0, ErrUnknownAgent
	}
	// The next number follows everything ever sent: what is still in the
	// outbox, and what was acknowledged and trimmed.
	seq := a.PeerAck
	if box := l.Store.Outbox(agentID); len(box) > 0 && box[len(box)-1].Seq > seq {
		seq = box[len(box)-1].Seq
	}
	seq++
	env, err := protocol.Pack(t, agentID, seq, l.now(), body)
	if err != nil {
		return 0, err
	}
	if err := l.Store.PutOutbox(agentID, env); err != nil {
		return 0, err
	}
	if ch := l.wake[agentID]; ch != nil {
		close(ch)
		delete(l.wake, agentID)
	}
	return seq, nil
}

// maxOutput is the most of a job's output kept for an attempt.
const maxOutput = 64 << 10

// Output returns what a site sent of a job's output when the job ended.
func (l *Link) Output(work string, attempt int) (out string, cut bool, state queue.State, ok bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	w, ok := l.Store.GetWork(work, attempt)
	if !ok {
		return "", false, "", false
	}
	return w.Output, w.OutputCut, w.State, true
}

func (l *Link) queueCancel(w *Work, reason string) {
	if w.CancelRequested {
		return
	}
	seq, err := l.enqueue(w.Agent, protocol.TypeCancel, protocol.Cancel{Work: w.Work, Attempt: w.Attempt, Reason: reason})
	if err != nil {
		return
	}
	w.CancelRequested = true
	l.audit(Record{Kind: "cancel", Agent: w.Agent, Work: w.Work, Attempt: w.Attempt, Seq: seq, Detail: reason})
}

// Withdraw asks a site for a job back that it has taken into its shared
// queue and not started, so it can be placed again; retry is how long the
// job is then kept from that site. It reports whether the site was asked:
// not for work that is not waiting there (not accepted yet, started, over,
// in an allocation). The answer comes as the site's "returned",
// which ends the attempt as a hand-back does. A site whose agent does not
// know the message leaves the job where it is.
func (l *Link) Withdraw(work string, attempt int, reason string, retry time.Duration) (bool, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	w, ok := l.Store.GetWork(work, attempt)
	// Asked again if it is asked again: the site may not have managed to
	// take the job out of its queue the first time. The caller paces it.
	if !ok || w.State != queue.Pending || w.CancelRequested {
		return false, nil
	}
	a, ok := l.Store.GetAgent(w.Agent)
	if !ok || a.Revoked || w.Cluster != a.Cluster {
		return false, nil
	}
	seq, err := l.enqueue(w.Agent, protocol.TypeWithdraw, protocol.Withdraw{Work: w.Work, Attempt: w.Attempt, Reason: reason,
		RetryAfterS: int(retry / time.Second)})
	if err != nil {
		return false, err
	}
	w.Withdrawn = true
	l.audit(Record{Kind: "withdraw", Agent: w.Agent, Work: w.Work, Attempt: w.Attempt, Seq: seq, Detail: reason})
	return true, l.putWork(w)
}

// Offer queues one attempt for the cluster's agent. It is idempotent on
// (work, attempt): a retried dispatch does not make a second offer.
func (l *Link) Offer(cluster, work string, attempt int, signed *identity.SignedJobspec) (Work, error) {
	return l.OfferSized(cluster, work, attempt, signed, 0)
}

// OfferSized is Offer for a job known to ask for this many nodes. The wait
// the site last estimated for a job of that size is kept with the attempt, to
// be set against how long the job does wait (Trust).
func (l *Link) OfferSized(cluster, work string, attempt int, signed *identity.SignedJobspec, nodes int) (Work, error) {
	return l.OfferAsk(cluster, work, attempt, signed, Ask{Nodes: nodes})
}

// OfferAsk is OfferSized for a job whose queue and time limit are known.
func (l *Link) OfferAsk(cluster, work string, attempt int, signed *identity.SignedJobspec, ask Ask) (Work, error) {
	nodes := ask.Nodes
	if signed == nil {
		return Work{}, errors.New("work for a site agent must be signed by the user; submit with a key")
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if w, ok := l.Store.GetWork(work, attempt); ok {
		return w, nil
	}
	a, target, _, ok := l.route(cluster)
	if !ok {
		return Work{}, fmt.Errorf("cluster %q has no live agent", cluster)
	}
	if !a.HasScope(protocol.ScopeAcceptWork) {
		return Work{}, fmt.Errorf("agent for %q is not allowed to accept work", cluster)
	}
	now := l.now().UTC()
	w := Work{Work: work, Attempt: attempt, Agent: a.ID, Cluster: cluster, State: queue.Offered,
		Note: "offered to " + cluster, OfferedAt: now, ExpiresAt: now.Add(l.cfg.OfferTTL), UpdatedAt: now}
	if est, said := waitOf(a, ask); said && nodes > 0 && target == protocol.TargetShared {
		w.EstWaitS = &est
	}
	if target == protocol.TargetShared {
		// What we ourselves expect, kept to be set against what happens.
		w.Nodes, w.Ahead = nodes, len(l.open[a.ID])
		if e, ok := l.learned(a, ask, w.Ahead); ok {
			s := e.WaitS
			w.LearnedS = &s
		}
	}
	// A job sent to a site that has just been failing is how we find out
	// whether it still is. One at a time: the clock to the next starts now.
	if l.trustOn() && target == protocol.TargetShared {
		// With nothing against the site this job is not finding anything out.
		if r := a.Trust.at(now, l.cfg, l.late(a, now)); r.Streak > 0 || !r.NextTry.IsZero() {
			a.Trust.ProbeAt = now
			if err := l.Store.PutAgent(a); err != nil {
				return Work{}, err
			}
		}
	}
	// The record goes first. If we stop between the two writes the offer was
	// never sent and simply expires; the other order could send an offer whose
	// answer we would not recognize.
	if err := l.putWork(w); err != nil {
		return Work{}, err
	}
	seq, err := l.enqueue(a.ID, protocol.TypeOffer, protocol.Offer{Work: work, Attempt: attempt,
		Kind: protocol.KindJob, Target: target, Signed: signed, ExpiresAt: w.ExpiresAt})
	if err != nil {
		return Work{}, err
	}
	rec := Record{Kind: "offer", Agent: a.ID, Work: work, Attempt: attempt, Seq: seq, Detail: "cluster=" + cluster}
	if target == protocol.TargetShared {
		// A job that names no nodes still takes one: the size is also what
		// says the job waits in the site's queue.
		rec.Nodes, rec.SaidWaitS = max(nodes, 1), w.EstWaitS
	}
	l.audit(rec)
	return w, nil
}

// Status returns the attempt as it stands, first applying the two things that
// happen by time alone: an unanswered offer expires, and work held by a silent
// or revoked agent is lost.
func (l *Link) Status(work string, attempt int) (Work, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	w, ok := l.Store.GetWork(work, attempt)
	if !ok {
		return Work{}, fmt.Errorf("no record of %s attempt %d", work, attempt)
	}
	if rank(w.State) == 3 {
		return w, nil
	}
	now := l.now()
	a, ok := l.Store.GetAgent(w.Agent)
	switch {
	case !ok || a.Revoked:
		w.State, w.Note = queue.Lost, "agent for "+w.Cluster+" was revoked"
	case w.Cluster != a.Cluster && l.heard[a.ID] && l.allocs[w.Cluster] == nil:
		// It was sent into an allocation, and the agent no longer has it.
		w.State, w.Note = queue.Lost, "allocation "+w.Cluster+" ended"
	case w.State == queue.Offered && now.After(w.ExpiresAt):
		w.State, w.Note = queue.Rejected, "offer to "+w.Cluster+" expired unanswered"
	case w.State != queue.Offered && l.silent(a, now) > l.cfg.LostAfter:
		w.State, w.Note = queue.Lost, fmt.Sprintf("agent for %s silent for %s", w.Cluster, now.Sub(a.LastSeen).Round(time.Second))
	default:
		return w, nil
	}
	w.UpdatedAt = now.UTC()
	l.audit(Record{Kind: "timeout", Agent: w.Agent, Work: work, Attempt: attempt, Detail: w.Note})
	// A site that left an offer unanswered, or went silent holding a job it
	// had not started, did not do what it was relied on to do. An allocation
	// that ended is not the site breaking its word.
	if ok && !a.Revoked && w.Cluster == a.Cluster {
		l.broken(&a, &w, now.Sub(w.OfferedAt))
		if err := l.Store.PutAgent(a); err != nil {
			return w, err
		}
	}
	return w, l.putWork(w)
}

// How long a site that said "not now" is left alone when it gave no time of
// its own, and the longest it can ask to be left.
const (
	defaultRetry = 5 * time.Minute
	maxRetry     = 24 * time.Hour
)

// Deferred reports whether an attempt ended with the site saying "not now"
// (protocol.NotNow), and how long to leave the site before offering it the
// job again. An attempt that ended any other way is not deferred.
func (l *Link) Deferred(work string, attempt int) (time.Duration, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	w, ok := l.Store.GetWork(work, attempt)
	if !ok || w.State != queue.Rejected || w.Reason == nil || !protocol.NotNow(w.Reason.Code) {
		return 0, false
	}
	retry := time.Duration(w.Reason.RetryAfterS) * time.Second
	if retry <= 0 {
		retry = defaultRetry
	}
	return min(retry, maxRetry), true
}

// TakenBack reports whether an attempt we asked the site to give back
// unstarted (Withdraw) has been given back.
func (l *Link) TakenBack(work string, attempt int) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	w, ok := l.Store.GetWork(work, attempt)
	return ok && w.Withdrawn && w.State == queue.Rejected
}

// Cancel asks the agent to stop an attempt. It is safe to repeat. An attempt
// the agent itself rejected was never started, so there is nothing to stop.
func (l *Link) Cancel(work string, attempt int, reason string) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	w, ok := l.Store.GetWork(work, attempt)
	if !ok {
		return nil
	}
	if w.State == queue.Completed || w.State == queue.Failed || w.State == queue.Cancelled {
		return nil
	}
	if w.State == queue.Rejected && w.Answered {
		return nil
	}
	if a, ok := l.Store.GetAgent(w.Agent); !ok || a.Revoked {
		return nil // nobody to tell
	}
	l.queueCancel(&w, reason)
	return l.putWork(w)
}
