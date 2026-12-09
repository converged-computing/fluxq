// Package siteagent is the small service that runs on a login node (or on a
// provisioned cluster) and stands between the control plane and the site's
// scheduler.
//
// It only ever makes outbound requests. It holds the user's site credentials simply by
// running as the user, and it is the last check before anything is submitted:
// work must be signed by a principal named in the local policy file, must not
// have been used up, and must fit the local limits. The control plane is not
// trusted for any of that.
package siteagent

import (
	"bytes"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/converged-computing/fluxq/pkg/graph"
	"github.com/converged-computing/fluxq/pkg/identity"
	"github.com/converged-computing/fluxq/pkg/protocol"
)

const Version = "0.1.0"

// Config is what enrollment leaves on disk. None of it is secret.
type Config struct {
	URL            string `json:"url"`
	Pin            string `json:"pin,omitempty"`
	CAFile         string `json:"ca_file,omitempty"`
	AllowPlainHTTP bool   `json:"allow_plain_http,omitempty"`
	Agent          string `json:"agent"`
	Cluster        string `json:"cluster"`
	Manager        string `json:"manager"`
	HeartbeatS     int    `json:"heartbeat_s"`
	// Scopes is what the owner allowed this agent to do, as told at enrollment.
	Scopes []string `json:"scopes,omitempty"`
	// LongPoll asks the control plane to hold each pull open (for at most one
	// heartbeat interval) until there is something to deliver. Off by default:
	// a plain pull is a short request on a fixed interval, which is the
	// easiest thing to reason about and to get past a site's proxies. Turn it
	// on where offer latency matters, such as many short jobs into an owned
	// allocation.
	LongPoll bool `json:"long_poll,omitempty"`
}

// Transport carries one exchange with the control plane: hand over a batch,
// get one back. Pull over HTTPS is the implementation here. A bidirectional
// stream would be another: the batches, sequence numbers and acknowledgements
// are the same, so nothing above this interface changes. wait > 0 lets the
// other side hold the exchange open that long for something to deliver.
type Transport interface {
	Exchange(out protocol.Batch, wait time.Duration) (protocol.Batch, error)
}

func (c Config) clientOptions() identity.ClientOptions {
	return identity.ClientOptions{Pin: c.Pin, CAFile: c.CAFile, AllowPlainHTTP: c.AllowPlainHTTP}
}

// Files in an agent directory.
func keyPath(dir string) string    { return filepath.Join(dir, "agent.key") }
func configPath(dir string) string { return filepath.Join(dir, "config.json") }
func PolicyPath(dir string) string { return filepath.Join(dir, "policy.json") }
func statePath(dir string) string  { return filepath.Join(dir, "state.json") }
func pausePath(dir string) string  { return filepath.Join(dir, "paused") }

// Pause asks the agent in dir to take no new work. It is a file in the agent
// directory, read on every pull, so it reaches an agent that is running
// (within one heartbeat) and holds across restarts. A paused agent keeps
// pulling: it reports on the jobs it has, obeys a cancel, and tells the
// control plane it is paused so nothing new is offered to it.
func Pause(dir, reason string) error {
	if _, err := ReadConfig(dir); err != nil {
		return err
	}
	reason = protocol.Clean(reason, maxLogText)
	return os.WriteFile(pausePath(dir), []byte(reason+"\n"), 0o600)
}

// Resume lets the agent in dir take work again.
func Resume(dir string) error {
	if _, err := ReadConfig(dir); err != nil {
		return err
	}
	if err := os.Remove(pausePath(dir)); err != nil && !os.IsNotExist(err) {
		return err
	}
	return nil
}

// Paused reports whether the agent in dir has been asked to take no new work.
func Paused(dir string) bool {
	_, err := os.Stat(pausePath(dir))
	return err == nil
}

// entry is one attempt the agent took on.
type entry struct {
	Work      string `json:"work"`
	Attempt   int    `json:"attempt"`
	Statement string `json:"statement"`
	Native    string `json:"native,omitempty"`
	State     string `json:"state"` // "submitting", then protocol.Work*
	// Alloc is the allocation the job was submitted into; empty is the
	// site's shared queue.
	Alloc string `json:"alloc,omitempty"`
	// For a job in the shared queue that has not started yet: its size,
	// when it was submitted, and how long the first-come-first-served
	// estimate said it would wait. When it starts, the three become a
	// WaitObservation and are cleared.
	Nodes       int        `json:"nodes,omitempty"`
	SubmittedAt *time.Time `json:"submitted_at,omitempty"`
	PredictedS  *int       `json:"predicted_s,omitempty"`
	// QueuedAt is when a job went into the shared queue, kept for as long as
	// it has not started, so one that waits past the site's limit can be
	// handed back. Returning marks one the agent has removed for that reason:
	// when the scheduler confirms it is gone it is reported as returned, not
	// as cancelled.
	QueuedAt  *time.Time `json:"queued_at,omitempty"`
	Returning bool       `json:"returning,omitempty"`
	// Rendered is the site's own job as it was submitted, kept while the
	// work is live so that the site can start it again itself after a
	// failure that was the site's. Restarts counts the times it has.
	Rendered []byte `json:"rendered,omitempty"`
	Restarts int    `json:"restarts,omitempty"`
}

func (e entry) over() bool {
	return e.State == protocol.WorkCompleted || e.State == protocol.WorkFailed ||
		e.State == protocol.WorkCancelled || e.State == protocol.WorkReturned
}

// used is the agent's memory of one signed statement: which work it belongs
// to and which attempts have been spent on it. This is what stops a signature
// being replayed. It is kept until the statement itself has expired.
type used struct {
	Work     string    `json:"work"`
	Attempts []int     `json:"attempts"`
	NotAfter time.Time `json:"not_after"`
	// Max is how many starts the signature allows here. A start the site
	// makes itself after a failure is spent from the same allowance, and is
	// recorded in Attempts as a negative number.
	Max int `json:"max,omitempty"`
}

type state struct {
	SendSeq    uint64              `json:"send_seq"` // last seq we assigned
	PeerSeq    uint64              `json:"peer_seq"` // highest control-plane seq processed
	Outbox     []protocol.Envelope `json:"outbox"`   // sent, not yet acknowledged
	Work       map[string]*entry   `json:"work"`
	Statements map[string]*used    `json:"statements"`
	// WaitObs is what lately happened to our own jobs in the shared queue,
	// oldest first, for a WaitEstimator that learns from it.
	WaitObs []WaitObservation `json:"wait_obs,omitempty"`
}

// Agent is a running site agent.
type Agent struct {
	Dir     string
	Config  Config
	Backend Backend
	Logger  *log.Logger
	Now     func() time.Time
	HTTP    *http.Client
	// Transport defaults to signed pull over HTTPS.
	Transport Transport
	// Estimator says how long a new job would wait here; nil is FCFS.
	Estimator WaitEstimator
	// Decider is asked about each offer the site's policy allows; nil takes
	// them all. It is consulted after policy, never in place of it.
	Decider Decider
	// ReturnAfter, when positive, is how long a job the agent accepted may
	// sit unstarted in the shared queue before the agent removes it and hands
	// it back to the control plane to be placed somewhere else.
	ReturnAfter time.Duration
	// OnFailure decides what the site advises when a job it started fails.
	// Nil is DefaultOnFailure.
	OnFailure OnFailure
	// Price, when set, is what the site tells the control plane one of its
	// nodes costs the user for an hour. Nil says nothing.
	Price *float64

	key   ed25519.PrivateKey
	keyID string
	st    state

	sliceHash  string // hash of our current graph
	sliceJSON  []byte
	sliceGraph *graph.JGF // the graph that hash is of, as the backend returned it
	sliceKnown string     // hash the control plane said it holds

	baseWait []protocol.ETABucket // the last FCFS estimate, before any correction
	sentWait []protocol.ETABucket // the last estimate reported

	paused     bool                   // what the last heartbeat said
	owned      map[string]*ownedAlloc // allocations held here, by name
	ownedKnown map[string]string      // name -> graph hash the control plane holds
}

// ownedAlloc is an allocation as the running agent tracks it.
type ownedAlloc struct {
	Allocation
	state   string // protocol.AllocPending | AllocActive
	expires time.Time
	be      Backend // submits into it; nil until it is running
	hash    string
	graph   []byte
}

// unsynced reports that the control plane lacks a graph we hold, so the next
// pull should come soon.
func (a *Agent) unsynced() bool {
	if a.sliceKnown != a.sliceHash {
		return true
	}
	for name, o := range a.owned {
		if o.hash != "" && a.ownedKnown[name] != o.hash {
			return true
		}
	}
	return false
}

func (a *Agent) now() time.Time {
	if a.Now != nil {
		return a.Now()
	}
	return time.Now()
}

func (a *Agent) logf(format string, args ...any) {
	if a.Logger != nil {
		a.Logger.Printf(format, args...)
	}
}

// InitOptions are what `agent init` needs.
type InitOptions struct {
	Dir       string
	Token     string // enrollment token from the owner
	Principal string // the owner's public key, brought to the site by the owner
	// AllowPlainHTTP permits an http://localhost control plane (tests, demos).
	AllowPlainHTTP bool
	// Cluster, when set, is the name the owner expects this site to get. The
	// name comes back from the control plane; this makes the agent check it.
	Cluster string
}

// Bounds on what the control plane can make an agent hold. The agent trusts
// the control plane for nothing but delivery, and that includes not being
// made to fill the account's disk or to stop listening.
const (
	maxInbound = 1024    // messages handled from one pull
	maxOutbox  = 4096    // unacknowledged messages kept; beyond it no new work is taken
	maxWork    = 16384   // attempts remembered
	maxWorkID  = 256     // bytes in a work id
	maxSeqJump = 1 << 20 // how far ahead of the last message a sequence number may be
	maxLogText = 512     // bytes of control-plane text in one log line

	minHeartbeatS = 1
	maxHeartbeatS = 3600
)

var (
	agentID   = regexp.MustCompile(`^agt_[A-Za-z0-9_-]{1,64}$`)
	siteName  = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,62}$`)
	workIDSet = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._:-]*$`)
)

// validWork reports whether a work id and attempt from the control plane are
// ones this agent will keep a record under.
func validWork(work string, attempt int) bool {
	return len(work) <= maxWorkID && workIDSet.MatchString(work) && attempt >= 0
}

func clampHeartbeat(s int) int {
	switch {
	case s <= 0:
		return 15
	case s < minHeartbeatS:
		return minHeartbeatS
	case s > maxHeartbeatS:
		return maxHeartbeatS
	}
	return s
}

// Init enrolls a new agent: it makes a key that never leaves dir, trades the
// single-use token for an identity, and writes a starting policy that trusts
// exactly one principal.
func Init(opt InitOptions) (Config, error) {
	var cfg Config
	principal, err := identity.ParsePublicOrFile(opt.Principal)
	if err != nil {
		return cfg, fmt.Errorf("--principal: %w", err)
	}
	boot, err := protocol.DecodeBootstrap(opt.Token)
	if err != nil {
		return cfg, err
	}
	cfg = Config{URL: strings.TrimRight(boot.URL, "/"), Pin: boot.Pin, AllowPlainHTTP: opt.AllowPlainHTTP}
	if err := cfg.clientOptions().CheckURL(cfg.URL); err != nil {
		return cfg, err
	}
	if _, err := os.Stat(keyPath(opt.Dir)); err == nil {
		return cfg, fmt.Errorf("%s already holds an agent; use a new directory or remove it", opt.Dir)
	}
	// A policy already in the directory is kept, so it must be one that
	// trusts this principal: finding out after the token is spent is too late.
	if _, trusted, err := LoadPolicy(PolicyPath(opt.Dir)); err == nil {
		if _, ok := trusted[identity.KeyID(principal)]; !ok {
			return cfg, fmt.Errorf("%s already exists and does not list this principal; edit or remove it first", PolicyPath(opt.Dir))
		}
	} else if !os.IsNotExist(err) {
		return cfg, fmt.Errorf("existing site policy: %w", err)
	}
	if err := os.MkdirAll(opt.Dir, 0o700); err != nil {
		return cfg, err
	}
	if err := os.Chmod(opt.Dir, 0o700); err != nil {
		return cfg, err
	}
	pub, priv, err := identity.GenerateKey()
	if err != nil {
		return cfg, err
	}
	client, err := cfg.clientOptions().HTTPClient(30 * time.Second)
	if err != nil {
		return cfg, err
	}
	body, _ := json.Marshal(protocol.RegisterRequest{Token: boot.Secret, AgentVersion: Version,
		Capabilities: []string{"submit", "cancel"}, PublicKey: identity.EncodePublic(pub)})
	req, err := http.NewRequest("POST", cfg.URL+"/v1/agents/register", bytes.NewReader(body))
	if err != nil {
		return cfg, err
	}
	req.Header.Set("Content-Type", "application/json")
	identity.SignRequest(req, body, identity.KeyID(pub), priv, time.Now())
	resp, err := client.Do(req)
	if err != nil {
		return cfg, fmt.Errorf("register: %w", err)
	}
	defer resp.Body.Close()
	out, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode != http.StatusCreated {
		return cfg, fmt.Errorf("register: %s: %s", resp.Status, protocol.Clean(string(out), maxLogText))
	}
	var reg protocol.RegisterResponse
	if err := json.Unmarshal(out, &reg); err != nil {
		return cfg, fmt.Errorf("register: %w", err)
	}
	// The answer names this agent. It is used in URLs, file contents and
	// log lines here, so it is checked like anything else that arrives.
	if !agentID.MatchString(reg.Agent) || !siteName.MatchString(reg.Cluster) {
		return cfg, errors.New("register: the control plane answered with an agent id or cluster name that is not valid")
	}
	if opt.Cluster != "" && reg.Cluster != opt.Cluster {
		return cfg, fmt.Errorf("register: the token was for cluster %q, not %q as expected; it is spent now, so ask for a new one", reg.Cluster, opt.Cluster)
	}
	cfg.Agent, cfg.Cluster, cfg.Manager = reg.Agent, reg.Cluster, protocol.Clean(reg.Manager, 64)
	cfg.HeartbeatS = clampHeartbeat(reg.HeartbeatIntervalS)
	for _, s := range reg.Scopes {
		cfg.Scopes = append(cfg.Scopes, protocol.Clean(s, 64))
	}
	if err := identity.SavePrivate(keyPath(opt.Dir), priv); err != nil {
		return cfg, err
	}
	if err := writeJSON(configPath(opt.Dir), cfg, 0o600); err != nil {
		return cfg, err
	}
	if _, err := os.Stat(PolicyPath(opt.Dir)); os.IsNotExist(err) {
		if err := writeJSON(PolicyPath(opt.Dir), DefaultPolicy(identity.EncodePublic(principal)), 0o600); err != nil {
			return cfg, err
		}
	}
	// How the agent runs: every option, commented out at its default. One
	// that is already there is the owner's and is left alone.
	if _, err := WriteOptionsTemplate(opt.Dir); err != nil {
		return cfg, err
	}
	return cfg, nil
}

// ReadConfig reads an enrolled agent directory's configuration.
func ReadConfig(dir string) (Config, error) {
	var cfg Config
	blob, err := os.ReadFile(configPath(dir))
	if err != nil {
		return cfg, fmt.Errorf("%s is not an enrolled agent directory (run `fluxq agent init`): %w", dir, err)
	}
	return cfg, json.Unmarshal(blob, &cfg)
}

// Open loads an enrolled agent from its directory.
func Open(dir string, backend Backend, logger *log.Logger) (*Agent, error) {
	a := &Agent{Dir: dir, Backend: backend, Logger: logger}
	// The files in here are replaced by rename, so whoever can write the
	// directory can swap the policy or the key whatever their own modes are.
	if info, err := os.Stat(dir); err == nil && info.Mode().Perm()&0o022 != 0 {
		return nil, fmt.Errorf("%s is writable by other users (mode %04o); chmod go-w it", dir, info.Mode().Perm())
	}
	blob, err := os.ReadFile(configPath(dir))
	if err != nil {
		return nil, fmt.Errorf("%s is not an enrolled agent directory (run `fluxq agent init`): %w", dir, err)
	}
	if err := json.Unmarshal(blob, &a.Config); err != nil {
		return nil, err
	}
	if err := a.Config.clientOptions().CheckURL(a.Config.URL); err != nil {
		return nil, err
	}
	if a.key, err = identity.LoadPrivate(keyPath(dir)); err != nil {
		return nil, err
	}
	a.keyID = a.Config.Agent
	a.Config.HeartbeatS = clampHeartbeat(a.Config.HeartbeatS)
	// The long poll holds a call open for up to one heartbeat.
	a.HTTP, err = a.Config.clientOptions().HTTPClient(time.Duration(a.Config.HeartbeatS)*time.Second + 30*time.Second)
	if err != nil {
		return nil, err
	}
	if blob, err := os.ReadFile(statePath(dir)); err == nil {
		if err := json.Unmarshal(blob, &a.st); err != nil {
			return nil, fmt.Errorf("state file is damaged: %w", err)
		}
	}
	if a.st.Work == nil {
		a.st.Work = map[string]*entry{}
	}
	if a.st.Statements == nil {
		a.st.Statements = map[string]*used{}
	}
	if _, _, err := LoadPolicy(PolicyPath(dir)); err != nil {
		return nil, err
	}
	return a, nil
}

func writeJSON(path string, v any, mode os.FileMode) error {
	blob, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	// Written whole and flushed before it replaces the old file: the state
	// records which signatures have been spent, and a crash must not leave a
	// file that has forgotten one.
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, mode)
	if err != nil {
		return err
	}
	if _, err = f.Write(append(blob, '\n')); err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		os.Remove(tmp)
		return err
	}
	return os.Rename(tmp, path)
}

func (a *Agent) save() error { return writeJSON(statePath(a.Dir), a.st, 0o600) }

func workKey(work string, attempt int) string { return work + "#" + strconv.Itoa(attempt) }

// send queues a reliable message for the control plane.
func (a *Agent) send(t protocol.Type, body any) {
	a.st.SendSeq++
	env, err := protocol.Pack(t, a.Config.Agent, a.st.SendSeq, a.now(), body)
	if err != nil {
		a.logf("pack %s: %v", t, err)
		return
	}
	a.st.Outbox = append(a.st.Outbox, env)
}

// Run pulls on a fixed interval until stop closes. Every pull is a heartbeat:
// it reports, collects whatever is waiting, and returns. Nothing is held open
// unless Config.LongPoll is set, and then for at most one interval.
func (a *Agent) Run(stop <-chan struct{}) error {
	interval := time.Duration(a.Config.HeartbeatS) * time.Second
	backoff := time.Second
	var wait time.Duration
	if a.Config.LongPoll {
		wait = interval
	}
	for {
		started := time.Now()
		got, err := a.Step(wait)
		var pause time.Duration
		switch {
		case err != nil:
			a.logf("sync: %v (retrying in %s)", err, backoff)
			pause = backoff
			if backoff < interval {
				backoff *= 2
			}
		case got > 0 || a.unsynced():
			// There was work, or the control plane lacks our resource graph
			// (it restarted): go again soon, but never spin.
			backoff = time.Second
			pause = time.Second - time.Since(started)
		default:
			// Quiet: next heartbeat one interval after this one began.
			backoff = time.Second
			pause = interval - time.Since(started)
		}
		if pause < 100*time.Millisecond {
			pause = 100 * time.Millisecond
		}
		select {
		case <-stop:
			return nil
		case <-time.After(pause):
		}
	}
}

// Step is one cycle: look at the site, pull, act on what came back. It returns
// how many messages the control plane sent.
func (a *Agent) Step(wait time.Duration) (int, error) {
	a.poll()
	hb, err := a.heartbeat()
	if err != nil {
		return 0, err
	}
	hbEnv, err := protocol.Pack(protocol.TypeHeartbeat, a.Config.Agent, 0, a.now(), hb)
	if err != nil {
		return 0, err
	}
	if err := a.save(); err != nil {
		return 0, err
	}
	out := protocol.Batch{V: protocol.Version, Agent: a.Config.Agent, Ack: a.st.PeerSeq,
		Messages: append([]protocol.Envelope{hbEnv}, a.st.Outbox...)}
	tr := a.Transport
	if tr == nil {
		tr = httpPull{a}
	}
	in, err := tr.Exchange(out, wait)
	if err != nil {
		return 0, err
	}
	a.sliceKnown, a.ownedKnown = in.SliceHash, in.OwnedHashes
	kept := a.st.Outbox[:0:0]
	for _, e := range a.st.Outbox {
		if e.Seq > in.Ack {
			kept = append(kept, e)
		}
	}
	a.st.Outbox = kept
	n := 0
	for i, env := range in.Messages {
		if env.Seq <= a.st.PeerSeq {
			continue
		}
		// A number far past the last one is not the next message. Taking it
		// would make every real message after it look like a repeat, for
		// good: the number is remembered across restarts.
		if env.Seq-a.st.PeerSeq > maxSeqJump {
			return n, fmt.Errorf("the control plane sent message %d after %d; refusing to skip that far", env.Seq, a.st.PeerSeq)
		}
		// Each message can cost an answer that is kept until acknowledged.
		// With too many unacknowledged, or too many in one pull, the rest
		// wait: they are not acknowledged, so they come again.
		if i >= maxInbound || len(a.st.Outbox) >= maxOutbox {
			a.logf("holding %d further messages: %d answers are still unacknowledged", len(in.Messages)-i, len(a.st.Outbox))
			break
		}
		a.handle(env)
		a.st.PeerSeq = env.Seq
		n++
		// What was done about an offer must be on disk before the next one
		// is looked at. Anything else is safe to see twice (a cancel is
		// obeyed again to the same effect), so it is saved with the batch.
		if env.Type != protocol.TypeOffer {
			continue
		}
		if err := a.save(); err != nil {
			return n, err
		}
	}
	a.prune()
	return n, a.save()
}

// httpPull is the default Transport: one signed HTTPS request per exchange.
type httpPull struct{ a *Agent }

func (t httpPull) Exchange(out protocol.Batch, wait time.Duration) (protocol.Batch, error) {
	a := t.a
	var in protocol.Batch
	body, err := json.Marshal(out)
	if err != nil {
		return in, err
	}
	url := fmt.Sprintf("%s/v1/agents/%s/sync", a.Config.URL, a.Config.Agent)
	if wait > 0 {
		url += fmt.Sprintf("?wait=%d", int(wait/time.Second))
	}
	req, err := http.NewRequest("POST", url, bytes.NewReader(body))
	if err != nil {
		return in, err
	}
	req.Header.Set("Content-Type", "application/json")
	identity.SignRequest(req, body, a.keyID, a.key, a.now())
	resp, err := a.HTTP.Do(req)
	if err != nil {
		return in, err
	}
	defer resp.Body.Close()
	blob, err := io.ReadAll(io.LimitReader(resp.Body, 64<<20))
	if err != nil {
		return in, err
	}
	if resp.StatusCode != http.StatusOK {
		return in, fmt.Errorf("%s: %s", resp.Status, protocol.Clean(string(blob), maxLogText))
	}
	return in, json.Unmarshal(blob, &in)
}

func (a *Agent) heartbeat() (protocol.Heartbeat, error) {
	hb := protocol.Heartbeat{AsOf: a.now().UTC(), Paused: Paused(a.Dir)}
	if hb.Paused != a.paused {
		a.paused = hb.Paused
		if a.paused {
			a.logf("PAUSED: taking no new work (jobs already here are still reported; `fluxq agent resume` to carry on)")
		} else {
			a.logf("RESUMED: taking work again")
		}
	}
	g, err := a.Backend.Resources(a.Config.Cluster)
	if err != nil {
		// Keep reporting on work even when the resource query fails; the
		// control plane keeps the last graph it had.
		a.logf("resources: %v", err)
	} else if g != a.sliceGraph || a.sliceHash == "" {
		// (A backend that hands back the very graph it gave last time has
		// nothing new to say, and is not encoded and hashed again.)
		blob, err := json.Marshal(g)
		if err != nil {
			return hb, err
		}
		sum := sha256.Sum256(blob)
		a.sliceHash, a.sliceJSON, a.sliceGraph = hex.EncodeToString(sum[:]), blob, g
	}
	if a.Price != nil {
		price := *a.Price
		hb.PricePerNodeHour = &price
	}
	hb.Slice = protocol.Slice{Format: "jgf", Hash: a.sliceHash}
	if a.sliceHash != "" && a.sliceHash != a.sliceKnown {
		hb.Slice.Graph = a.sliceJSON
	}
	if p, _, err := LoadPolicy(PolicyPath(a.Dir)); err != nil {
		a.logf("policy: %v", err)
	} else {
		hb.Limits = protocol.Limits{Accounts: p.Banks, QoS: p.Queues, MaxJobs: p.MaxActiveJobs}
	}
	// How long a new job would wait here, for the control plane to weigh
	// against other sites. No estimate is better than a wrong one: if the
	// queue cannot be read, none is sent.
	if qr, ok := a.Backend.(Queuer); ok {
		if q, err := qr.Queue(); err != nil {
			a.logf("queue: %v", err)
		} else {
			est := a.Estimator
			if est == nil {
				est = FCFS{}
			}
			a.baseWait = WaitBuckets(q)
			a.sentWait = waitBuckets(q, est, a.st.WaitObs)
			hb.ETABuckets = a.sentWait
		}
	}
	a.reportOwned(&hb)
	keys := make([]string, 0, len(a.st.Work))
	for k := range a.st.Work {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		if e := a.st.Work[k]; !e.over() {
			hb.Work = append(hb.Work, protocol.WorkState{Work: e.Work, Attempt: e.Attempt, State: e.State, Native: e.Native})
		}
	}
	return hb, nil
}

// reportOwned adds the allocations held here to a heartbeat. It is the whole
// list every time: an allocation the control plane stops hearing about is one
// that is over. A scheduler that cannot be asked right now is not the same as
// an allocation that ended, so on any doubt the last known state is repeated.
func (a *Agent) reportOwned(hb *protocol.Heartbeat) {
	al, ok := a.Backend.(Allocator)
	if !ok {
		return
	}
	list, err := LoadAllocations(a.Dir)
	if err != nil {
		a.logf("allocations: %v", err)
		for _, o := range a.owned {
			hb.Owned = append(hb.Owned, a.ownedReport(o))
		}
		return
	}
	if a.owned == nil {
		a.owned = map[string]*ownedAlloc{}
	}
	listed := map[string]bool{}
	for _, rec := range list {
		o := a.owned[rec.Name]
		if o == nil || o.Native != rec.Native {
			o = &ownedAlloc{Allocation: rec, state: protocol.AllocPending}
		}
		st, err := al.Allocation(rec.Native)
		switch {
		case err != nil:
			a.logf("allocation %s (%s): %v", rec.Name, rec.Native, err)
			if a.owned[rec.Name] == nil {
				continue // never seen running; nothing to repeat
			}
		case st.State == "":
			if a.owned[rec.Name] != nil {
				a.logf("allocation %s (%s) is over", rec.Name, rec.Native)
			}
			continue
		default:
			if st.State != o.state {
				a.logf("allocation %s (%s) -> %s", rec.Name, rec.Native, st.State)
			}
			o.state, o.expires = st.State, st.ExpiresAt
		}
		if o.state == protocol.AllocActive && o.hash == "" {
			a.describe(al, o)
		}
		a.owned[rec.Name], listed[rec.Name] = o, true
		hb.Owned = append(hb.Owned, a.ownedReport(o))
	}
	for name := range a.owned {
		if !listed[name] {
			delete(a.owned, name)
		}
	}
	// Work in an allocation that is gone went with it. Nothing is reported
	// for it: the control plane sees the allocation leave this heartbeat and
	// treats the attempt as lost, which lets it plan another. Saying "failed"
	// here would end a job that only lost its nodes.
	for _, e := range a.st.Work {
		if e.Alloc == "" || e.over() || a.owned[e.Alloc] != nil {
			continue
		}
		e.State = protocol.WorkFailed
		a.logf("work %s (%s) ended with allocation %s", workKey(e.Work, e.Attempt), e.Native, e.Alloc)
	}
}

// describe connects to a running allocation and reads what it holds.
func (a *Agent) describe(al Allocator, o *ownedAlloc) {
	if o.be == nil {
		be, err := al.Within(o.Native)
		if err != nil {
			a.logf("allocation %s: cannot reach its scheduler yet: %v", o.Name, err)
			return
		}
		o.be = be
	}
	g, err := o.be.Resources(protocol.AllocCluster(a.Config.Cluster, o.Name))
	if err != nil {
		a.logf("allocation %s: resources: %v", o.Name, err)
		return
	}
	blob, err := json.Marshal(g)
	if err != nil {
		return
	}
	sum := sha256.Sum256(blob)
	o.hash, o.graph = hex.EncodeToString(sum[:]), blob
}

// ownedReport is one allocation as the heartbeat carries it. It is only
// called active once we can say what is in it.
func (a *Agent) ownedReport(o *ownedAlloc) protocol.Owned {
	r := protocol.Owned{Alloc: o.Name, Native: o.Native, State: protocol.AllocPending, ExpiresAt: o.expires}
	if o.state == protocol.AllocActive && o.hash != "" {
		r.State, r.Hash = protocol.AllocActive, o.hash
		if a.ownedKnown[o.Name] != o.hash {
			r.Graph = o.graph
		}
	}
	return r
}

// backendFor is the scheduler an attempt was submitted to.
func (a *Agent) backendFor(e *entry) Backend {
	if e.Alloc == "" {
		return a.Backend
	}
	if o := a.owned[e.Alloc]; o != nil {
		return o.be
	}
	return nil
}

func (a *Agent) active() int {
	n := 0
	for _, e := range a.st.Work {
		if !e.over() {
			n++
		}
	}
	return n
}

// poll asks the scheduler about every job still open and queues an update for
// each change.
func (a *Agent) poll() {
	for _, e := range a.st.Work {
		if e.over() || e.Native == "" {
			continue
		}
		a.refresh(e)
		a.returnIfStuck(e)
	}
}

// returnIfStuck takes a job out of the shared queue when it has waited there
// past the site's limit, so it can be handed back. The scheduler is asked to
// remove it and then asked what became of it: only a job it confirms gone is
// reported as returned. One that started in the meantime is left to run.
func (a *Agent) returnIfStuck(e *entry) {
	if a.ReturnAfter <= 0 || e.Alloc != "" || e.State != protocol.WorkPending || e.QueuedAt == nil {
		return
	}
	waited := a.now().Sub(*e.QueuedAt)
	if waited <= a.ReturnAfter {
		return
	}
	be := a.backendFor(e)
	if be == nil {
		return
	}
	if err := be.Cancel(e.Native); err != nil {
		a.logf("return %s (%s): %v", workKey(e.Work, e.Attempt), e.Native, err)
		return // asked again on the next pull
	}
	e.Returning = true
	a.logf("RETURN %s (%s): not started after %s (limit %s)", workKey(e.Work, e.Attempt), e.Native,
		waited.Round(time.Second), a.ReturnAfter)
	a.refresh(e)
}

// restart starts a failed job again at this site, as a new job in the same
// attempt, and reports that. It spends one of the starts the job's signature
// allows here, and records the intent before it submits, as an offer does.
func (a *Agent) restart(e *entry, be Backend, st JobStatus, why string) bool {
	u := a.st.Statements[e.Statement]
	if u == nil || len(e.Rendered) == 0 || u.Max <= 0 || len(u.Attempts) >= u.Max {
		return false
	}
	failed := e.Native
	u.Attempts = append(u.Attempts, -(e.Restarts + 1))
	if err := a.save(); err != nil {
		u.Attempts = u.Attempts[:len(u.Attempts)-1]
		return false
	}
	id, err := be.Submit(e.Rendered)
	if err != nil {
		a.logf("restart %s: %v", workKey(e.Work, e.Attempt), err)
		return false
	}
	now := a.now().UTC()
	e.Restarts++
	e.Native, e.State, e.QueuedAt, e.Returning = id, protocol.WorkPending, &now, false
	detail := fmt.Sprintf("started again at the site as %s (start %d of %d here)", id, len(u.Attempts), u.Max)
	if why != "" {
		detail += ": " + why
	}
	a.logf("RESTART %s: %s failed (%s); %s", workKey(e.Work, e.Attempt), failed, st.Cause, detail)
	a.send(protocol.TypeUpdate, protocol.Update{Work: e.Work, Attempt: e.Attempt, State: protocol.WorkPending,
		Native: id, Detail: detail, Cause: st.Cause, Restart: e.Restarts, At: now})
	return true
}

func (a *Agent) refresh(e *entry) {
	be := a.backendFor(e)
	if be == nil {
		return // its allocation is not known yet (we just started); reportOwned settles it
	}
	st, err := be.Status(e.Native)
	if err != nil {
		a.logf("status %s (%s): %v", workKey(e.Work, e.Attempt), e.Native, err)
		return
	}
	if st.State == e.State {
		return
	}
	up := protocol.Update{Work: e.Work, Attempt: e.Attempt, State: st.State,
		Native: e.Native, Exit: st.Exit, Detail: st.Detail, At: a.now().UTC()}
	switch {
	case e.Returning && st.State == protocol.WorkCancelled:
		// We removed it ourselves, unstarted, and the scheduler agrees.
		up.State, up.Exit = protocol.WorkReturned, nil
		up.Detail = fmt.Sprintf("not started within %s at this site", a.ReturnAfter)
		up.RetryAfterS = min(max(int(a.ReturnAfter/time.Second), 60), 3600)
	case st.State == protocol.WorkReturned:
		// The backend gave it back itself: what the job needed never came.
		up.Exit, up.RetryAfterS = nil, min(max(st.RetryAfterS, 0), 86400)
	default:
		e.Returning = false // it started, or ended some other way
	}
	if up.State == protocol.WorkFailed && e.Alloc == "" {
		// The site says what should happen next: it alone can tell a
		// program that exited badly from a node that died under it.
		decide := a.OnFailure
		if decide == nil {
			decide = DefaultOnFailure
		}
		started := 1
		if u := a.st.Statements[e.Statement]; u != nil {
			started = max(len(u.Attempts), 1)
		}
		next, why := decide(Failure{Status: st, Started: started})
		up.Cause = st.Cause
		if next == protocol.NextHere {
			// Nothing about this needs the control plane to choose: the
			// remedy is here. Start it again and say so. If that cannot be
			// done (the signature's starts are used up, or the job cannot
			// be submitted) the job is to go somewhere else.
			if a.restart(e, be, st, why) {
				return
			}
			next, why = protocol.NextElsewhere, strings.TrimPrefix(why+"; it could not be started here again", "; ")
		}
		switch next {
		case protocol.NextElsewhere:
			up.Next = next
			if why != "" {
				up.Detail = strings.TrimPrefix(up.Detail+"; "+why, "; ")
			}
			a.logf("FAILED %s (%s): advising %s: %s", workKey(e.Work, e.Attempt), e.Native, next, why)
		}
	}
	a.observeWait(e, up.State)
	e.State = up.State
	if e.State != protocol.WorkPending {
		e.QueuedAt = nil
	}
	if e.over() {
		e.Rendered = nil // nothing is left that could be started again
	}
	a.send(protocol.TypeUpdate, up)
	a.logf("work %s (%s) -> %s", workKey(e.Work, e.Attempt), e.Native, up.State)
}

// observeWait notes how long one of our jobs really waited, the first time
// it is seen to have started, beside what was predicted for it. The wait is
// measured to when the agent noticed, so it is late by up to one pull.
func (a *Agent) observeWait(e *entry, next string) {
	if e.PredictedS == nil || e.SubmittedAt == nil || e.State != protocol.WorkPending {
		return
	}
	predicted, submitted := *e.PredictedS, *e.SubmittedAt
	e.PredictedS, e.SubmittedAt = nil, nil
	if next == protocol.WorkCancelled || next == protocol.WorkReturned {
		return // it never started; nothing was learned
	}
	actual := int(a.now().Sub(submitted) / time.Second)
	if actual < 0 {
		return
	}
	a.st.WaitObs = append(a.st.WaitObs, WaitObservation{Nodes: e.Nodes, PredictedS: predicted, ActualS: min(actual, maxWaitS)})
	if over := len(a.st.WaitObs) - maxWaitObs; over > 0 {
		a.st.WaitObs = append([]WaitObservation(nil), a.st.WaitObs[over:]...)
	}
}

func (a *Agent) handle(env protocol.Envelope) {
	switch env.Type {
	case protocol.TypeOffer:
		var o protocol.Offer
		if err := json.Unmarshal(env.Body, &o); err != nil {
			a.logf("offer seq %d does not parse: %v", env.Seq, err)
			return
		}
		a.offer(o)
	case protocol.TypeCancel:
		var c protocol.Cancel
		if err := json.Unmarshal(env.Body, &c); err != nil {
			a.logf("cancel seq %d does not parse: %v", env.Seq, err)
			return
		}
		a.cancel(c)
	default:
		a.logf("ignoring message type %q (seq %d)", protocol.Clean(string(env.Type), 64), env.Seq)
	}
}

func (a *Agent) reject(o protocol.Offer, r protocol.Reason) {
	a.send(protocol.TypeReject, protocol.Reject{Work: o.Work, Attempt: o.Attempt, Reason: r})
	a.logf("REJECT %s: %s: %s", workKey(protocol.Clean(o.Work, maxWorkID), o.Attempt), r.Code, protocol.Clean(r.Detail, maxLogText))
}

// offer is the gate. Nothing reaches the scheduler without passing every
// check here, in this order: is it something we do, is it still wanted, did a
// trusted principal sign it, has that signature been used up, does local
// policy allow it.
func (a *Agent) offer(o protocol.Offer) {
	if !validWork(o.Work, o.Attempt) {
		a.logf("dropping an offer whose work id is not valid: %q", protocol.Clean(o.Work, 64))
		return
	}
	key := workKey(o.Work, o.Attempt)
	if e, seen := a.st.Work[key]; seen {
		if e.State == "submitting" {
			// We stopped between asking the scheduler and writing down its
			// answer. Submitting again could run the job twice, so this
			// attempt is given up instead.
			e.State = protocol.WorkFailed
			a.reject(o, protocol.Reason{Code: protocol.CodeInternal,
				Detail: "agent restarted during submit; a job tagged fluxq work " + key + " may exist at the site"})
		}
		return // otherwise already answered
	}
	// Paused: an offer sent before the control plane heard of it is handed
	// back. This is read again here, not taken from the last heartbeat, so a
	// pause takes effect on the very next offer.
	if Paused(a.Dir) {
		a.reject(o, protocol.Reason{Code: protocol.CodePaused, Detail: "this site's agent is paused"})
		return
	}
	if len(a.st.Work) >= maxWork {
		r := protocol.Reason{Code: protocol.CodeOverLimit, Detail: fmt.Sprintf("this agent is already tracking %d attempts", len(a.st.Work)), RetryAfterS: 300}
		a.reject(o, r)
		return
	}
	if o.Kind != protocol.KindJob {
		a.reject(o, protocol.Reason{Code: protocol.CodeUnsupported, Detail: fmt.Sprintf("kind %q is not supported by this agent", o.Kind)})
		return
	}
	// Where it goes: the site's shared queue, or an allocation held here.
	backend, site := a.Backend, a.Config.Cluster
	var into *ownedAlloc
	if o.Target != protocol.TargetShared {
		into = a.owned[o.Target]
		if into == nil || into.state != protocol.AllocActive || into.be == nil {
			a.reject(o, protocol.Reason{Code: protocol.CodeUnsupported, Detail: fmt.Sprintf("no running allocation %q here", o.Target)})
			return
		}
		backend, site = into.be, protocol.AllocCluster(a.Config.Cluster, into.Name)
	}
	now := a.now()
	if now.After(o.ExpiresAt) {
		a.reject(o, protocol.Reason{Code: protocol.CodeExpired, Detail: "offer expired before it was collected"})
		return
	}
	policy, trusted, err := LoadPolicy(PolicyPath(a.Dir)) // read every time: an edit takes effect at once
	if err != nil {
		a.reject(o, protocol.Reason{Code: protocol.CodeInternal, Detail: "site policy is unreadable"})
		a.logf("policy: %v", err)
		return
	}
	stmt, err := o.Signed.Verify(trusted, now)
	if err != nil {
		a.reject(o, protocol.Reason{Code: protocol.CodeUntrusted, Detail: err.Error()})
		return
	}
	// A job signed for the site may run in an allocation at the site: it is
	// the same agent and the same record of what has been run.
	if !stmt.AllowsSite(site) && !stmt.AllowsSite(a.Config.Cluster) {
		a.reject(o, protocol.Reason{Code: protocol.CodeUntrusted, Detail: "the signer did not name this site"})
		return
	}
	u := a.st.Statements[stmt.ID]
	if u == nil {
		u = &used{Work: o.Work, NotAfter: stmt.NotAfter}
	}
	if u.Work != o.Work {
		a.reject(o, protocol.Reason{Code: protocol.CodeUntrusted, Detail: "this signature was already used for different work (" + u.Work + ")"})
		return
	}
	if len(u.Attempts) >= stmt.MaxAttempts {
		a.reject(o, protocol.Reason{Code: protocol.CodeUntrusted, Detail: fmt.Sprintf("this signature allows %d attempts here and all are used", stmt.MaxAttempts)})
		return
	}
	if into != nil {
		err = policy.CheckOwned(stmt.Jobspec, into.expires.Sub(now))
	} else {
		err = policy.Check(stmt.Jobspec, a.active())
	}
	if err != nil {
		a.reject(o, reasonOf(err))
		return
	}
	// The job is signed by someone this site trusts and is inside its
	// policy. Only now is the site's own judgement asked, and all it can say
	// is "not now".
	nodes := 0
	if js, err := parseStrict(stmt.Jobspec); err == nil {
		nodes = js.Nodes()
		if a.Decider != nil {
			f := OfferFacts{Work: o.Work, Principal: stmt.Principal, Target: o.Target, Nodes: nodes,
				CoresPerNode: js.CoresPerNode(), GPUsPerNode: js.GPUsPerNode(),
				DurationS: int(js.Duration() / time.Second), Active: a.active()}
			f.EstWaitS, f.WaitKnown = waitFor(a.sentWait, nodes)
			if d := a.Decider.Offer(f); !d.Accept {
				detail := protocol.Clean(d.Detail, 300)
				if detail == "" {
					detail = "the site chose not to take this now"
				}
				a.reject(o, protocol.Reason{Code: protocol.CodeDeclined, Detail: detail, RetryAfterS: min(max(d.RetryAfterS, 0), 86400)})
				a.logf("DECLINE %s (%s): %s", key, a.Decider.Name(), detail)
				return
			}
		}
	}
	native, err := backend.Render(stmt.Jobspec, o.Work, o.Attempt)
	if err != nil {
		a.reject(o, protocol.Reason{Code: protocol.CodeUnsupported, Detail: "cannot render: " + err.Error()})
		return
	}
	// Spend the attempt and note the intent BEFORE submitting, so a crash
	// can never leave a submitted job that we would submit again.
	u.Attempts = append(u.Attempts, o.Attempt)
	u.Max = stmt.MaxAttempts
	a.st.Statements[stmt.ID] = u
	e := &entry{Work: o.Work, Attempt: o.Attempt, Statement: stmt.ID, State: "submitting", Rendered: native}
	if into != nil {
		e.Alloc = into.Name
	}
	a.st.Work[key] = e
	if err := a.save(); err != nil {
		delete(a.st.Work, key)
		a.reject(o, protocol.Reason{Code: protocol.CodeInternal, Detail: "cannot write agent state"})
		return
	}
	id, err := backend.Submit(native)
	if err != nil {
		e.State = protocol.WorkFailed
		a.reject(o, protocol.Reason{Code: protocol.CodeInternal, Detail: err.Error()})
		return
	}
	e.Native, e.State = id, protocol.WorkPending
	if into == nil {
		at := now
		e.QueuedAt = &at
	}
	if into == nil && nodes > 0 {
		if predicted, known := waitFor(a.baseWait, nodes); known {
			at := now
			e.Nodes, e.SubmittedAt, e.PredictedS = nodes, &at, &predicted
		}
	}
	a.send(protocol.TypeAccept, protocol.Accept{Work: o.Work, Attempt: o.Attempt, Native: id})
	a.logf("ACCEPT %s as %s (signed by %s)", key, id, stmt.Principal)
}

// cancel always complies, and always answers.
func (a *Agent) cancel(c protocol.Cancel) {
	if !validWork(c.Work, c.Attempt) {
		a.logf("dropping a cancel whose work id is not valid: %q", protocol.Clean(c.Work, 64))
		return
	}
	key := workKey(c.Work, c.Attempt)
	e, ok := a.st.Work[key]
	if !ok {
		// Never started here. Remember that, so the offer cannot be honored
		// if it somehow turns up later, and confirm. (When the record is
		// full the offer would be refused anyway.)
		if len(a.st.Work) < maxWork {
			a.st.Work[key] = &entry{Work: c.Work, Attempt: c.Attempt, State: protocol.WorkCancelled}
		}
		a.send(protocol.TypeUpdate, protocol.Update{Work: c.Work, Attempt: c.Attempt, State: protocol.WorkCancelled, At: a.now().UTC()})
		return
	}
	if e.over() || e.Native == "" {
		return // its final state was, or will be, reported by poll
	}
	if be := a.backendFor(e); be == nil {
		a.logf("cancel %s (%s): its allocation is not reachable", key, e.Native)
	} else if err := be.Cancel(e.Native); err != nil {
		a.logf("cancel %s (%s): %v", key, e.Native, err)
	}
	a.logf("CANCEL %s (%s): %s", key, e.Native, protocol.Clean(c.Reason, maxLogText))
	a.refresh(e)
}

// prune forgets finished work the control plane has heard about, and
// statements that can no longer verify anyway.
func (a *Agent) prune() {
	if len(a.st.Outbox) > 0 {
		return // something about finished work may still be unacknowledged
	}
	now := a.now()
	live := map[string]bool{}
	for id, u := range a.st.Statements {
		if now.After(u.NotAfter) {
			delete(a.st.Statements, id)
			continue
		}
		live[id] = true
	}
	for k, e := range a.st.Work {
		if e.over() && !live[e.Statement] {
			delete(a.st.Work, k)
		}
	}
}

// WaitObservations is what the agent has lately seen of its own jobs' waits
// in the shared queue, oldest first.
func (a *Agent) WaitObservations() []WaitObservation {
	return append([]WaitObservation(nil), a.st.WaitObs...)
}
