package agentlink

import (
	"sort"
	"sync"
	"time"

	"github.com/converged-computing/fluxq/pkg/protocol"
	"github.com/converged-computing/fluxq/pkg/queue"
)

// Enrollment is a pending invitation for one site agent. Only the hash of its
// secret is kept.
type Enrollment struct {
	TokenHash string
	Cluster   string
	Manager   string
	Owned     bool
	Scopes    []string
	// Principal is the key id of the owner who issued it. One owner today;
	// recorded now so agents are already attributed when there are several.
	Principal string
	CreatedAt time.Time
	ExpiresAt time.Time
	SpentAt   *time.Time `json:",omitempty"`
}

// Agent is a registered site agent and what it last told us.
type Agent struct {
	ID           string
	Cluster      string
	Manager      string
	Owned        bool
	PublicKey    string
	Scopes       []string
	Principal    string
	Version      string
	Capabilities []string
	RegisteredAt time.Time
	Revoked      bool

	RecvSeq uint64 // highest agent seq processed
	PeerAck uint64 // highest of our seq the agent has acknowledged

	LastSeen   time.Time // last authenticated sync, by our clock
	AsOf       time.Time // newest heartbeat, by the agent's clock
	Limits     protocol.Limits
	ETABuckets []protocol.ETABucket `json:",omitempty"`
	// Price is what the agent last said a node costs for an hour; nil when
	// it has not said.
	Price *float64 `json:",omitempty"`
	// Paused is what the agent last said: the site has asked it to take no
	// new work for now.
	Paused bool `json:",omitempty"`
	// Trust is what we have seen the site do with the work it took.
	Trust Trust
}

func (a Agent) HasScope(s string) bool {
	for _, x := range a.Scopes {
		if x == s {
			return true
		}
	}
	return false
}

// Work is one attempt at one job on one agent, as the control plane tracks it.
type Work struct {
	Work    string
	Attempt int
	Agent   string
	Cluster string
	State   queue.State
	Native  string
	Note    string
	Reason  *protocol.Reason `json:",omitempty"`
	Exit    *protocol.Exit   `json:",omitempty"`

	OfferedAt time.Time
	ExpiresAt time.Time
	UpdatedAt time.Time

	// Answered: the agent itself accepted or rejected. An attempt that ended
	// without an answer (expired, lost) may still be acted on late, so it
	// needs a cancel; one the agent rejected does not.
	Answered        bool
	CancelRequested bool

	// Restarts is how many times the site has itself started this attempt
	// again, and Cause why it last failed, as the site told it.
	Restarts int    `json:",omitempty"`
	Cause    string `json:",omitempty"`

	// For the site's record (Trust): when it accepted, the wait it had
	// estimated for a job of this size when the offer was made, and whether
	// this attempt has been counted for or against it.
	AcceptedAt time.Time `json:",omitempty"`
	EstWaitS   *int      `json:",omitempty"`
	Judged     bool      `json:",omitempty"`
}

// Record is one line of the audit trail: every offer, answer and refusal.
type Record struct {
	At      time.Time
	Agent   string `json:",omitempty"`
	Kind    string
	Work    string `json:",omitempty"`
	Attempt int    `json:",omitempty"`
	Seq     uint64 `json:",omitempty"`
	Detail  string `json:",omitempty"`
	// Cluster is the agent's cluster, filled in when the line is written.
	Cluster string `json:",omitempty"`
	// Cause and Exit, on an update, are why the site says the job ended.
	Cause string         `json:",omitempty"`
	Exit  *protocol.Exit `json:",omitempty"`
}

// Store is the durable state behind a Link. The Link serializes every change,
// so an implementation only needs each call to be atomic on its own.
type Store interface {
	PutEnrollment(e Enrollment) error
	GetEnrollment(tokenHash string) (Enrollment, bool)

	PutAgent(a Agent) error
	GetAgent(id string) (Agent, bool)
	Agents() []Agent

	// The outbox holds control-plane messages the agent has not acknowledged.
	PutOutbox(agent string, env protocol.Envelope) error
	Outbox(agent string) []protocol.Envelope // ascending seq
	TrimOutbox(agent string, upto uint64) error

	PutWork(w Work) error
	GetWork(work string, attempt int) (Work, bool)

	Audit(r Record) error
	AuditTail(n int) []Record
}

// Memory is the Store for tests and the in-memory queue. Nothing survives a
// restart: agents have to be enrolled again.
type Memory struct {
	mu      sync.Mutex
	enroll  map[string]Enrollment
	agents  map[string]Agent
	outbox  map[string][]protocol.Envelope
	work    map[workKey]Work
	records []Record
}

type workKey struct {
	work    string
	attempt int
}

func NewMemory() *Memory {
	return &Memory{enroll: map[string]Enrollment{}, agents: map[string]Agent{},
		outbox: map[string][]protocol.Envelope{}, work: map[workKey]Work{}}
}

func (m *Memory) PutEnrollment(e Enrollment) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.enroll[e.TokenHash] = e
	return nil
}

func (m *Memory) GetEnrollment(h string) (Enrollment, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	e, ok := m.enroll[h]
	return e, ok
}

func (m *Memory) PutAgent(a Agent) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.agents[a.ID] = a
	return nil
}

func (m *Memory) GetAgent(id string) (Agent, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	a, ok := m.agents[id]
	return a, ok
}

func (m *Memory) Agents() []Agent {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]Agent, 0, len(m.agents))
	for _, a := range m.agents {
		out = append(out, a)
	}
	sort.Slice(out, func(i, k int) bool { return out[i].RegisteredAt.Before(out[k].RegisteredAt) })
	return out
}

func (m *Memory) PutOutbox(agent string, env protocol.Envelope) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.outbox[agent] = append(m.outbox[agent], env)
	return nil
}

func (m *Memory) Outbox(agent string) []protocol.Envelope {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]protocol.Envelope(nil), m.outbox[agent]...)
}

func (m *Memory) TrimOutbox(agent string, upto uint64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	kept := m.outbox[agent][:0:0]
	for _, e := range m.outbox[agent] {
		if e.Seq > upto {
			kept = append(kept, e)
		}
	}
	m.outbox[agent] = kept
	return nil
}

func (m *Memory) PutWork(w Work) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.work[workKey{w.Work, w.Attempt}] = w
	return nil
}

func (m *Memory) GetWork(work string, attempt int) (Work, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	w, ok := m.work[workKey{work, attempt}]
	return w, ok
}

func (m *Memory) Audit(r Record) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.records = append(m.records, r)
	return nil
}

func (m *Memory) AuditTail(n int) []Record {
	m.mu.Lock()
	defer m.mu.Unlock()
	if n <= 0 || n > len(m.records) {
		n = len(m.records)
	}
	return append([]Record(nil), m.records[len(m.records)-n:]...)
}
