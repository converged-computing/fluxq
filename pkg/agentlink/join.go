package agentlink

// Joining by asking.
//
// A site's agent makes its own key and asks to join under a cluster name; the
// owner sees the request and approves it. Nothing secret is made in one place
// and carried to another: the key never leaves the site, and what the owner
// compares is its id, which is public. It is how an ssh key is authorised.
// (An enrollment token, link.go, is the other way in.)
//
// Anyone who can reach the control plane can ask, so asking gives nothing and
// costs little: requests are held in memory only, a bounded number at a time,
// for a bounded time, and nothing is written to the audit trail until the
// owner acts. A restart of the control plane forgets them; the agent, which
// keeps asking, simply appears again.

import (
	"crypto/ed25519"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/converged-computing/fluxq/pkg/identity"
	"github.com/converged-computing/fluxq/pkg/protocol"
)

const (
	maxJoins  = 32
	joinTTL   = 30 * time.Minute
	expectTTL = 24 * time.Hour
)

// An expectation is the owner's approval given ahead: the next agent to ask
// for the name is admitted without anyone answering. It is used once.
type expectation struct {
	principal, principalKey string
	until                   time.Time
}

// Join is a site waiting for the owner's answer.
type Join struct {
	Cluster     string    `json:"cluster"`
	Manager     string    `json:"manager"`
	Key         string    `json:"key"` // id of the key the agent made; compare it with what the agent printed
	Allocations bool      `json:"allocations"`
	Provisioner bool      `json:"provisioner,omitempty"`
	Version     string    `json:"version,omitempty"`
	AskedAt     time.Time `json:"asked_at"`

	req      protocol.JoinRequest
	pub      ed25519.PublicKey
	seen     time.Time
	admitted *protocol.RegisterResponse
}

// ErrJoinsFull is the answer when too many sites are already waiting.
var ErrJoinsFull = errors.New("too many sites are waiting to be approved; the owner must approve or deny some first")

func (l *Link) pruneJoins(now time.Time) {
	for k, j := range l.joins {
		if now.Sub(j.seen) > joinTTL {
			delete(l.joins, k)
		}
	}
}

// JoinKnown reports whether a key already has a request here, or there is
// room for one more. It changes nothing: the caller asks before it checks a
// signature from a key nobody has vouched for.
func (l *Link) JoinKnown(pub ed25519.PublicKey) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.pruneJoins(l.now())
	_, ok := l.joins[identity.KeyID(pub)]
	return ok || len(l.joins) < maxJoins
}

// Ask records a site's request to join, or answers one the owner has
// approved. The caller must already have checked that the request was signed
// by pub. An agent repeats the same call until it is admitted.
func (l *Link) Ask(req protocol.JoinRequest, pub ed25519.PublicKey) (resp protocol.RegisterResponse, admitted bool, err error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now()
	l.pruneJoins(now)
	id := identity.KeyID(pub)
	if j := l.joins[id]; j != nil {
		j.seen = now
		if j.admitted != nil {
			return *j.admitted, true, nil
		}
		return resp, false, nil
	}
	if !clusterName.MatchString(req.Cluster) {
		return resp, false, errors.New("cluster name must be lowercase letters, digits, '.', '_' or '-'")
	}
	manager := clean(req.Manager, 64)
	if manager == "" || manager == protocol.ManagerAuto {
		return resp, false, errors.New("the agent found no scheduler at its site")
	}
	if err := l.nameFree(req.Cluster); err != nil {
		return resp, false, err
	}
	for _, j := range l.joins {
		if j.Cluster == req.Cluster {
			// Not replaced: the second to ask for a name could be anyone.
			return resp, false, fmt.Errorf("another agent (key %s) is already waiting to be approved as %q; the owner must deny it first", j.Key, req.Cluster)
		}
	}
	if len(l.joins) >= maxJoins {
		return resp, false, ErrJoinsFull
	}
	if l.joins == nil {
		l.joins = map[string]*Join{}
	}
	j := &Join{Cluster: req.Cluster, Manager: manager, Key: id, Allocations: req.Allocations, Provisioner: req.Provisioner,
		Version: clean(req.AgentVersion, maxNativeLen), AskedAt: now.UTC(), req: req, pub: pub, seen: now}
	l.joins[id] = j
	// The owner said ahead of time that a site of this name would ask.
	if e, ok := l.expected[req.Cluster]; ok {
		delete(l.expected, req.Cluster)
		if now.Before(e.until) {
			if _, err := l.approve(j, e.principal, e.principalKey, "expected"); err != nil {
				delete(l.joins, id)
				return resp, false, err
			}
			return *j.admitted, true, nil
		}
	}
	if l.Logger != nil {
		l.Logger.Printf("agent-link join asked cluster=%s manager=%s key=%s (waiting for the owner)", req.Cluster, manager, id)
	}
	return resp, false, nil
}

// Joins lists the sites waiting, oldest first.
func (l *Link) Joins() []Join {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.pruneJoins(l.now())
	out := []Join{}
	for _, j := range l.joins {
		if j.admitted == nil {
			out = append(out, *j)
		}
	}
	sort.Slice(out, func(i, k int) bool { return out[i].AskedAt.Before(out[k].AskedAt) })
	return out
}

func (l *Link) waiting(cluster, key string) (*Join, error) {
	for _, j := range l.joins {
		if j.Cluster == cluster && j.admitted == nil {
			if key != "" && key != j.Key {
				return nil, fmt.Errorf("the agent waiting as %q has key %s, not %s", cluster, j.Key, key)
			}
			return j, nil
		}
	}
	return nil, fmt.Errorf("no agent is waiting to be approved as %q", cluster)
}

// Approve admits the site waiting under a cluster name. principal is the key
// id of the owner who approved and principalKey their public key, which the
// agent is told. key, when given, must be the waiting agent's.
func (l *Link) Approve(cluster, key, principal, principalKey string) (Agent, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.pruneJoins(l.now())
	j, err := l.waiting(cluster, key)
	if err != nil {
		return Agent{}, err
	}
	return l.approve(j, principal, principalKey, "approve")
}

// Expect is the owner's approval given before the site asks: an agent
// already waiting under the name is admitted now (admitted is true), and
// otherwise the next one to ask for it within a day is, with nobody
// answering. Whoever asks first gets the name, so it is for a name about to
// be used; `fluxq agents` shows the key that took it.
func (l *Link) Expect(cluster, principal, principalKey string) (a Agent, admitted bool, err error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.pruneJoins(l.now())
	if j, werr := l.waiting(cluster, ""); werr == nil {
		a, err = l.approve(j, principal, principalKey, "approve")
		return a, err == nil, err
	}
	if !clusterName.MatchString(cluster) {
		return a, false, errors.New("cluster name must be lowercase letters, digits, '.', '_' or '-'")
	}
	if err := l.nameFree(cluster); err != nil {
		return a, false, err
	}
	if l.expected == nil {
		l.expected = map[string]expectation{}
	}
	for k, e := range l.expected {
		if !l.now().Before(e.until) {
			delete(l.expected, k)
		}
	}
	if len(l.expected) >= maxJoins {
		return a, false, errors.New("too many sites are expected already")
	}
	l.expected[cluster] = expectation{principal: principal, principalKey: principalKey, until: l.now().Add(expectTTL)}
	l.audit(Record{Kind: "expect", Detail: fmt.Sprintf("cluster=%s by=%s", cluster, principal)})
	return a, false, nil
}

// Expected lists the names the owner has approved ahead and nobody has asked for yet.
func (l *Link) Expected() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := []string{}
	for k, e := range l.expected {
		if l.now().Before(e.until) {
			out = append(out, k)
		}
	}
	sort.Strings(out)
	return out
}

func (l *Link) approve(j *Join, principal, principalKey, kind string) (Agent, error) {
	scopes := []string{protocol.ScopeReport, protocol.ScopeAcceptWork}
	if j.Allocations {
		scopes = append(scopes, protocol.ScopeAllocate)
	}
	if j.Provisioner {
		scopes = append(scopes, protocol.ScopeProvision)
	}
	a, resp, err := l.admit(Enrollment{Cluster: j.Cluster, Manager: j.Manager, Scopes: scopes, Principal: principal},
		j.req.AgentVersion, j.req.Capabilities, j.pub)
	if err != nil {
		return Agent{}, err
	}
	resp.Principal = principalKey
	j.admitted = &resp
	l.audit(Record{Kind: kind, Agent: a.ID, Detail: fmt.Sprintf("cluster=%s manager=%s key=%s by=%s", a.Cluster, a.Manager, j.Key, principal)})
	return a, nil
}

// Deny forgets the site waiting under a cluster name.
func (l *Link) Deny(cluster, principal string) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	j, err := l.waiting(cluster, "")
	if err != nil {
		return err
	}
	delete(l.joins, j.Key)
	l.audit(Record{Kind: "deny", Detail: fmt.Sprintf("cluster=%s key=%s by=%s", cluster, j.Key, principal)})
	return nil
}
