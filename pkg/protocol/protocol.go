// Package protocol is the wire format between the control plane and a site
// agent. It is transport-neutral: the pull endpoint exchanges a Batch of these
// envelopes per call, and a stream would carry the same envelopes one at a
// time.
//
// Delivery rules (both directions):
//
//   - Reliable messages (offer, cancel, accept, reject, update) are numbered
//     per agent with seq, starting at 1. Each side acknowledges the highest seq
//     it has processed; anything above the ack is sent again.
//   - Every reliable message is idempotent on (work, attempt), so a resend has
//     no further effect.
//   - A heartbeat is a snapshot, not an event. It is sent with seq 0, never
//     resent, and only the newest one (by as_of) counts.
package protocol

import (
	"encoding/json"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/converged-computing/fluxq/pkg/identity"
)

const Version = 1

type Type string

const (
	TypeHeartbeat Type = "heartbeat" // agent -> control plane
	TypeOffer     Type = "offer"     // control plane -> agent
	TypeAccept    Type = "accept"    // agent -> control plane
	TypeReject    Type = "reject"    // agent -> control plane
	TypeUpdate    Type = "update"    // agent -> control plane
	TypeCancel    Type = "cancel"    // control plane -> agent
	// TypeQuote is reserved for auctions: a site's bid for a piece of work.
	// Nothing sends it yet; the name is fixed so adding it later is not a
	// protocol change.
	TypeQuote Type = "quote"
)

// Envelope carries one message.
type Envelope struct {
	V      int             `json:"v"`
	Type   Type            `json:"type"`
	Agent  string          `json:"agent"`
	Seq    uint64          `json:"seq"`
	SentAt time.Time       `json:"sent_at"`
	Body   json.RawMessage `json:"body"`
}

// Batch is one direction of one pull: the messages plus the sender's ack.
type Batch struct {
	V        int        `json:"v"`
	Agent    string     `json:"agent"`
	Ack      uint64     `json:"ack"` // highest seq of the OTHER side's messages processed
	Messages []Envelope `json:"messages"`

	// Control plane -> agent only.
	//
	// SliceHash is the hash of the resource graph the control plane holds for
	// this agent. The agent sends the graph itself only when this differs from
	// what it has, so an unchanged cluster costs a hash per heartbeat.
	SliceHash string `json:"slice_hash,omitempty"`
	// OwnedHashes does the same for each allocation the agent reports:
	// allocation name -> hash of the graph the control plane holds for it.
	OwnedHashes        map[string]string `json:"owned_hashes,omitempty"`
	HeartbeatIntervalS int               `json:"heartbeat_interval_s,omitempty"`
}

// Pack wraps a body in an envelope.
func Pack(t Type, agent string, seq uint64, at time.Time, body any) (Envelope, error) {
	raw, err := json.Marshal(body)
	if err != nil {
		return Envelope{}, err
	}
	return Envelope{V: Version, Type: t, Agent: agent, Seq: seq, SentAt: at.UTC(), Body: raw}, nil
}

// ---- register (the one call made with the bootstrap secret) ----

type RegisterRequest struct {
	// Token is the single-use enrollment secret. It is spent by this call.
	Token        string   `json:"token"`
	AgentVersion string   `json:"agent_version"`
	Capabilities []string `json:"capabilities"`
	// PublicKey is the agent's new key. The request is signed with it, which
	// proves the caller holds the private half. From here on the key is the
	// agent's only credential; no bearer token is issued.
	PublicKey string `json:"public_key"`
}

type RegisterResponse struct {
	Agent              string   `json:"agent"`
	Cluster            string   `json:"cluster"`
	Manager            string   `json:"manager"`
	Scopes             []string `json:"scopes"`
	HeartbeatIntervalS int      `json:"heartbeat_interval_s"`
}

// Scopes an agent can hold. They are fixed at enrollment by the owner.
const (
	ScopeReport     = "report"      // send heartbeats and updates
	ScopeAcceptWork = "accept_work" // receive job offers
	ScopeAllocate   = "allocate"    // report allocations it holds as resources of their own
)

// ---- heartbeat ----

type Heartbeat struct {
	AsOf       time.Time   `json:"as_of"`
	Slice      Slice       `json:"slice"`
	Limits     Limits      `json:"limits"`
	ETABuckets []ETABucket `json:"eta_buckets,omitempty"`
	Owned      []Owned     `json:"owned,omitempty"`
	Work       []WorkState `json:"work,omitempty"`
	// Paused says the site has asked its agent to take no new work for now
	// (`fluxq agent pause`). The agent still reports, and still obeys a
	// cancel; the control plane stops offering to it until this clears.
	Paused bool `json:"paused,omitempty"`
	// PricePerNodeHour is what the site says one of its nodes costs the
	// user for an hour, in whatever unit the user counts cost in. Absent
	// when the site has not said. It is the site's statement, like its wait
	// estimate, and is used only to choose between sites.
	PricePerNodeHour *float64 `json:"price_per_node_hour,omitempty"`
}

// Slice is the user's view of the site's resources. Graph is omitted when the
// control plane already holds the graph with this hash.
type Slice struct {
	Format string          `json:"format"` // "jgf"
	Hash   string          `json:"hash"`
	Graph  json.RawMessage `json:"graph,omitempty"`
}

type Limits struct {
	Accounts []string `json:"accounts,omitempty"`
	QoS      []string `json:"qos,omitempty"`
	MaxJobs  int      `json:"max_jobs,omitempty"`
}

// ETABucket is the site's estimate of how long a job of a given size would
// wait in its queue if submitted now. The site works it out (it alone sees
// every user's jobs) and reports a few sizes on each heartbeat; the control
// plane reads the one for the smallest size at least as large as the job, and
// uses it only to choose between sites.
type ETABucket struct {
	Partition string `json:"partition,omitempty"`
	Nodes     int    `json:"nodes"`
	GPUs      int    `json:"gpus,omitempty"`
	WalltimeS int    `json:"walltime_s"`
	EstWaitS  int    `json:"est_wait_s"`
}

// Owned is one allocation the agent holds at its site: resources that are the
// user's alone until ExpiresAt. The control plane models an active one as a
// cluster of its own, allocates from it exactly, and prefers it to the shared
// queue. A heartbeat lists every allocation the agent has; one that is no
// longer listed is gone.
type Owned struct {
	Alloc     string    `json:"alloc"`  // the name the user gave it; unique at the site
	Native    string    `json:"native"` // the site scheduler's id for it
	State     string    `json:"state"`  // AllocPending | AllocActive
	ExpiresAt time.Time `json:"expires_at"`
	// Hash and Graph are the allocation's resources, sent like a slice: the
	// graph only when the control plane does not hold this hash.
	Hash  string          `json:"hash,omitempty"`
	Graph json.RawMessage `json:"graph,omitempty"`
}

const (
	AllocPending = "pending" // asked for; the site has not started it
	AllocActive  = "active"  // running; work can be sent into it
)

// AllocCluster is the fleet name of an allocation: the site, then its name.
func AllocCluster(site, alloc string) string { return site + "." + alloc }

type WorkState struct {
	Work    string `json:"work"`
	Attempt int    `json:"attempt"`
	State   string `json:"state"`
	Native  string `json:"native,omitempty"`
}

// ---- offer ----

const (
	KindJob      = "job"
	KindAllocate = "allocate"

	TargetShared = "shared"
)

// Offer proposes one attempt at one piece of work. The jobspec travels only
// inside Signed: the agent runs what the user signed, and nothing the control
// plane adds to an offer can change what that is.
type Offer struct {
	Work      string                  `json:"work"`
	Attempt   int                     `json:"attempt"`
	Kind      string                  `json:"kind"`
	Target    string                  `json:"target"`
	Signed    *identity.SignedJobspec `json:"signed"`
	ExpiresAt time.Time               `json:"expires_at"`
}

// ---- accept / reject ----

type Accept struct {
	Work    string `json:"work"`
	Attempt int    `json:"attempt"`
	Native  string `json:"native"`
}

type Reject struct {
	Work    string `json:"work"`
	Attempt int    `json:"attempt"`
	Reason  Reason `json:"reason"`
}

type Reason struct {
	Code        string `json:"code"`
	Detail      string `json:"detail,omitempty"`
	RetryAfterS int    `json:"retry_after_s,omitempty"`
}

const (
	CodeOverLimit            = "over_limit"
	CodePartitionUnavailable = "partition_unavailable"
	CodeWaitTooLong          = "wait_too_long"
	CodeUnsupported          = "unsupported"
	CodePolicy               = "policy"
	CodeExpired              = "expired"
	CodeInternal             = "internal"
	// CodeUntrusted is a signature the site will not act on: missing, forged,
	// from an unknown principal, expired, or used up. It is separate from
	// "policy" because it is the one rejection that may mean the control plane
	// itself is compromised, and an operator should be able to alert on it.
	CodeUntrusted = "untrusted"
	// CodePaused answers an offer that reached a paused agent. It is not a
	// refusal of the job: the job goes back to waiting for the site.
	CodePaused = "paused"
	// CodeDeclined: the site's policy allows the work, and the site chose
	// not to take it now (its queue is too deep, say). It is the site's
	// judgement, not a fault in the job; the work can go elsewhere.
	CodeDeclined = "declined"
	// CodeReturned: the site took the work and is handing it back unstarted
	// (see WorkReturned). Like "declined" it says nothing against the job.
	CodeReturned = "returned"
	// CodeFailedHere and CodeFailedSite: the job started at the site and
	// failed, and the site says the failure was its own and not the job's
	// (see Update.Next). After the first the job may be run at the same site
	// again; after the second it should go somewhere else.
	CodeFailedHere = "failed_here"
	CodeFailedSite = "failed_site"
)

// NotNow reports a reason that turns work away for the time being and not for
// good: the site is full, its queue is too deep, what the job needed did not
// arrive. The control plane may offer the same job to the same site again
// later. Every other reason is about the job or the site's trust in it, and
// asking again would get the same answer.
func NotNow(code string) bool {
	switch code {
	case CodeDeclined, CodeReturned, CodeOverLimit, CodeWaitTooLong, CodeFailedHere:
		return true
	}
	return false
}

// ---- update ----

// Work states as an agent reports them.
const (
	WorkPending   = "pending"
	WorkRunning   = "running"
	WorkCompleted = "completed"
	WorkFailed    = "failed"
	WorkCancelled = "cancelled"
	// WorkReturned ends an attempt the site had accepted, without the job
	// having started: it sat in the site's queue past the site's own limit,
	// or what it needed never came (a cloud with no capacity for the
	// instances). The site has removed it. The attempt is over; the job is
	// not, and goes back to the control plane to be placed again.
	WorkReturned = "returned"
)

type Update struct {
	Work    string    `json:"work"`
	Attempt int       `json:"attempt"`
	State   string    `json:"state"`
	Native  string    `json:"native,omitempty"`
	Exit    *Exit     `json:"exit,omitempty"`
	Detail  string    `json:"detail,omitempty"`
	At      time.Time `json:"at"`
	// RetryAfterS, with WorkReturned, suggests how long to leave this site
	// alone before offering it the job again. 0 leaves it to the control plane.
	RetryAfterS int `json:"retry_after_s,omitempty"`
	// Next, with WorkFailed, is what the site advises: one of the Next*
	// values. Empty is NextStop.
	Next string `json:"next,omitempty"`
	// Cause, with WorkFailed or a restart, is why the job failed as far as
	// the site can tell: "exit" (its own program), "timeout", "node"
	// (something lost under it), "alloc" (its resources could not be kept).
	// Empty is not known.
	Cause string `json:"cause,omitempty"`
	// Restart counts the times the site has itself started the job again
	// after a failure that was the site's own (see NextHere). An update that
	// raises it may take the work back from running to pending: it is the
	// same attempt, as a new job at the site (Native).
	Restart int `json:"restart,omitempty"`
}

// What a site advises when a job it started has failed. The site is the only
// one who can tell a program that exited badly from a node that died under
// it, so it says which this was, and the control plane acts on it within the
// limits it already keeps (how often a job may be placed again, and how
// often one signature may start a job at one site).
const (
	// NextStop: the failure is the job's own. Running it again would fail
	// again. The job is failed.
	NextStop = "stop"
	// NextHere: the failure was the site's, and passing. Run it here again.
	// A site that can does this itself, without asking: it starts the job
	// again and says so (Update.Restart). It sends this only when it wants
	// the control plane to do the placing.
	NextHere = "here"
	// NextElsewhere: the failure was the site's, and the job should not come
	// back. Run it somewhere else.
	NextElsewhere = "elsewhere"
)

type Exit struct {
	Code   int `json:"code"`
	Signal int `json:"signal"`
}

// ---- cancel ----

type Cancel struct {
	Work    string `json:"work"`
	Attempt int    `json:"attempt"`
	Reason  string `json:"reason,omitempty"`
}

// Clean makes text from the other side of the link safe to store, log and
// print: control and formatting characters (escape sequences, direction
// overrides) become spaces, bytes that are not text are dropped, and the
// result is cut to max bytes. Neither side trusts the other's text: an agent
// may sit on a site that was taken over, and the control plane may have been.
func Clean(s string, max int) string {
	s = strings.Map(func(r rune) rune {
		if r == utf8.RuneError || unicode.IsControl(r) || unicode.Is(unicode.Cf, r) {
			return ' '
		}
		return r
	}, s)
	s = strings.TrimSpace(s)
	if len(s) > max {
		s = s[:max]
		for len(s) > 0 && !utf8.ValidString(s) {
			s = s[:len(s)-1] // do not end in half a character
		}
		s += "..."
	}
	return s
}
