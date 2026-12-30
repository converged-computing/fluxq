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
	"crypto/sha256"
	"encoding/hex"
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
	// TypeWithdraw asks for a job back that has not started (see Withdraw).
	// It is its own type, not a kind of cancel, so that an agent from
	// before it existed ignores it and leaves the job where it is.
	TypeWithdraw Type = "withdraw" // control plane -> agent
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
	OwnedHashes map[string]string `json:"owned_hashes,omitempty"`
	// SubsystemHashes does the same for what the site says of itself beyond
	// its resources: subsystem name -> hash of the graph the control plane
	// holds for it.
	SubsystemHashes map[string]string `json:"subsystem_hashes,omitempty"`
	// PreferencesHash does the same for the site's preferences: the hash
	// of the text the control plane holds, empty when it holds none.
	PreferencesHash    string `json:"preferences_hash,omitempty"`
	HeartbeatIntervalS int    `json:"heartbeat_interval_s,omitempty"`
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
	// Manager is the scheduler the agent found at its site. It is used when
	// the enrollment left that to the agent (ManagerAuto), and ignored when
	// the owner named one.
	Manager string `json:"manager,omitempty"`
}

// JoinRequest is a site asking to join with a key it made itself and no
// token: the owner approves it (POST /v1/agents/join). It is signed with the
// key it names, and the agent repeats it unchanged until it is admitted, when
// the answer is a RegisterResponse.
type JoinRequest struct {
	Cluster      string   `json:"cluster"` // the name the site asks for
	Manager      string   `json:"manager"` // the scheduler the agent found
	PublicKey    string   `json:"public_key"`
	AgentVersion string   `json:"agent_version"`
	Capabilities []string `json:"capabilities"`
	// Allocations asks to report allocations made at the site as clusters of
	// their own (ScopeAllocate). The owner sees it before approving.
	Allocations bool `json:"allocations,omitempty"`
	// Provisioner asks to join as a provisioner (ScopeProvision): an agent
	// that creates the instances a job runs on. The owner sees it too.
	Provisioner bool `json:"provisioner,omitempty"`
}

// ManagerAuto is an enrollment that does not name the site's scheduler: the
// agent finds it when it starts.
const ManagerAuto = "auto"

type RegisterResponse struct {
	Agent              string   `json:"agent"`
	Cluster            string   `json:"cluster"`
	Manager            string   `json:"manager"`
	Scopes             []string `json:"scopes"`
	HeartbeatIntervalS int      `json:"heartbeat_interval_s"`
	// Principal is the public key of the owner who approved an agent that
	// asked to join. An agent started without a principal trusts this one.
	Principal string `json:"principal,omitempty"`
}

// Scopes an agent can hold. They are fixed at enrollment by the owner.
const (
	ScopeReport     = "report"      // send heartbeats and updates
	ScopeAcceptWork = "accept_work" // receive job offers
	ScopeAllocate   = "allocate"    // report allocations it holds as resources of their own
	// ScopeProvision marks a provisioner: an agent that creates the
	// resources its work runs on. A site agent, which is responsible for a
	// cluster that already exists, never holds it.
	ScopeProvision = "provision"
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
	// Subsystems is what the site says of itself beyond its resources: its
	// software, container runtimes, network and the like, each a graph the
	// site wrote (see Subsystem). It is the whole list: one the control
	// plane holds that is not in it is dropped.
	Subsystems []Subsystem `json:"subsystems,omitempty"`
	// Preferences is what the owner of the account has written, at the
	// site, about how to submit and run work there (see Preferences).
	// Absent when the site has none: what the control plane held is dropped.
	Preferences *Preferences `json:"preferences,omitempty"`
}

// Preferences is how the owner of the account at a site wants work
// submitted and run there, in their own words: where to write and where not
// to, which queue, what to load. It is not the site's state (its resources
// and subsystems, which jobs are matched against) and nothing is matched
// against it: it is read by whoever writes a job for the site, a person or
// an agent on the user's machine. The site's agent passes on the text of a
// file in its directory (preferences.md) and does not read it. Text is sent
// like a graph: only when the control plane does not hold this hash.
type Preferences struct {
	Hash string `json:"hash"`
	Text string `json:"text,omitempty"`
}

// MaxPreferences is how long a site's preferences may be, in bytes.
const MaxPreferences = 16 << 10

// PreferencesHash is the hash a site's preferences are known by.
func PreferencesHash(text string) string {
	sum := sha256.Sum256([]byte(text))
	return hex.EncodeToString(sum[:])
}

// Subsystem is one description of a site that is matched and never allocated
// from: a job that requires lammps can go where the software graph has a
// lammps. The agent does not make these. It passes on the graphs it finds
// in its directory (subsystems/NAME.json), which the site puts there by
// whatever means it has. Graph is JGF, and is sent like a slice: only when
// the control plane does not hold this hash.
type Subsystem struct {
	Name  string          `json:"name"`
	Hash  string          `json:"hash"`
	Graph json.RawMessage `json:"graph,omitempty"`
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

// WaitFor reads the estimate for a job out of a site's buckets: among those
// for its queue (those that name no queue, where the job names none or the
// site does not report by queue; nothing, where the site reports by queue
// and has said nothing for this one), the one for the smallest size at least as large as the
// job, and of those the shortest time limit at least as long as the job's.
// A limit of zero is no limit, which is longer than any.
func WaitFor(buckets []ETABucket, nodes int, queue string, limitS int) (seconds int, known bool) {
	if queue != "" {
		named, any := false, false
		for _, b := range buckets {
			any = any || b.Partition != ""
			if b.Partition == queue {
				named = true
				break
			}
		}
		switch {
		case named:
		case any:
			return 0, false // the site reports by queue, and nothing for this one
		default:
			queue = "" // the site does not divide its report by queue
		}
	}
	covers := func(b ETABucket) bool { return b.WalltimeS == 0 || (limitS > 0 && b.WalltimeS >= limitS) }
	shorter := func(a, b ETABucket) bool { return a.WalltimeS != 0 && (b.WalltimeS == 0 || a.WalltimeS < b.WalltimeS) }
	best := -1
	for i, b := range buckets {
		if b.Partition != queue || b.Nodes < nodes || !covers(b) {
			continue
		}
		if best < 0 || b.Nodes < buckets[best].Nodes || (b.Nodes == buckets[best].Nodes && shorter(b, buckets[best])) {
			best = i
		}
	}
	if best < 0 {
		return 0, false
	}
	return buckets[best].EstWaitS, true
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
	// CodeCancelledAtSite: the job was cancelled at the site by someone
	// other than the account that runs it there (an administrator, a
	// drain). Whoever submitted it did not ask for that, so it is placed
	// again, here or elsewhere.
	CodeCancelledAtSite = "cancelled_at_site"
)

// NotNow reports a reason that turns work away for the time being and not for
// good: the site is full, its queue is too deep, what the job needed did not
// arrive. The control plane may offer the same job to the same site again
// later. Every other reason is about the job or the site's trust in it, and
// asking again would get the same answer.
func NotNow(code string) bool {
	switch code {
	case CodeDeclined, CodeReturned, CodeOverLimit, CodeWaitTooLong, CodeFailedHere, CodeCancelledAtSite:
		return true
	}
	return false
}

// Who cancelled a job at a site (Update.By).
const (
	ByOwner = "owner"
	ByOther = "other"
)

// CleanOutput makes a job's output safe to keep and to print on a terminal:
// valid UTF-8, with every control character but newline and tab removed (an
// escape sequence in a job's output must not drive the terminal of whoever
// reads it), and at most max bytes, the last ones.
func CleanOutput(s string, max int) string {
	if len(s) > max {
		s = s[len(s)-max:]
	}
	s = strings.ToValidUTF8(s, "?")
	return strings.Map(func(r rune) rune {
		if r == '\n' || r == '\t' {
			return r
		}
		if unicode.IsControl(r) || unicode.Is(unicode.Cf, r) {
			return -1
		}
		return r
	}, s)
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
	// ExpectedStart, with WorkPending, is when the site's own scheduler says
	// it will start the job, where it says so (Flux's t_estimate, Slurm's
	// StartTime). Absent: the scheduler has given no time. The agent passes
	// it on and works nothing out itself.
	ExpectedStart *time.Time `json:"expected_start,omitempty"`
	// RetryAfterS, with WorkReturned, suggests how long to leave this site
	// alone before offering it the job again. 0 leaves it to the control plane.
	RetryAfterS int `json:"retry_after_s,omitempty"`
	// Next, with WorkFailed, is what the site advises: one of the Next*
	// values. Empty is NextStop.
	Next string `json:"next,omitempty"`
	// Cause, with WorkFailed or a restart, is why the job failed as far as
	// the site can tell: "exit" (its own program), "timeout", "node"
	// (something lost under it), "alloc" (its resources could not be kept),
	// "setup" (its nodes could not be made ready; its program never ran).
	// Empty is not known.
	Cause string `json:"cause,omitempty"`
	// Output, with a job that has ended, is the end of what it wrote
	// (standard output and error together), and OutputCut says there was
	// more before it. It is a site's text: bounded and made safe to print
	// before it is kept. Absent where the site keeps output to itself.
	Output    string `json:"output,omitempty"`
	OutputCut bool   `json:"output_cut,omitempty"`
	// By, with WorkCancelled, is who cancelled the job at the site, where
	// the scheduler records it: ByOwner (the account the agent runs as,
	// which is the job's owner there) or ByOther (anyone else). Empty is
	// not known. A cancel the control plane asked for carries nothing.
	By string `json:"by,omitempty"`
	// Restart counts the times the site has itself started the job again
	// after a failure that was the site's own (see NextHere). An update that
	// raises it may take the work back from running to pending: it is the
	// same attempt, as a new job at the site (Native).
	Restart int `json:"restart,omitempty"`
	// WaitedS, with a job that has started (running, completed or failed),
	// is how long it waited in the site's queue before it did, as the
	// site's scheduler recorded it. Absent where the scheduler does not
	// say. A job can start and end between two reports, and this is then
	// the only word on its wait; the control plane never takes it for more
	// than its own clock allows.
	WaitedS *float64 `json:"waited_s,omitempty"`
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

// ---- withdraw ----

// Withdraw asks the site to give back a job it took that is still waiting
// in its shared queue, so that the control plane can place it somewhere it
// starts sooner. The agent takes the job out of the queue and reports it
// "returned", as it does for one it hands back itself. A job that has
// started, or is in an allocation, is left alone: a withdraw never stops
// work that is running.
type Withdraw struct {
	Work    string `json:"work"`
	Attempt int    `json:"attempt"`
	Reason  string `json:"reason,omitempty"`
	// RetryAfterS is how long the control plane means to leave this site
	// alone for this job; the agent says it back with the return.
	RetryAfterS int `json:"retry_after_s,omitempty"`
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
