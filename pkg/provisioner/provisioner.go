// Package provisioner is the backend of a provisioner: an agent that creates
// the resources a job runs on, where a site agent drives a scheduler that is
// already there. To the control plane it is a site like any other. It
// enrolls, pulls, checks the user's signature and its own policy, and
// reports, all through the site agent's code; what differs is behind the
// Backend interface, here.
//
// Given a job it works out the fleets that could run it, asks its cloud for
// one, and if that does not come in time lets go of whatever part of it did
// and tries another. When none is left it hands the job back, with what it
// asked for, what came and what that cost. Every try is written down
// (tries.jsonl): the record is what its next choice is made from, and data.
package provisioner

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/converged-computing/fluxq/pkg/graph"
	"github.com/converged-computing/fluxq/pkg/jobspec"
	"github.com/converged-computing/fluxq/pkg/protocol"
	"github.com/converged-computing/fluxq/pkg/siteagent"
)

// Offer is one instance type a cloud sells.
type Offer struct {
	Type         string  `json:"type"`
	Cores        int     `json:"cores"`
	GPUs         int     `json:"gpus,omitempty"`
	PricePerHour float64 `json:"price_per_hour"`
	// Seconds is how long the job the offers were measured with ran on
	// instances of this type alone; zero is not known. A fleet's time is
	// taken as its slowest type's: a tightly coupled job waits on its
	// slowest node.
	Seconds float64 `json:"seconds,omitempty"`
	// Most is the most instances of the type that can be had at once (a
	// node group's largest size); zero is not bounded here. No fleet asks
	// for more.
	Most int `json:"most,omitempty"`
}

// Group is a number of instances of one type, and Fleet the instances asked
// for together to run one job. A fleet of several groups mixes types.
type Group struct {
	Type  string `json:"type"`
	Count int    `json:"count"`
}

type Fleet []Group

func (f Fleet) String() string {
	parts := make([]string, len(f))
	for i, g := range f {
		parts[i] = fmt.Sprintf("%d x %s", g.Count, g.Type)
	}
	return strings.Join(parts, " + ")
}

func (f Fleet) Instances() int {
	n := 0
	for _, g := range f {
		n += g.Count
	}
	return n
}

// Counts is the fleet as instances by type.
func (f Fleet) Counts() map[string]int {
	m := map[string]int{}
	for _, g := range f {
		m[g.Type] += g.Count
	}
	return m
}

// Delivery is how far a request has got.
type Delivery struct {
	Asked    int `json:"asked"`
	Supplied int `json:"supplied"`
	// Ready: every instance came and the job can be run on them.
	Ready bool `json:"ready,omitempty"`
	// Refused: the cloud itself says the rest will not come. Many do not
	// say; then only the provisioner's own limit ends the wait.
	Refused bool   `json:"refused,omitempty"`
	Reason  string `json:"reason,omitempty"`
	// Short are the types the cloud says it could not supply, if it says.
	Short []string `json:"short,omitempty"`
}

// Bill is what a request cost by the time it was released.
type Bill struct {
	Seconds float64 `json:"seconds"`
	Dollars float64 `json:"dollars"`
}

// Cloud is what a provisioner asks of a provider. It is the only thing here
// that acts with the user's cloud credentials.
type Cloud interface {
	Name() string
	Offers() []Offer
	// Request asks for a fleet and returns at once with a name for the
	// request. Whether it was met is Delivery's to say.
	Request(f Fleet) (id string, err error)
	Delivery(id string) (Delivery, error)
	// Run starts the job on a fleet that is ready.
	Run(id string, job []byte) error
	Job(id string) (siteagent.JobStatus, error)
	// Release gives the instances back, whatever state the request is in,
	// and says what it cost. It is safe to call again.
	Release(id string) (Bill, error)
}

// Seller is a Cloud that can say everything it sells, whether or not each
// type is on offer at this moment (Offers leaves out what a job here holds).
// With it a provisioner can tell "no room now" from "never".
type Seller interface {
	Sells() []Offer
}

// Logs is a Cloud that keeps what a job wrote, and gives it back by the
// request the job ran on once the job is over.
type Logs interface {
	Output(request string) ([]byte, error)
}

// Try is one request the provisioner made for a job, as it turned out.
type Try struct {
	At       time.Time `json:"at"`
	Work     string    `json:"work"`
	Fleet    Fleet     `json:"fleet"`
	Asked    int       `json:"asked"`
	Supplied int       `json:"supplied"`
	// Outcome: "delivered" (the job ran on it), "refused" (the cloud said
	// no), "gave_up" (it did not all come within the limit), "cancelled".
	Outcome string `json:"outcome"`
	Reason  string `json:"reason,omitempty"`
	// Short are the types that did not come: what the cloud named, or the
	// fleet's one type.
	Short   []string `json:"short,omitempty"`
	Seconds float64  `json:"seconds"`
	Dollars float64  `json:"dollars"`
	// Chance is what the decision to ask gave the fleet's chance of coming.
	Chance float64 `json:"expected_chance,omitempty"`
	// Of a fleet that came: ReadyS from the request until the job was given
	// to it, and RunS from then until the job was over. What an estimator
	// learns a fleet's times from.
	ReadyS float64 `json:"ready_s,omitempty"`
	RunS   float64 `json:"run_s,omitempty"`
}

func (t Try) String() string {
	if t.Outcome == "delivered" {
		return fmt.Sprintf("%s: delivered ($%.2f)", t.Fleet, t.Dollars)
	}
	return fmt.Sprintf("%s: %d of %d came (%s after %.0fs, $%.2f)", t.Fleet, t.Supplied, t.Asked,
		strings.ReplaceAll(t.Outcome, "_", " "), t.Seconds, t.Dollars)
}

// Backend is a siteagent.Backend that provisions. One per agent directory.
type Backend struct {
	Cloud Cloud
	// Dir is where the jobs in hand and the record of tries are kept, so
	// that an agent stopped while it holds instances still knows of them.
	Dir string
	// Policy is the site's limit on what may be created (policy.json).
	Policy *siteagent.ProvisionPolicy
	// Strategy orders the fleets that could run a job. Nil is Cheapest.
	Strategy Strategy
	// Decider chooses between asking, waiting and handing back. Nil is
	// InOrder{Strategy}: ask down the strategy's order and never wait.
	Decider Decider
	// Estimator reads the record for what the strategy and the decider
	// expect of each fleet. Nil is Outage.
	Estimator Estimator
	// PerHour is what an hour of a job's lateness is taken to be worth
	// when the job does not say (attributes.user.value_per_hour).
	PerHour float64
	// MaxWait is the most one job is made to wait between requests, all
	// its waits together. Zero is DefaultMaxWait.
	MaxWait time.Duration
	// GiveUpAfter is how long a request may stay unmet before it is
	// released and another fleet tried. Zero is DefaultGiveUpAfter.
	GiveUpAfter time.Duration
	// MaxTries bounds the requests made for one job. Zero is DefaultMaxTries.
	MaxTries int
	Now      func() time.Time

	mu    sync.Mutex
	jobs  map[string]*held
	tries []Try
	read  bool
}

const (
	DefaultGiveUpAfter = 15 * time.Minute
	DefaultMaxTries    = 4
	DefaultMaxWait     = 30 * time.Minute
)

// held is one job the provisioner has taken.
type held struct {
	Work    string    `json:"work"`
	Job     []byte    `json:"job"` // the rendered job, as Run takes it
	Phase   string    `json:"phase"`
	Fleet   Fleet     `json:"fleet,omitempty"`
	Request string    `json:"request,omitempty"`
	Since   time.Time `json:"since,omitempty"`
	Tried   []Try     `json:"tried,omitempty"`
	Final   *final    `json:"final,omitempty"`
	// Chance is what the decision to make the request in hand expected.
	Chance float64 `json:"chance,omitempty"`
	// While waiting: until when, and the fleet to ask for then. WaitedS is
	// every wait of the job so far.
	Until   time.Time `json:"until,omitempty"`
	Plan    Fleet     `json:"plan,omitempty"`
	WaitedS float64   `json:"waited_s,omitempty"`
	// TakenAt is when the job was taken and RanAt when it was given to a
	// fleet that had come: the time between is the job's wait here.
	TakenAt time.Time `json:"taken_at,omitempty"`
	RanAt   time.Time `json:"ran_at,omitempty"`
}

const (
	// phaseWaiting holds no instances: the job waits to ask again.
	phaseWaiting = "waiting"
	phaseAsking  = "asking"
	phaseRunning = "running"
	phaseOver    = "over"
)

type final struct {
	State       string         `json:"state"`
	Exit        *protocol.Exit `json:"exit,omitempty"`
	Detail      string         `json:"detail,omitempty"`
	Cause       string         `json:"cause,omitempty"`
	RetryAfterS int            `json:"retry_after_s,omitempty"`
}

func (b *Backend) Name() string { return "provisioner" }

// Provisions marks this as a provisioner's backend (siteagent.Provisioning).
func (b *Backend) Provisions() string { return b.Cloud.Name() }

func (b *Backend) now() time.Time {
	if b.Now != nil {
		return b.Now()
	}
	return time.Now()
}

func (b *Backend) strategy() Strategy {
	if b.Strategy != nil {
		return b.Strategy
	}
	return Cheapest{}
}

func (b *Backend) decider() Decider {
	if b.Decider != nil {
		return b.Decider
	}
	return InOrder{Strategy: b.strategy()}
}

func (b *Backend) maxWait() time.Duration {
	if b.MaxWait > 0 {
		return b.MaxWait
	}
	return DefaultMaxWait
}

func (b *Backend) statePath() string     { return filepath.Join(b.Dir, "provision.json") }
func (b *Backend) decisionsPath() string { return filepath.Join(b.Dir, "decisions.jsonl") }

// decided writes a decision down.
func (b *Backend) decided(d Decision) {
	line, _ := json.Marshal(d)
	f, err := os.OpenFile(b.decisionsPath(), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		return
	}
	defer f.Close()
	_, _ = f.Write(append(line, '\n'))
}
func (b *Backend) triesPath() string { return filepath.Join(b.Dir, "tries.jsonl") }

// load reads what was written by an earlier run. Caller holds b.mu.
func (b *Backend) load() error {
	if b.read {
		return nil
	}
	b.jobs = map[string]*held{}
	if blob, err := os.ReadFile(b.statePath()); err == nil {
		if err := json.Unmarshal(blob, &b.jobs); err != nil {
			return fmt.Errorf("%s is damaged: %w", b.statePath(), err)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if blob, err := os.ReadFile(b.triesPath()); err == nil {
		for _, line := range strings.Split(string(blob), "\n") {
			var t Try
			if strings.TrimSpace(line) != "" && json.Unmarshal([]byte(line), &t) == nil {
				b.tries = append(b.tries, t)
			}
		}
	}
	b.read = true
	return nil
}

func (b *Backend) save() error {
	blob, err := json.MarshalIndent(b.jobs, "", "  ")
	if err != nil {
		return err
	}
	tmp := b.statePath() + ".tmp"
	if err := os.WriteFile(tmp, blob, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, b.statePath())
}

func (b *Backend) record(t Try) {
	b.tries = append(b.tries, t)
	line, _ := json.Marshal(t)
	f, err := os.OpenFile(b.triesPath(), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		return
	}
	defer f.Close()
	_, _ = f.Write(append(line, '\n'))
}

// Tries is every request this provisioner has made, oldest first.
func (b *Backend) Tries() []Try {
	b.mu.Lock()
	defer b.mu.Unlock()
	_ = b.load()
	return append([]Try(nil), b.tries...)
}

// allowed are the cloud's offers the site policy lets this agent create.
func (b *Backend) allowed() []Offer { return b.within(b.Cloud.Offers()) }

func (b *Backend) within(offers []Offer) []Offer {
	var out []Offer
	for _, o := range offers {
		if b.Policy.Allows(map[string]int{o.Type: 1}, o.PricePerHour) == nil {
			out = append(out, o)
		}
	}
	return out
}

// sold is everything the policy lets this agent create, in use now or not;
// false when the cloud cannot say more than what is on offer now.
func (b *Backend) sold() ([]Offer, bool) {
	s, ok := b.Cloud.(Seller)
	if !ok {
		return nil, false
	}
	return b.within(s.Sells()), true
}

// MostJobs is the most jobs this provisioner can hold at once: a job takes
// at least one type for itself, so no more than there are types it may
// create (siteagent.Bounded).
func (b *Backend) MostJobs() (int, bool) {
	all, ok := b.sold()
	return len(all), ok && len(all) > 0
}

// busyRetryS is when a job turned away for want of a free type is worth
// offering again: a fleet is given back within a minute of its job's end.
const busyRetryS = 60

// LeastPerInstance is the lowest price an hour of any instance type the
// policy lets this provisioner create: what it tells the control plane a
// node costs when its owner has set no price. A job may cost more a node
// than this (the strategy may prefer a dearer type, and the cheapest may not
// come), never less.
func (b *Backend) LeastPerInstance() (float64, bool) {
	least, any := 0.0, false
	for _, o := range b.allowed() {
		if !any || o.PricePerHour < least {
			least, any = o.PricePerHour, true
		}
	}
	return least, any
}

// Resources describes what could be created: for each instance type the
// policy allows, as many nodes of it as the policy allows at once. Nothing
// exists until a job is taken, so the control plane only ever asks whether a
// job could fit (the cluster is not enrolled as owned).
func (b *Backend) Resources(cluster string) (*graph.JGF, error) {
	offers := b.allowed()
	if len(offers) == 0 {
		// Either the policy allows none, or every node group it allows
		// holds a fleet now and is not on offer until that is given back.
		return nil, errors.New("no instance type the site policy allows is on offer now (in use by a job here, or the policy allows none)")
	}
	sort.Slice(offers, func(i, k int) bool { return offers[i].Cores > offers[k].Cores })
	groups := make([]graph.NodeSpec, 0, len(offers))
	for _, o := range offers {
		groups = append(groups, graph.NodeSpec{Count: b.Policy.MaxInstances, Cores: o.Cores, GPUs: o.GPUs})
	}
	return graph.BuildContainment(cluster, "provisioner", "agent://"+cluster, groups, nil), nil
}

type rendered struct {
	Work    string          `json:"work"`
	Attempt int             `json:"attempt"`
	Job     json.RawMessage `json:"job"`
}

// Render keeps the signed jobspec whole, tagged with the work it is, as the
// Flux backend does: what runs on the fleet is a Flux job.
func (b *Backend) Render(signed []byte, work string, attempt int) ([]byte, error) {
	job, err := siteagent.RenderFlux(signed, work, attempt)
	if err != nil {
		return nil, err
	}
	return json.Marshal(rendered{Work: work, Attempt: attempt, Job: job})
}

// Submit takes the job and makes the first request for it.
func (b *Backend) Submit(native []byte) (string, error) {
	var r rendered
	if err := json.Unmarshal(native, &r); err != nil {
		return "", err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if err := b.load(); err != nil {
		return "", err
	}
	// A job the agent starts again after a failure is a new job here too.
	base := r.Work + "#" + strconv.Itoa(r.Attempt)
	id := base
	for n := 2; b.jobs[id] != nil; n++ {
		id = base + "." + strconv.Itoa(n)
	}
	h := &held{Work: base, Job: r.Job, Phase: phaseAsking, TakenAt: b.now().UTC()}
	if _, _, _, err := b.fleets(h); err != nil {
		return "", err // nothing this provisioner may create could run it
	}
	b.jobs[id] = h
	b.next(h, nil)
	return id, b.save()
}

// fleets are the fleets that could run the job and that the policy allows,
// with the value of an hour the job is decided with and whether the user
// stated it.
func (b *Backend) fleets(h *held) (cands []Candidate, perHour float64, stated bool, err error) {
	var js jobspec.Jobspec
	if err := json.Unmarshal(h.Job, &js); err != nil {
		return nil, 0, false, err
	}
	perHour = b.PerHour
	if js.Attributes != nil && js.Attributes.User != nil {
		if v, ok := js.Attributes.User["value_per_hour"].(float64); ok && v >= 0 {
			perHour, stated = v, true
		}
	}
	why := "no instance type the site policy allows has the cores this job asks for"
	for _, c := range Fleets(js, b.allowed()) {
		if err := b.Policy.Allows(c.Fleet.Counts(), c.PricePerHour); err != nil {
			why = err.Error()
			continue
		}
		cands = append(cands, c)
	}
	if len(cands) == 0 {
		// Nothing on offer now could run it. If something this provisioner
		// may create could, and is only held by a job here, that is "not
		// now" and not a refusal of the job.
		if all, ok := b.sold(); ok {
			for _, c := range Fleets(js, all) {
				if b.Policy.Allows(c.Fleet.Counts(), c.PricePerHour) == nil {
					return nil, perHour, stated, &siteagent.NoRoom{RetryAfterS: busyRetryS,
						Detail: "every instance type that could run this job is in use by a job here"}
				}
			}
		}
		return nil, perHour, stated, errors.New(why)
	}
	return cands, perHour, stated, nil
}

func spent(tried []Try) float64 {
	d := 0.0
	for _, t := range tried {
		d += t.Dollars
	}
	return d
}

// next decides what to do for a job that has no fleet and does it: makes a
// request, sets the job to wait, or ends it as handed back. planned is the
// fleet a wait that has just ended was for.
func (b *Backend) next(h *held, planned Fleet) {
	stop := ""
	for stop == "" {
		switch {
		case len(h.Tried) >= b.maxTries():
			stop = fmt.Sprintf("%d requests made, the most this provisioner makes for one job", len(h.Tried))
			continue
		case spent(h.Tried) >= b.Policy.MaxSpendPerJob:
			stop = fmt.Sprintf("$%.2f spent on requests that were not met, and site policy allows $%.2f a job", spent(h.Tried), b.Policy.MaxSpendPerJob)
			continue
		}
		cands, perHour, stated, err := b.fleets(h)
		if err != nil {
			stop = err.Error()
			continue
		}
		waited := time.Duration(h.WaitedS * float64(time.Second))
		// What is expected of each fleet now, by the estimator: every
		// strategy and decider reads the record through it.
		rows, by, note := estimate(b.Estimator, Query{At: []time.Time{b.now()}, Fleets: cands, Tries: b.tries})
		for i := range cands {
			e := rows[0][i]
			cands[i].Est = &e
		}
		d := b.decider().Decide(Situation{Now: b.now(), Cands: cands, Tried: h.Tried, Tries: b.tries,
			PerHour: perHour, Stated: stated, Waited: waited, MayWait: max(b.maxWait()-waited, 0), Planned: planned,
			Estimator: b.Estimator})
		planned = nil
		d.At, d.Work, d.PerHour, d.Stated, d.WaitedS = b.now().UTC(), h.Work, perHour, stated, h.WaitedS
		d.Estimator, d.EstimatorNote = by, note
		if d.Action == ActWait && (d.WaitS <= 0 || time.Duration(d.WaitS*float64(time.Second)) > b.maxWait()-waited) {
			// A decider may not make a job wait longer than it may.
			d.Action, d.Reason = ActReturn, "the decider asked for a wait the job may not be made to take: "+d.Reason
		}
		b.decided(d.trimmed())
		switch d.Action {
		case ActWait:
			h.Phase, h.Fleet, h.Request = phaseWaiting, nil, ""
			h.Since, h.Until, h.Plan = b.now().UTC(), b.now().UTC().Add(time.Duration(d.WaitS*float64(time.Second))), d.Fleet
			return
		case ActAsk:
			id, err := b.Cloud.Request(d.Fleet)
			if errors.Is(err, ErrProgram) {
				// Not the cloud's answer: no fleet is tried, nothing recorded.
				stop = "this provisioner cannot reach its cloud: " + err.Error()
				continue
			}
			if err != nil {
				// Not even accepted: a try that cost nothing.
				t := Try{At: b.now().UTC(), Work: h.Work, Fleet: d.Fleet, Asked: d.Fleet.Instances(), Outcome: "refused", Reason: err.Error(), Chance: d.Chance}
				h.Tried = append(h.Tried, t)
				b.record(t)
				continue
			}
			h.Phase, h.Fleet, h.Request, h.Since, h.Chance = phaseAsking, d.Fleet, id, b.now().UTC(), d.Chance
			h.Until, h.Plan = time.Time{}, nil
			return
		default:
			stop = d.Reason
		}
	}
	parts := make([]string, len(h.Tried))
	for i, t := range h.Tried {
		parts[i] = t.String()
	}
	h.Phase, h.Fleet, h.Request = phaseOver, nil, ""
	h.Until, h.Plan = time.Time{}, nil
	h.Final = &final{State: protocol.WorkReturned, RetryAfterS: 1800,
		Detail: stop + ". Tried: " + strings.Join(parts, "; ")}
}

// waited is how long the job waited for a fleet: from when it was taken to
// when it was given to one that had come. Nil if it never was.
func (h *held) waited() *float64 {
	if h.TakenAt.IsZero() || h.RanAt.Before(h.TakenAt) {
		return nil
	}
	w := h.RanAt.Sub(h.TakenAt).Seconds()
	return &w
}

func (b *Backend) maxTries() int {
	if b.MaxTries > 0 {
		return b.MaxTries
	}
	return DefaultMaxTries
}

func (b *Backend) giveUpAfter() time.Duration {
	if b.GiveUpAfter > 0 {
		return b.GiveUpAfter
	}
	return DefaultGiveUpAfter
}

// end releases the request in hand and writes down how it turned out.
func (b *Backend) end(h *held, d Delivery, outcome string) {
	bill, err := b.Cloud.Release(h.Request)
	t := Try{At: h.Since, Work: h.Work, Fleet: h.Fleet, Asked: h.Fleet.Instances(), Supplied: d.Supplied,
		Outcome: outcome, Reason: d.Reason, Seconds: bill.Seconds, Dollars: bill.Dollars, Chance: h.Chance}
	if outcome == "delivered" && !h.RanAt.IsZero() && !h.RanAt.Before(h.Since) {
		t.ReadyS, t.RunS = h.RanAt.Sub(h.Since).Seconds(), b.now().Sub(h.RanAt).Seconds()
	}
	if outcome == "refused" || outcome == "gave_up" {
		t.Short = d.Short
		if len(t.Short) == 0 && len(h.Fleet) == 1 {
			t.Short = []string{h.Fleet[0].Type}
		}
	}
	if err != nil {
		t.Reason = strings.TrimPrefix(t.Reason+"; release: "+err.Error(), "; ")
	}
	h.Tried = append(h.Tried, t)
	b.record(t)
}

// Status moves the job on by what the cloud now says, and reports it.
func (b *Backend) Status(id string) (siteagent.JobStatus, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if err := b.load(); err != nil {
		return siteagent.JobStatus{}, err
	}
	h := b.jobs[id]
	if h == nil {
		return siteagent.JobStatus{}, fmt.Errorf("no job %s here", id)
	}
	before := h.Phase + h.Request + h.Until.String()
	st, err := b.advance(h)
	if err == nil && (h.Phase+h.Request+h.Until.String() != before || h.Phase == phaseOver) {
		err = b.save()
	}
	return st, err
}

func (b *Backend) advance(h *held) (siteagent.JobStatus, error) {
	switch h.Phase {
	case phaseWaiting:
		if !b.now().Before(h.Until) {
			h.WaitedS += b.now().Sub(h.Since).Seconds()
			b.next(h, h.Plan)
		}
	case phaseAsking:
		d, err := b.Cloud.Delivery(h.Request)
		if err != nil {
			return siteagent.JobStatus{}, err
		}
		switch {
		case d.Ready:
			if err := b.Cloud.Run(h.Request, h.Job); err != nil {
				return siteagent.JobStatus{}, err
			}
			h.Phase, h.RanAt = phaseRunning, b.now().UTC()
		case d.Refused:
			b.end(h, d, "refused")
			b.next(h, nil)
		case b.now().Sub(h.Since) >= b.giveUpAfter():
			b.end(h, d, "gave_up")
			b.next(h, nil)
		}
	case phaseRunning:
		st, err := b.Cloud.Job(h.Request)
		if err != nil {
			return siteagent.JobStatus{}, err
		}
		st.WaitedS = h.waited()
		if !st.Over() {
			return st, nil
		}
		b.end(h, Delivery{Supplied: h.Fleet.Instances()}, "delivered")
		h.Phase = phaseOver
		h.Final = &final{State: st.State, Exit: st.Exit, Detail: st.Detail, Cause: st.Cause}
	}
	if h.Phase == phaseOver {
		f := h.Final
		st := siteagent.JobStatus{State: f.State, Exit: f.Exit, Detail: f.Detail, Cause: f.Cause, RetryAfterS: f.RetryAfterS}
		if f.State == protocol.WorkCompleted || f.State == protocol.WorkFailed {
			st.WaitedS = h.waited()
		}
		return st, nil
	}
	if h.Phase == phaseRunning {
		// Just started. Not asked after here: a job already over would be
		// reported over before its fleet was released and paid for. The
		// next Status sees it in phaseRunning and ends it properly.
		// Pending, not running: the cloud has the job and says when it runs.
		return siteagent.JobStatus{State: protocol.WorkPending, Detail: "the job was given to " + h.Fleet.String()}, nil
	}
	if h.Phase == phaseWaiting {
		return siteagent.JobStatus{State: protocol.WorkPending,
			Detail: fmt.Sprintf("waiting until %s to ask %s again for %s", h.Until.Format("15:04:05Z"), b.Cloud.Name(), h.Plan)}, nil
	}
	return siteagent.JobStatus{State: protocol.WorkPending, Detail: "asking " + b.Cloud.Name() + " for " + h.Fleet.String()}, nil
}

// Output is the end of what a job wrote, at most max bytes, and whether
// there was more before it (siteagent.Outputter). The agent sends it with
// the news that the job ended, where site policy lets output leave
// (send_output). It is what the cloud kept for the request the job ran on;
// a job that never ran has none.
func (b *Backend) Output(id string, max int) ([]byte, bool, error) {
	logs, ok := b.Cloud.(Logs)
	if !ok {
		return nil, false, fmt.Errorf("%s keeps nothing of what a job wrote", b.Cloud.Name())
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if err := b.load(); err != nil {
		return nil, false, err
	}
	h := b.jobs[id]
	if h == nil {
		return nil, false, fmt.Errorf("no job %s here", id)
	}
	if h.RanAt.IsZero() || h.Request == "" {
		return nil, false, fmt.Errorf("job %s never ran here, so it wrote nothing", id)
	}
	out, err := logs.Output(h.Request)
	if err != nil {
		return nil, false, err
	}
	out, cut := siteagent.Tail(out, max)
	return out, cut, nil
}

// Wake is the first moment a job that is waiting here is to be looked at
// again; zero if none waits.
func (b *Backend) Wake() time.Time {
	b.mu.Lock()
	defer b.mu.Unlock()
	_ = b.load()
	var at time.Time
	for _, h := range b.jobs {
		if h.Phase == phaseWaiting && (at.IsZero() || h.Until.Before(at)) {
			at = h.Until
		}
	}
	return at
}

// GiveBack lets go of every fleet a job here holds, each job ending
// cancelled, and says which jobs those were. For when the agent is stopped
// for good: an agent that is only restarted takes its jobs up again.
func (b *Backend) GiveBack() ([]string, error) {
	b.mu.Lock()
	if err := b.load(); err != nil {
		b.mu.Unlock()
		return nil, err
	}
	var ids []string
	for id, h := range b.jobs {
		if h.Phase != phaseOver {
			ids = append(ids, id)
		}
	}
	b.mu.Unlock()
	sort.Strings(ids)
	var errs error
	for _, id := range ids {
		errs = errors.Join(errs, b.Cancel(id))
	}
	// And what no job holds: nodes kept warm for the next one.
	if w, ok := b.Cloud.(interface{ LetGoWarm() (int, error) }); ok {
		_, err := w.LetGoWarm()
		errs = errors.Join(errs, err)
	}
	return ids, errs
}

// Cancel lets go of whatever the job holds.
func (b *Backend) Cancel(id string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if err := b.load(); err != nil {
		return err
	}
	h := b.jobs[id]
	if h == nil || h.Phase == phaseOver {
		return nil
	}
	if h.Phase != phaseWaiting { // a job that waits holds nothing
		d, _ := b.Cloud.Delivery(h.Request)
		b.end(h, d, "cancelled")
	}
	h.Until, h.Plan = time.Time{}, nil
	h.Phase, h.Final = phaseOver, &final{State: protocol.WorkCancelled, Detail: "cancelled; its instances were released"}
	return b.save()
}
