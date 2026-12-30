// Package nodegroups is a provisioner's cloud for a cluster that stands
// empty: its node groups are made ahead by whoever owns the account, each of
// one instance type with a largest size, and cost nothing at zero. A fleet is
// had by scaling groups up, and given back by scaling them to zero. Nothing
// here creates a cluster or a group, so what can exist at all was decided by
// the owner, in the cloud's own terms.
//
// Two things are asked of the outside, and each is an interface: a Scaler
// (the provider: which groups there are, set a group's size, say why
// instances did not come) and a Runner (the cluster: which nodes are up, run
// a job on them). EKS is a Scaler; Kube is a Runner.
package nodegroups

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/converged-computing/fluxq/pkg/protocol"
	"github.com/converged-computing/fluxq/pkg/provisioner"
	"github.com/converged-computing/fluxq/pkg/siteagent"
)

// Group is one node group as the provider describes it.
type Group struct {
	Name string `json:"name"`
	// Type is the one instance type of the group.
	Type string `json:"type"`
	// Spot: the group's instances are bought on the Spot market.
	Spot    bool `json:"spot,omitempty"`
	Min     int  `json:"min"`
	Max     int  `json:"max"`
	Desired int  `json:"desired"`
}

// Offer is the name a provisioner knows the group's instances by: the
// instance type, with ":spot" for a Spot group.
func (g Group) Offer() string {
	if g.Spot {
		return g.Type + ":spot"
	}
	return g.Type
}

// Scaler is the provider's side of a cluster's node groups.
type Scaler interface {
	Name() string
	Groups(ctx context.Context) ([]Group, error)
	// Scale sets how many instances the group should have, and returns
	// once the provider has taken the request, not once they are there.
	Scale(ctx context.Context, group string, n int) error
	// Failures are the provider's own records of instances of the group
	// that it could not start, begun at or after a time by its clock,
	// newest first; none is no failure.
	Failures(ctx context.Context, group string, since time.Time) ([]Failure, error)
	// Selector is the label selector of the group's nodes in the cluster.
	Selector(group string) string
	// Expire has the provider itself take the group to zero at a time,
	// whatever has become of this agent by then. Said again for a group, it
	// replaces what was said before.
	Expire(ctx context.Context, group string, at time.Time) error
	// Remove takes these instances out of the group and lowers its size by
	// as many, so that none is started in their place. An instance is
	// named as its node names it to the cluster (the node's provider ID).
	// One that is already leaving, or gone, is passed over.
	Remove(ctx context.Context, group string, instances []string) error
}

// Failure is one record of the provider's that instances did not start.
type Failure struct {
	ID     string `json:"id"`
	Reason string `json:"reason"`
}

// Count is how many of a group's nodes the cluster has, how many of those
// can take work, and how many are leaving: retired, or being deleted.
type Count struct {
	Present int
	Ready   int
	Leaving int
}

// Runner is the cluster's side: its nodes, and a job on them.
type Runner interface {
	Nodes(ctx context.Context, selector string) (Count, error)
	// Claim marks the ready nodes a selector matches as a request's, so
	// that its job runs on them and on no others.
	Claim(ctx context.Context, selector, request string) error
	// Retire closes all but keep of the nodes a selector matches to work,
	// for good: no job is put on a retired node again, and it is no
	// request's. It returns every retired node that is still there, as the
	// provider knows it (the node's provider ID), so that the provider can
	// be told to remove exactly those. It is safe to call again.
	Retire(ctx context.Context, selector string, keep int) ([]string, error)
	// Start runs the job on the nodes claimed for the request, one node an
	// instance. It is safe to call again.
	// Start runs the job on the request's nodes: instances of them, the
	// smallest with cores cores (0: not known).
	Start(ctx context.Context, request string, job []byte, instances, cores int) error
	Status(ctx context.Context, request string) (siteagent.JobStatus, error)
	Log(ctx context.Context, request string) (string, error)
	// Stop removes the job, running or not. It is safe to call again.
	Stop(ctx context.Context, request string) error
}

// request is one fleet asked for, as it is kept on disk between calls and
// across a restart of the agent.
type request struct {
	ID    string            `json:"id"`
	Fleet provisioner.Fleet `json:"fleet"`
	// Groups names the node group each of the fleet's types comes from, and
	// Price what an instance of each costs an hour.
	Groups map[string]string  `json:"groups"`
	Price  map[string]float64 `json:"price"`

	RequestedAt time.Time `json:"requested_at"`
	// ScaledAt: the groups were told their sizes. Billing starts here.
	ScaledAt time.Time `json:"scaled_at,omitzero"`
	// ExpiresAt: when the provider takes the groups to zero by itself.
	ExpiresAt  time.Time `json:"expires_at,omitzero"`
	ScaleError string    `json:"scale_error,omitempty"`
	// Before are the failures the provider already had on record for the
	// groups when they were scaled: an earlier fleet's, not this one's.
	// Told apart by name and not by time, since this machine's clock and
	// the provider's need not agree.
	Before    []string  `json:"failures_before,omitempty"`
	ReadyAt   time.Time `json:"ready_at,omitzero"`
	StartedAt time.Time `json:"started_at,omitzero"`
	EndedAt   time.Time `json:"ended_at,omitzero"`
	// IdleSince: since when the job, given to the cluster, has not been
	// running. Zero while it runs.
	IdleSince time.Time `json:"idle_since,omitzero"`
	// Releasing: the fleet was let go, and a group may still have to be
	// told so. Released: every group was.
	Releasing bool              `json:"releasing,omitempty"`
	Released  bool              `json:"released,omitempty"`
	Bill      *provisioner.Bill `json:"bill,omitempty"`

	// WarmSince: the job is over and paid for, and its nodes are kept until
	// WarmUntil for a job that can use them (see Cloud.Warm). WarmSeconds
	// and WarmDollars are what standing so cost, once it ended, and TakenBy
	// the request that got the nodes, if one did.
	WarmSince   time.Time `json:"warm_since,omitzero"`
	WarmUntil   time.Time `json:"warm_until,omitzero"`
	WarmSeconds float64   `json:"warm_seconds,omitempty"`
	WarmDollars float64   `json:"warm_dollars,omitempty"`
	TakenBy     string    `json:"taken_by,omitempty"`
	// Kept are the groups whose nodes this request took over from a warm
	// one: they are not waited on to empty before it is scaled.
	Kept []string `json:"kept,omitempty"`
	// Extra is, for a group taken over with more warm nodes than this
	// request asks for, how many are let go: the rest are kept.
	Extra map[string]int `json:"extra,omitempty"`
}

// warm: the request's job is over and its nodes stand for the next.
func (r *request) warm() bool {
	return !r.WarmSince.IsZero() && !r.Releasing && !r.Released
}

// Cloud is a provisioner.Cloud over a cluster's node groups.
type Cloud struct {
	Scaler Scaler
	Runner Runner
	// Dir holds a directory a request: its state, and its job's output.
	Dir string
	// Types are what the owner says of each type on offer: its cores, its
	// price, how long the measured job ran on it. A group whose type is not
	// here is not offered, and a type with no group is not either.
	Types []provisioner.Offer
	Now   func() time.Time
	// Timeout bounds one call to the provider or the cluster (30 s). Poll
	// is how often a group's old nodes are looked for before it is scaled
	// (5 s), and Drain how long they are given to leave (10 minutes).
	Timeout time.Duration
	Poll    time.Duration
	Drain   time.Duration
	// Retry is how often a group that could not be scaled down is tried
	// again (30 s). It is tried until it is.
	Retry time.Duration
	// Life is the longest a fleet is kept (2 hours). The provider is told
	// to take a fleet's groups to zero that long after they are scaled, so
	// that a fleet ends even if this agent, or the machine it is on, does
	// not live to release it. A job still running then loses its nodes.
	Life time.Duration
	// Stall is how long a job given to the cluster may go without running
	// (10 minutes) before it is ended as failed for its nodes: one that
	// never starts, or whose pods went with a node and did not come back.
	Stall time.Duration
	// Warm is how long a fleet's nodes are kept after its job is over, for
	// the next job that asks for that type (0: they go at once, and every
	// job waits for its own instances to start). A job that asks for as
	// many or more takes them over and is billed from then; one that asks
	// for fewer has them let go first. The time they stand unused is not on
	// any job's bill: it is written to warm.jsonl in Dir. Only a fleet of
	// one type that was all there is kept, and the provider is told to take
	// it back two minutes after, should this agent not be there to.
	Warm time.Duration

	mu     sync.Mutex
	groups map[string]Group // by Offer()
	reqs   map[string]*request
	work   map[string]*task // what runs in the background for a request
	n      int
}

type task struct {
	cancel context.CancelFunc
	done   chan struct{}
}

var _ provisioner.Cloud = (*Cloud)(nil)

func (c *Cloud) now() time.Time {
	if c.Now != nil {
		return c.Now()
	}
	return time.Now()
}

func orElse(d, def time.Duration) time.Duration {
	if d > 0 {
		return d
	}
	return def
}

func (c *Cloud) ctx() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), orElse(c.Timeout, 30*time.Second))
}

// Open reads the cluster's groups and takes up again whatever an earlier
// run of the agent left: a fleet not yet scaled is scaled, and one let go
// but not yet scaled down is.
func (c *Cloud) Open(ctx context.Context) error {
	if c.Scaler == nil || c.Runner == nil || c.Dir == "" {
		return errors.New("a node-group cloud needs a scaler, a runner and a directory")
	}
	gs, err := c.Scaler.Groups(ctx)
	if err != nil {
		return fmt.Errorf("%s: %w", c.Scaler.Name(), err)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.groups, c.reqs, c.work = map[string]Group{}, map[string]*request{}, map[string]*task{}
	for _, g := range gs {
		if old, dup := c.groups[g.Offer()]; dup {
			return fmt.Errorf("node groups %s and %s both sell %s: one group a type", old.Name, g.Name, g.Offer())
		}
		c.groups[g.Offer()] = g
	}
	if err := os.MkdirAll(c.Dir, 0o700); err != nil {
		return err
	}
	entries, err := os.ReadDir(c.Dir)
	if err != nil {
		return err
	}
	for _, e := range entries {
		raw, err := os.ReadFile(filepath.Join(c.Dir, e.Name(), "request.json"))
		if err != nil {
			continue // not a request's directory
		}
		var r request
		if err := json.Unmarshal(raw, &r); err != nil || r.ID != e.Name() {
			return fmt.Errorf("%s: not a request this cloud wrote", filepath.Join(c.Dir, e.Name(), "request.json"))
		}
		c.reqs[r.ID] = &r
		switch {
		case r.Released:
		case r.Releasing:
			c.background(r.ID, c.scaleDown)
		case r.warm():
			c.background(r.ID, c.keepWarm)
		case r.ScaledAt.IsZero() && r.ScaleError == "":
			c.background(r.ID, c.scaleUp)
		}
	}
	return nil
}

func (c *Cloud) Name() string { return c.Scaler.Name() }

// Offers are the types that have both a group and a price, each with the
// group's largest size as the most that can be asked for. A group that
// holds a fleet now is not offered until it is given back: a group is one
// fleet's at a time, and that is not the provider refusing. A group whose
// nodes are kept warm is offered: they are there for whoever asks.
func (c *Cloud) Offers() []provisioner.Offer { return c.offers(false) }

// Sells is Offers with the groups that hold a fleet now left in: everything
// this cluster could give, were it all free (provisioner.Seller).
func (c *Cloud) Sells() []provisioner.Offer { return c.offers(true) }

func (c *Cloud) offers(heldToo bool) []provisioner.Offer {
	c.mu.Lock()
	defer c.mu.Unlock()
	held := map[string]bool{}
	for _, r := range c.reqs {
		if !heldToo && !r.Released && !r.warm() {
			for _, name := range r.Groups {
				held[name] = true
			}
		}
	}
	var out []provisioner.Offer
	for _, o := range c.Types {
		if g, ok := c.groups[o.Type]; ok && g.Max > 0 && !held[g.Name] {
			o.Most = g.Max
			out = append(out, o)
		}
	}
	return out
}

// Unmatched are the types with a price and no group, and the groups with no
// price: neither is offered. For whoever sets the provisioner up.
func (c *Cloud) Unmatched() (types, groups []string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	priced := map[string]bool{}
	for _, o := range c.Types {
		priced[o.Type] = true
		if _, ok := c.groups[o.Type]; !ok {
			types = append(types, o.Type)
		}
	}
	for offer, g := range c.groups {
		if !priced[offer] {
			groups = append(groups, g.Name+" ("+offer+")")
		}
	}
	sort.Strings(types)
	sort.Strings(groups)
	return types, groups
}

func (c *Cloud) save(r *request) error {
	dir := filepath.Join(c.Dir, r.ID)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	raw, err := json.MarshalIndent(r, "", " ")
	if err != nil {
		return err
	}
	tmp := filepath.Join(dir, "request.json.new")
	if err := os.WriteFile(tmp, raw, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, filepath.Join(dir, "request.json"))
}

func (c *Cloud) get(id string) (*request, error) {
	r := c.reqs[id]
	if r == nil {
		return nil, fmt.Errorf("%s has no request %s", c.Name(), id)
	}
	return r, nil
}

// background runs f for a request until it returns or the request's work is
// stopped. The caller holds c.mu.
func (c *Cloud) background(id string, f func(ctx context.Context, id string)) {
	ctx, cancel := context.WithCancel(context.Background())
	t := &task{cancel: cancel, done: make(chan struct{})}
	c.work[id] = t
	go func() {
		defer close(t.done)
		f(ctx, id)
	}()
}

// halt stops a request's background work and waits for it. The caller does
// not hold c.mu.
func (c *Cloud) halt(id string) {
	c.mu.Lock()
	t := c.work[id]
	delete(c.work, id)
	c.mu.Unlock()
	if t != nil {
		t.cancel()
		<-t.done
	}
}

// Request asks for a fleet and returns at once. The groups are scaled in
// the background, since a group that held the fleet before this one must
// first be empty: a node counts as this fleet's only if it came for it.
func (c *Cloud) Request(f provisioner.Fleet) (string, error) {
	if f.Instances() < 1 {
		return "", errors.New("an empty fleet")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.groups == nil {
		return "", errors.New("the node-group cloud was not opened")
	}
	var taken []*request
	price := map[string]float64{}
	for _, o := range c.Types {
		price[o.Type] = o.PricePerHour
	}
	r := &request{Fleet: f, Groups: map[string]string{}, Price: map[string]float64{}, RequestedAt: c.now().UTC()}
	for _, g := range f {
		grp, ok := c.groups[g.Type]
		p, priced := price[g.Type]
		switch {
		case !ok || !priced:
			return "", fmt.Errorf("%s has no node group that sells %s", c.Name(), g.Type)
		case g.Count < 1 || r.Groups[g.Type] != "":
			return "", fmt.Errorf("a fleet names each type once, with a count: %s", f)
		case g.Count > grp.Max:
			return "", fmt.Errorf("node group %s holds %d at most, and %d %s were asked for", grp.Name, grp.Max, g.Count, g.Type)
		}
		for _, other := range c.reqs {
			if other.Released {
				continue
			}
			for _, name := range other.Groups {
				if name != grp.Name {
					continue
				}
				if !other.warm() {
					return "", fmt.Errorf("node group %s is held by request %s", grp.Name, other.ID)
				}
				// Warm nodes: this request's now. Where there are more than
				// it asks for, it keeps what it needs and the rest go.
				taken = append(taken, other)
				if extra := other.Fleet[0].Count - g.Count; extra > 0 {
					if r.Extra == nil {
						r.Extra = map[string]int{}
					}
					r.Extra[grp.Name] = extra
				}
			}
		}
		r.Groups[g.Type], r.Price[g.Type] = grp.Name, p
	}
	c.n++
	// A name Kubernetes takes for an object and for a label's value.
	r.ID = fmt.Sprintf("r%s-%d", strings.ToLower(r.RequestedAt.Format("20060102T150405")), c.n)
	for c.reqs[r.ID] != nil {
		c.n++
		r.ID = fmt.Sprintf("r%s-%d", strings.ToLower(r.RequestedAt.Format("20060102T150405")), c.n)
	}
	for _, w := range taken {
		r.Kept = append(r.Kept, w.Groups[w.Fleet[0].Type])
	}
	if err := c.save(r); err != nil {
		return "", err
	}
	// The warm nodes are this request's from here: what held them is over,
	// and its group is not scaled down.
	for _, w := range taken {
		how := "taken by " + r.ID
		if n := r.Extra[w.Groups[w.Fleet[0].Type]]; n > 0 {
			how += fmt.Sprintf(", which kept %d of %d", w.Fleet[0].Count-n, w.Fleet[0].Count)
		}
		c.cooled(w, how)
		w.TakenBy, w.Released = r.ID, true
		if err := c.save(w); err != nil {
			return "", err
		}
		if t := c.work[w.ID]; t != nil {
			delete(c.work, w.ID)
			t.cancel() // it looks at the request again before it does anything
		}
	}
	c.reqs[r.ID] = r
	c.background(r.ID, c.scaleUp)
	return r.ID, nil
}

// cooled writes down what a request's nodes cost while they stood warm, and
// how that ended. The caller holds c.mu.
func (c *Cloud) cooled(r *request, how string) {
	g := r.Fleet[0]
	r.WarmSeconds = c.now().Sub(r.WarmSince).Seconds()
	r.WarmDollars = r.Price[g.Type] * float64(g.Count) * r.WarmSeconds / 3600
	line, _ := json.Marshal(map[string]any{"request": r.ID, "group": r.Groups[g.Type], "type": g.Type, "count": g.Count,
		"since": r.WarmSince, "seconds": r.WarmSeconds, "dollars": r.WarmDollars, "ended": how})
	if f, err := os.OpenFile(filepath.Join(c.Dir, "warm.jsonl"), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600); err == nil {
		_, _ = f.Write(append(line, '\n'))
		_ = f.Close()
	}
}

// letGo ends a request's warm nodes now. The caller does not hold c.mu.
func (c *Cloud) letGo(id, how string) error {
	c.halt(id)
	c.mu.Lock()
	r := c.reqs[id]
	if r == nil || !r.warm() {
		c.mu.Unlock()
		return nil
	}
	c.cooled(r, how)
	r.Releasing = true
	err := c.save(r)
	c.mu.Unlock()
	if err == nil {
		err = c.down(context.Background(), id)
	}
	if err != nil {
		c.mu.Lock()
		c.background(id, c.scaleDown)
		c.mu.Unlock()
		return fmt.Errorf("warm nodes of request %s are not yet given back, and it is being tried again: %w", id, err)
	}
	return nil
}

// LetGoWarm ends every fleet that stands warm. For when the agent is
// stopped for good.
func (c *Cloud) LetGoWarm() (int, error) {
	c.mu.Lock()
	var ids []string
	for id, r := range c.reqs {
		if r.warm() {
			ids = append(ids, id)
		}
	}
	c.mu.Unlock()
	sort.Strings(ids)
	var errs error
	for _, id := range ids {
		errs = errors.Join(errs, c.letGo(id, "the agent gave everything back"))
	}
	return len(ids), errs
}

// keepWarm lets a request's warm nodes go when their time is up, unless a
// request has taken them by then.
func (c *Cloud) keepWarm(ctx context.Context, id string) {
	for {
		c.mu.Lock()
		r := c.reqs[id]
		if r == nil || !r.warm() {
			c.mu.Unlock()
			return
		}
		if !c.now().Before(r.WarmUntil) {
			c.cooled(r, "its time was up")
			r.Releasing = true
			_ = c.save(r)
			c.mu.Unlock()
			c.scaleDown(ctx, id)
			return
		}
		c.mu.Unlock()
		if wait(ctx, orElse(c.Poll, 5*time.Second)) {
			return
		}
	}
}

// recent is how far back the provider's record of failures is read: well
// over any difference between two clocks.
const recent = time.Hour

// wait sleeps, and says whether the work was stopped meanwhile.
func wait(ctx context.Context, d time.Duration) bool {
	select {
	case <-ctx.Done():
		return true
	case <-time.After(d):
		return false
	}
}

// scaleUp waits for the request's groups to be empty, then sets their sizes.
func (c *Cloud) scaleUp(ctx context.Context, id string) {
	c.mu.Lock()
	r := c.reqs[id]
	groups := map[string]int{}
	for _, g := range r.Fleet {
		groups[r.Groups[g.Type]] = g.Count
	}
	kept := slices.Clone(r.Kept)
	extra := maps.Clone(r.Extra)
	c.mu.Unlock()
	fail := func(why string) {
		c.mu.Lock()
		defer c.mu.Unlock()
		r.ScaleError = why
		_ = c.save(r)
	}
	// Nodes taken over were to be taken back by the provider minutes from
	// now: first of all, not while this request has them.
	for _, name := range kept {
		cctx, cancel := context.WithTimeout(ctx, orElse(c.Timeout, 30*time.Second))
		err := c.Scaler.Expire(cctx, name, c.now().Add(orElse(c.Life, 2*time.Hour)).UTC())
		cancel()
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			fail(fmt.Sprintf("node group %s, whose nodes were kept, could not be given a later time to end: %v", name, err))
			return
		}
		// More warm nodes than asked for: all but what is needed are
		// retired and removed by name. The job is placed on the rest, which
		// are there already.
		if extra[name] > 0 {
			if err := c.retire(ctx, name, groups[name]); err != nil {
				if ctx.Err() == nil {
					fail(fmt.Sprintf("node group %s had %d warm nodes more than asked for, and they could not be let go: %v", name, extra[name], err))
				}
				return
			}
		}
	}
	deadline := time.Now().Add(orElse(c.Drain, 10*time.Minute))
	for {
		left, last := "", error(nil)
		for name := range groups {
			if slices.Contains(kept, name) {
				continue // its nodes were kept for this
			}
			cctx, cancel := context.WithTimeout(ctx, orElse(c.Timeout, 30*time.Second))
			n, err := c.Runner.Nodes(cctx, c.Scaler.Selector(name))
			cancel()
			if err != nil {
				last = err
			} else if n.Present > n.Leaving {
				// Nodes that are not this request's and are not leaving:
				// an earlier fleet's that could not be retired. Waited on,
				// so that the job is not put on one. Nodes that are
				// leaving take no work and are not waited on.
				left = name
			}
		}
		if ctx.Err() != nil {
			return
		}
		if left == "" && last == nil {
			break
		}
		if time.Now().After(deadline) {
			if last != nil {
				fail("the cluster could not be asked for its nodes: " + last.Error())
			} else {
				fail("nodes of an earlier fleet did not leave node group " + left)
			}
			return
		}
		if wait(ctx, orElse(c.Poll, 5*time.Second)) {
			return
		}
	}
	var before []string
	for name := range groups {
		cctx, cancel := context.WithTimeout(ctx, orElse(c.Timeout, 30*time.Second))
		old, err := c.Scaler.Failures(cctx, name, c.now().Add(-recent))
		cancel()
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			fail(fmt.Sprintf("node group %s could not be asked for its record: %v", name, err))
			return
		}
		for _, f := range old {
			before = append(before, f.ID)
		}
	}
	// Its end first: no fleet is asked for that the provider has not been
	// told when to take back.
	expires := c.now().Add(orElse(c.Life, 2*time.Hour)).UTC()
	for name := range groups {
		cctx, cancel := context.WithTimeout(ctx, orElse(c.Timeout, 30*time.Second))
		err := c.Scaler.Expire(cctx, name, expires)
		cancel()
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			fail(fmt.Sprintf("node group %s could not be given a time to end, and is not scaled without one: %v", name, err))
			return
		}
	}
	c.mu.Lock()
	r.ScaledAt, r.Before, r.ExpiresAt = c.now().UTC(), before, expires
	err := c.save(r)
	c.mu.Unlock()
	if err != nil {
		fail(err.Error())
		return
	}
	for name, n := range groups {
		cctx, cancel := context.WithTimeout(ctx, orElse(c.Timeout, 30*time.Second))
		err := c.Scaler.Scale(cctx, name, n)
		cancel()
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			fail(fmt.Sprintf("node group %s could not be scaled to %d: %v", name, n, err))
			return
		}
	}
}

// retire closes all but keep of a group's nodes to work and has the
// provider remove exactly those, trying the provider a few times: it turns
// a request away while it is busy with the group.
func (c *Cloud) retire(ctx context.Context, group string, keep int) error {
	cctx, cancel := context.WithTimeout(ctx, orElse(c.Timeout, 30*time.Second))
	ids, err := c.Runner.Retire(cctx, c.Scaler.Selector(group), keep)
	cancel()
	if err != nil {
		return fmt.Errorf("its nodes could not be retired: %w", err)
	}
	if len(ids) == 0 {
		return nil
	}
	for try := 1; ; try++ {
		cctx, cancel := context.WithTimeout(ctx, orElse(c.Timeout, 30*time.Second))
		err = c.Scaler.Remove(cctx, group, ids)
		cancel()
		if err == nil || try == 3 || ctx.Err() != nil {
			return err
		}
		if wait(ctx, orElse(c.Poll, 5*time.Second)) {
			return ctx.Err()
		}
	}
}

// counts are the request's ready nodes by type, none over what was asked.
func (c *Cloud) counts(r *request) (map[string]int, error) {
	out := map[string]int{}
	for _, g := range r.Fleet {
		ctx, cancel := c.ctx()
		n, err := c.Runner.Nodes(ctx, c.Scaler.Selector(r.Groups[g.Type]))
		cancel()
		if err != nil {
			return nil, err
		}
		out[g.Type] = min(n.Ready, g.Count)
	}
	return out, nil
}

// Delivery says how far a request has got. It is refused when the provider
// says so: a group that could not be scaled, or instances it could not
// start since the groups were scaled.
func (c *Cloud) Delivery(id string) (provisioner.Delivery, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	r, err := c.get(id)
	if err != nil {
		return provisioner.Delivery{}, err
	}
	d := provisioner.Delivery{Asked: r.Fleet.Instances()}
	if r.Released || r.Releasing || r.warm() {
		return d, fmt.Errorf("request %s was released", id)
	}
	if r.ScaleError != "" {
		d.Refused, d.Reason = true, r.ScaleError
		return d, nil
	}
	if r.ScaledAt.IsZero() {
		return d, nil // an earlier fleet's nodes are still leaving
	}
	got, err := c.counts(r)
	if err != nil {
		return d, err
	}
	short := false
	for _, g := range r.Fleet {
		d.Supplied += got[g.Type]
		short = short || got[g.Type] < g.Count
	}
	if !short {
		for _, g := range r.Fleet {
			ctx, cancel := c.ctx()
			err := c.Runner.Claim(ctx, c.Scaler.Selector(r.Groups[g.Type]), r.ID)
			cancel()
			if err != nil {
				return d, err
			}
		}
		if r.ReadyAt.IsZero() {
			r.ReadyAt = c.now().UTC()
			if err := c.save(r); err != nil {
				return d, err
			}
		}
		d.Ready = true
		return d, nil
	}
	var why []string
	for _, g := range r.Fleet {
		if got[g.Type] >= g.Count {
			continue
		}
		ctx, cancel := c.ctx()
		fails, err := c.Scaler.Failures(ctx, r.Groups[g.Type], r.ScaledAt.Add(-recent))
		cancel()
		if err != nil {
			return d, err
		}
		for _, f := range fails {
			if !slices.Contains(r.Before, f.ID) {
				why = append(why, g.Type+": "+f.Reason)
				d.Short = append(d.Short, g.Type)
				break
			}
		}
	}
	if len(why) > 0 {
		d.Refused, d.Reason = true, strings.Join(why, "; ")
	}
	return d, nil
}

// Run starts the job on a fleet that is ready.
func (c *Cloud) Run(id string, job []byte) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	r, err := c.get(id)
	if err != nil {
		return err
	}
	if r.ReadyAt.IsZero() || r.Released || r.Releasing || r.warm() {
		return fmt.Errorf("request %s has no fleet ready to run on", id)
	}
	if err := os.WriteFile(filepath.Join(c.Dir, id, "job.json"), job, 0o600); err != nil {
		return err
	}
	ctx, cancel := c.ctx()
	defer cancel()
	// The cores of the fleet's smallest instance: what a pod is sized by.
	cores := 0
	for _, g := range r.Fleet {
		for _, o := range c.Types {
			if o.Type == g.Type && (cores == 0 || o.Cores < cores) {
				cores = o.Cores
			}
		}
	}
	if err := c.Runner.Start(ctx, id, job, r.Fleet.Instances(), cores); err != nil {
		return err
	}
	if r.StartedAt.IsZero() {
		r.StartedAt = c.now().UTC()
	}
	return c.save(r)
}

// fluxException is Flux saying in a job's output that it ended the job: an
// exception of severity 0, which is always the end of a job.
var fluxException = regexp.MustCompile(`(?m)job\.exception: type=(\S+) severity=0 ?(.*)$`)

// endedByFlux finds that in a job's output, and what the job failed of: the
// node under it, the time it asked for, or something of its own.
func endedByFlux(out string) (cause, why string, ok bool) {
	m := fluxException.FindStringSubmatch(out)
	if m == nil {
		return "", "", false
	}
	why = strings.TrimSpace(m[1] + ": " + strings.TrimSpace(m[2]))
	switch {
	case m[1] == "timeout":
		return siteagent.CauseTimeout, why, true
	case strings.Contains(m[2], "node failure") || strings.Contains(m[2], "lost contact"):
		return siteagent.CauseNode, why, true
	}
	return siteagent.CauseExit, why, true
}

// Job says how the job is doing. When it is over its output is kept in the
// request's directory, since the fleet it ran on is about to go.
func (c *Cloud) Job(id string) (siteagent.JobStatus, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	r, err := c.get(id)
	if err != nil {
		return siteagent.JobStatus{}, err
	}
	ctx, cancel := c.ctx()
	defer cancel()
	st, err := c.Runner.Status(ctx, id)
	if err != nil {
		return st, err
	}
	var out string
	have := false
	if st.Over() {
		// The output as it was kept the first time, or from the cluster.
		if b, err := os.ReadFile(filepath.Join(c.Dir, id, "job.out")); err == nil {
			out, have = string(b), true
		} else if o, err := c.Runner.Log(ctx, id); err == nil {
			out, have = o, true
		}
	}
	if st.State == protocol.WorkCompleted {
		// The lead pod can exit 0 for a job Flux ended: its output says so.
		if cause, why, ok := endedByFlux(out); ok {
			st = siteagent.JobStatus{State: protocol.WorkFailed, Exit: &protocol.Exit{Code: 1}, Cause: cause,
				Detail: "Flux ended the job: " + why}
		}
	}
	if st.State == protocol.WorkFailed && st.Cause == siteagent.CauseExit {
		// A job that fails as a node of its fleet goes failed for that, not
		// for its own program: Flux ends it when it loses a broker.
		if got, err := c.counts(r); err == nil {
			for _, g := range r.Fleet {
				if got[g.Type] < g.Count {
					st.Cause = siteagent.CauseNode
					st.Detail += fmt.Sprintf("; %d of %d %s were still there", got[g.Type], g.Count, g.Type)
					if !r.ExpiresAt.IsZero() && !c.now().Before(r.ExpiresAt) {
						st.Detail += fmt.Sprintf(" (the fleet reached the end of its life, %s)", orElse(c.Life, 2*time.Hour))
					}
				}
			}
		}
	}
	if !st.Over() {
		st = c.stuck(r, st)
	}
	if st.Over() && r.EndedAt.IsZero() {
		if have {
			_ = os.WriteFile(filepath.Join(c.Dir, id, "job.out"), []byte(out), 0o600)
		}
		r.EndedAt = c.now().UTC()
		if err := c.save(r); err != nil {
			return st, err
		}
	}
	return st, nil
}

// stuck ends a job that cannot end by itself: its fleet has lost a node (a
// Spot instance taken back takes its pods with it, and what the cluster
// puts in their place waits for a node that is not coming), or it has not
// been running for longer than Stall. Failed for the node, so that whoever
// sent it may send it again. The caller holds c.mu.
func (c *Cloud) stuck(r *request, st siteagent.JobStatus) siteagent.JobStatus {
	failed := func(why string) siteagent.JobStatus {
		return siteagent.JobStatus{State: protocol.WorkFailed, Exit: &protocol.Exit{Code: 1}, Cause: siteagent.CauseNode, Detail: why}
	}
	for _, g := range r.Fleet {
		ctx, cancel := c.ctx()
		n, err := c.Runner.Nodes(ctx, c.Scaler.Selector(r.Groups[g.Type]))
		cancel()
		if err == nil && n.Present < g.Count {
			return failed(fmt.Sprintf("the fleet lost a node while the job was on it: %d of %d %s are left", n.Present, g.Count, g.Type))
		}
	}
	idle := r.IdleSince
	switch {
	case st.State == protocol.WorkRunning:
		idle = time.Time{}
	case idle.IsZero():
		idle = c.now().UTC()
	}
	if !idle.Equal(r.IdleSince) {
		r.IdleSince = idle
		_ = c.save(r)
	}
	if limit := orElse(c.Stall, 10*time.Minute); !idle.IsZero() && c.now().Sub(idle) > limit {
		return failed(fmt.Sprintf("the job has not been running for %s on a fleet that is all there (%s)", limit, st.Detail))
	}
	return st
}

// Output is what the job of a request wrote, as Job kept it when the job
// was first seen to be over (provisioner.Logs).
func (c *Cloud) Output(id string) ([]byte, error) {
	b, err := os.ReadFile(filepath.Join(c.Dir, id, "job.out"))
	if errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("nothing was kept of what the job of request %s wrote", id)
	}
	return b, err
}

// Release gives the fleet back and says what it cost. The bill is this
// cloud's own reckoning, not the provider's: each type's price for the time
// from when its group was scaled until now, for the instances that came. A
// group that cannot be scaled down now is tried again until it is, here and
// after a restart; the error says so.
func (c *Cloud) Release(id string) (provisioner.Bill, error) {
	c.mu.Lock()
	r, err := c.get(id)
	if err != nil {
		c.mu.Unlock()
		return provisioner.Bill{}, err
	}
	if r.Bill != nil {
		b := *r.Bill
		c.mu.Unlock()
		return b, nil
	}
	c.mu.Unlock()
	c.halt(id) // a scale-up under way would undo the scale-down
	c.mu.Lock()
	bill := provisioner.Bill{}
	if !r.ScaledAt.IsZero() {
		came := map[string]int{}
		if r.ReadyAt.IsZero() {
			// Never all there: billed for what did come, as far as can be told.
			if got, err := c.counts(r); err == nil {
				came = got
			}
		} else {
			came = r.Fleet.Counts()
		}
		bill.Seconds = c.now().Sub(r.ScaledAt).Seconds()
		for t, n := range came {
			bill.Dollars += r.Price[t] * float64(n) * bill.Seconds / 3600
		}
	}
	if c.stayWarm(r) {
		r.Bill = &bill
		err = c.save(r)
		c.background(id, c.keepWarm)
		c.mu.Unlock()
		return bill, err
	}
	r.Bill, r.Releasing = &bill, true
	err = c.save(r)
	c.mu.Unlock()
	if err != nil {
		return bill, err
	}
	if err := c.down(context.Background(), id); err != nil {
		c.mu.Lock()
		c.background(id, c.scaleDown)
		c.mu.Unlock()
		return bill, fmt.Errorf("not yet given back, and being tried again: %w", err)
	}
	return bill, nil
}

// warmMargin is how long after a warm fleet's time the provider takes it
// back by itself.
const warmMargin = 2 * time.Minute

// stayWarm keeps a released request's nodes for the next job, if this cloud
// keeps any and these can be kept: one type, all of them there, their job
// removed, and the provider told when to take them back. It says whether it
// did. The caller holds c.mu.
func (c *Cloud) stayWarm(r *request) bool {
	if c.Warm <= 0 || len(r.Fleet) != 1 || r.ReadyAt.IsZero() {
		return false
	}
	g := r.Fleet[0]
	if got, err := c.counts(r); err != nil || got[g.Type] < g.Count {
		return false
	}
	ctx, cancel := c.ctx()
	defer cancel()
	if c.Runner.Stop(ctx, r.ID) != nil {
		return false
	}
	until := c.now().Add(c.Warm).UTC()
	if c.Scaler.Expire(ctx, r.Groups[g.Type], until.Add(warmMargin)) != nil {
		return false
	}
	r.WarmSince, r.WarmUntil, r.ExpiresAt = c.now().UTC(), until, until.Add(warmMargin)
	return true
}

// down removes the request's job and scales its groups to zero, once.
func (c *Cloud) down(ctx context.Context, id string) error {
	c.mu.Lock()
	r := c.reqs[id]
	var names []string
	for _, name := range r.Groups {
		names = append(names, name)
	}
	c.mu.Unlock()
	sort.Strings(names)
	cctx, cancel := context.WithTimeout(ctx, orElse(c.Timeout, 30*time.Second))
	err := c.Runner.Stop(cctx, id)
	cancel()
	// The instances are what cost: scaled down even if the job could not
	// be removed. Its nodes are first retired and removed by name: from
	// then no job is put on one, so the next fleet can be asked for at
	// once and need not wait for these to be gone.
	for _, name := range names {
		if e := c.retire(ctx, name, 0); e != nil {
			err = errors.Join(err, fmt.Errorf("node group %s: %w", name, e))
		}
		cctx, cancel := context.WithTimeout(ctx, orElse(c.Timeout, 30*time.Second))
		if e := c.Scaler.Scale(cctx, name, 0); e != nil {
			err = errors.Join(err, fmt.Errorf("node group %s: %w", name, e))
		}
		cancel()
	}
	if err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	r.Released = true
	return c.save(r)
}

// scaleDown tries down until it works.
func (c *Cloud) scaleDown(ctx context.Context, id string) {
	for c.down(ctx, id) != nil {
		if wait(ctx, orElse(c.Retry, 30*time.Second)) {
			return
		}
	}
}

// Stray is a group this cloud offers that has instances asked for and no
// request of this agent's holding it: left by an agent that did not live to
// release it, or by one whose directory is gone.
type Stray struct {
	Group   string
	Offer   string
	Desired int
}

// Strays looks for them, and changes nothing.
func (c *Cloud) Strays(ctx context.Context) ([]Stray, error) {
	gs, err := c.Scaler.Groups(ctx)
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	held, offered := map[string]bool{}, map[string]bool{}
	for _, r := range c.reqs {
		if !r.Released {
			for _, name := range r.Groups {
				held[name] = true // being scaled down counts: that is under way
			}
		}
	}
	for _, o := range c.Types {
		offered[o.Type] = true
	}
	var out []Stray
	for _, g := range gs {
		if g.Desired > 0 && offered[g.Offer()] && !held[g.Name] {
			out = append(out, Stray{Group: g.Name, Offer: g.Offer(), Desired: g.Desired})
		}
	}
	return out, nil
}

// Sweep scales the strays to zero, and says which they were. For when the
// agent starts: one cluster's groups are one agent's to scale.
func (c *Cloud) Sweep(ctx context.Context) ([]Stray, error) {
	strays, err := c.Strays(ctx)
	if err != nil {
		return nil, err
	}
	var errs error
	for _, s := range strays {
		cctx, cancel := context.WithTimeout(ctx, orElse(c.Timeout, 30*time.Second))
		if e := c.Scaler.Scale(cctx, s.Group, 0); e != nil {
			errs = errors.Join(errs, fmt.Errorf("node group %s: %w", s.Group, e))
		}
		cancel()
	}
	return strays, errs
}

// Close stops the background work. A fleet being given back is taken up
// again by Open.
func (c *Cloud) Close() {
	c.mu.Lock()
	var ids []string
	for id := range c.work {
		ids = append(ids, id)
	}
	c.mu.Unlock()
	for _, id := range ids {
		c.halt(id)
	}
}
