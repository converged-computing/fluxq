package simulate

import (
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math/rand"
	"net/http/httptest"
	"os"
	"path/filepath"
	"time"

	"github.com/converged-computing/fluxq/pkg/agentlink"
	"github.com/converged-computing/fluxq/pkg/api"
	"github.com/converged-computing/fluxq/pkg/cluster"
	"github.com/converged-computing/fluxq/pkg/graph"
	"github.com/converged-computing/fluxq/pkg/hold"
	"github.com/converged-computing/fluxq/pkg/identity"
	"github.com/converged-computing/fluxq/pkg/jobspec"
	"github.com/converged-computing/fluxq/pkg/manager"
	"github.com/converged-computing/fluxq/pkg/matcher"
	"github.com/converged-computing/fluxq/pkg/policy"
	"github.com/converged-computing/fluxq/pkg/protocol"
	"github.com/converged-computing/fluxq/pkg/queue"
	"github.com/converged-computing/fluxq/pkg/score"
	"github.com/converged-computing/fluxq/pkg/siteagent"
	"github.com/converged-computing/fluxq/pkg/transform"
)

// Options are what a run takes besides its scenario.
type Options struct {
	// Matcher is the match engine. Nil is the pure-Go one.
	Matcher matcher.Matcher
	// Scorer ranks the sites a job could go to. Nil is the scenario's.
	Scorer score.Scorer
	// Hold decides which waiting jobs are let go each pass. Nil is the
	// scenario's.
	Hold hold.Hold
	// Logger receives the control plane's and the agents' log lines, which
	// are many. Nil discards them.
	Logger *log.Logger
	// Dir is where the agents' directories are made. Empty is a temporary
	// directory that is removed afterwards.
	Dir string
	// Progress, when set, is called now and then with how far the run is.
	Progress func(simulated time.Duration, finished, arrived, total int)
}

// Epoch is when every run begins, by its own clock. It is fixed so that a run
// can be repeated exactly.
var Epoch = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

// backend is a simulated site as the run sees it.
type backend interface {
	siteagent.Backend
	siteagent.Queuer
	record() *site
}

func (q *QueueSite) record() *site    { return &q.site }
func (o *OnDemandSite) record() *site { return &o.site }

// direct is the agents' transport in a simulation: the batch goes to the
// link by function call.
type direct struct{ link *agentlink.Link }

func (d direct) Exchange(out protocol.Batch, _ time.Duration) (protocol.Batch, error) {
	return d.link.Sync(out.Agent, out, 0)
}

type simSite struct {
	spec  SiteSpec
	be    backend
	agent *siteagent.Agent
}

// Run plays a scenario through and reports what happened to every job.
//
// One run at a time in a process: for the length of the run it makes the
// scorer's tie-breaks come from the scenario's seed (score.Seeds).
func Run(sc Scenario, opt Options) (*Result, error) {
	if err := sc.check(); err != nil {
		return nil, err
	}
	arrivals, err := sc.arrivals()
	if err != nil {
		return nil, err
	}
	logger := opt.Logger
	if logger == nil {
		logger = log.New(io.Discard, "", 0)
	}
	now := Epoch
	clock := func() time.Time { return now }

	ties := rand.New(rand.NewSource(sc.Seed ^ 0x5eed))
	defer func(old func() int64) { score.Seeds = old }(score.Seeds)
	score.Seeds = ties.Int63

	// The control plane, as `fluxq serve` builds it.
	engine := opt.Matcher
	if engine == nil {
		engine = matcher.NewSim(nil)
	}
	scorer := opt.Scorer
	if scorer == nil && sc.Scorer == "cost" {
		scorer = score.Cost{WaitValuePerHour: sc.WaitValuePerHour}
	}
	m := &manager.Manager{Fleet: graph.NewFleet(), Queue: queue.NewMemory(), Matcher: engine,
		Policy: policy.Backfill{Depth: 1}, Scorer: scorer, Trans: transform.Stub{},
		Drivers: cluster.NewEmulatedRegistry(cluster.EmulatorConfig{}), Logger: logger, Now: clock}
	switch {
	case opt.Hold != nil:
		m.Hold = opt.Hold
	case sc.Hold == "fcfs":
		m.Hold = hold.FCFS()
	case sc.Hold == "bids":
		m.Hold = hold.Bids{StartWithin: sc.HoldStartWithin.D()}
	}
	half := sc.TrustHalfLife.D()
	if !*sc.Trust {
		half = -1
	}
	link := agentlink.New(agentlink.NewMemory(), agentlink.Config{HeartbeatInterval: sc.Tick.D(), TrustHalfLife: half, TrustWindow: sc.TrustWindow, TrustFloor: sc.TrustFloor})
	link.Now = clock
	agentlink.Wire(link, m)
	// The simulated studies were run before the control plane kept its own
	// estimate of a site's wait, counted what it had on its way to a site,
	// or held a job back from a site at its limit. They are left as they
	// were run, so that their results can be reproduced.
	m.Learn, m.Cap = nil, nil

	// Each site enrolls the way a real one does: a single-use token from the
	// owner, traded for an identity over the API. That is the only time the
	// API is used; it listens on the loopback and is closed once every site
	// is enrolled.
	pub, owner, err := identity.GenerateKey()
	if err != nil {
		return nil, err
	}
	// Each user of the workload has their own key, which every site trusts
	// as it does the owner's, and an allowance if the scenario gives one.
	principals := []string{identity.EncodePublic(pub)}
	userKeys := make([]ed25519.PrivateKey, len(sc.Workload.Users))
	userIDs := map[string]string{} // key id -> name
	allowances := map[string]float64{}
	for i, u := range sc.Workload.Users {
		upub, upriv, err := identity.GenerateKey()
		if err != nil {
			return nil, err
		}
		userKeys[i] = upriv
		principals = append(principals, identity.EncodePublic(upub))
		userIDs[identity.KeyID(upub)] = u.Name
		if u.Allowance > 0 {
			allowances[identity.KeyID(upub)] = u.Allowance
		}
	}
	if len(allowances) > 0 {
		m.Ledger = hold.NewAllowances(allowances)
	}
	server := api.NewServer(m)
	server.Auth = api.NewAuth(pub)
	server.Link = link
	ts := httptest.NewServer(server.Routes())
	defer ts.Close()

	base := opt.Dir
	if base == "" {
		if base, err = os.MkdirTemp(scratch(), "fluxq-sim-"); err != nil {
			return nil, err
		}
		defer os.RemoveAll(base)
	}
	var sites []*simSite
	for i, spec := range sc.Sites {
		spec.epoch = Epoch
		s := &simSite{spec: spec}
		seed := sc.Seed + int64(i+1)*7919
		switch spec.Kind {
		case KindQueue:
			s.be = NewQueueSite(spec, clock, seed)
		case KindOnDemand:
			s.be = NewOnDemandSite(spec, clock, seed)
		}
		dir := filepath.Join(base, spec.Name)
		secret, _, err := link.Enroll(agentlink.EnrollRequest{Cluster: spec.Name, Manager: spec.manager()}, identity.KeyID(pub))
		if err != nil {
			return nil, fmt.Errorf("site %s: %w", spec.Name, err)
		}
		if _, err := siteagent.Init(siteagent.InitOptions{Dir: dir, Token: protocol.Bootstrap{URL: ts.URL, Secret: secret}.Encode(),
			Principal: identity.EncodePublic(pub), AllowPlainHTTP: true, Cluster: spec.Name}); err != nil {
			return nil, fmt.Errorf("site %s: %w", spec.Name, err)
		}
		// The site's policy: it runs this owner's work up to its own size.
		pol := siteagent.Policy{Principals: principals, MaxNodes: spec.Nodes,
			MaxWalltimeS: 365 * 24 * 3600, MaxActiveJobs: 1 << 30, Queues: []string{}, Banks: []string{}}
		blob, _ := json.MarshalIndent(pol, "", "  ")
		if err := os.WriteFile(siteagent.PolicyPath(dir), blob, 0o600); err != nil {
			return nil, err
		}
		if s.agent, err = siteagent.Open(dir, s.be, logger); err != nil {
			return nil, fmt.Errorf("site %s: %w", spec.Name, err)
		}
		s.agent.Now, s.agent.Transport = clock, direct{link}
		resolved := siteagent.Resolved{Wait: spec.Wait, DeclineOverWait: spec.DeclineOverWait.D(), ReturnAfter: spec.ReturnAfter.D(),
			PricePerNodeHour: -1}
		if spec.PricePerNodeHour > 0 {
			resolved.PricePerNodeHour = spec.PricePerNodeHour
		}
		if err := resolved.Apply(s.agent); err != nil {
			return nil, fmt.Errorf("site %s: %w", spec.Name, err)
		}
		sites = append(sites, s)
	}
	ts.Close()

	validity := identity.DefaultValidity
	if need := sc.Duration.D() + sc.Drain.D(); need > validity {
		validity = need // a job is not to expire for want of a longer signature
	}
	ids := make([]string, len(arrivals))
	submit := func(i int) error {
		a := arrivals[i]
		raw := a.jobspec(fmt.Sprintf("sim-%06d", i+1))
		key := owner
		if len(userKeys) > 0 {
			key = userKeys[a.User]
		}
		signed, err := identity.SignJobspec(key, raw, identity.SignOptions{Now: now, Validity: validity, MaxAttempts: sc.Workload.MaxAttempts})
		if err != nil {
			return err
		}
		var st identity.Statement
		if err := json.Unmarshal(signed.Payload, &st); err != nil {
			return err
		}
		var js jobspec.Jobspec
		if err := json.Unmarshal(raw, &js); err != nil {
			return err
		}
		ids[i], err = m.SubmitSigned(signed, st.ID, nil, js)
		return err
	}

	stop := Epoch.Add(sc.Duration.D() + sc.Drain.D())
	next, ticks := 0, 0
	for {
		// Agents first: each pull is a heartbeat, so no site looks silent to
		// the control plane when the clock has just been moved a long way.
		for _, s := range sites {
			if _, err := s.agent.Step(0); err != nil {
				return nil, fmt.Errorf("site %s at %s: %w", s.spec.Name, now.Sub(Epoch), err)
			}
		}
		for next < len(arrivals) && !Epoch.Add(arrivals[next].At).After(now) {
			if err := submit(next); err != nil {
				return nil, fmt.Errorf("submit job %d: %w", next+1, err)
			}
			next++
		}
		m.Step()
		ticks++
		open := len(m.Queue.Provisional()) + len(m.Queue.Active())
		if opt.Progress != nil && ticks%200 == 0 {
			opt.Progress(now.Sub(Epoch), next-open, next, len(arrivals))
		}
		if (next == len(arrivals) && open == 0) || !now.Before(stop) {
			break
		}
		step := sc.Tick.D()
		if open == 0 {
			// Nothing of ours is anywhere. Go straight to the next arrival;
			// the sites catch up on their own time when next asked.
			if gap := Epoch.Add(arrivals[next].At).Sub(now); gap > step {
				step = ((gap + step - 1) / step) * step
			}
		}
		now = now.Add(step)
	}
	if next < len(arrivals) {
		return nil, errors.New("the run ended before all the work had arrived (this is a bug in the simulator)")
	}
	res := report(sc, m, link, sites, arrivals, ids, now.Sub(Epoch), ticks)
	for i := range res.Jobs {
		j, _ := m.Queue.Get(ids[i])
		r := &res.Jobs[i]
		r.User = userIDs[manager.JobUser(j)]
		r.Charge, r.Contested = round(j.Charge), len(j.ContestedWith)
		if j.State == queue.Submitted {
			r.Held = true
		}
	}
	return res, nil
}

// scratch is where agent directories go: memory if the machine offers it,
// because an agent writes its state to disk, flushed, several times a pull.
func scratch() string {
	if info, err := os.Stat("/dev/shm"); err == nil && info.IsDir() {
		if f, err := os.CreateTemp("/dev/shm", "fluxq-sim-probe-"); err == nil {
			f.Close()
			os.Remove(f.Name())
			return "/dev/shm"
		}
	}
	return ""
}
