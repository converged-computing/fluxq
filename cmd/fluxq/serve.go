package main

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"github.com/converged-computing/fluxq/pkg/matcher"
	"github.com/converged-computing/fluxq/pkg/score"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/converged-computing/fluxq/pkg/agentlink"
	"github.com/converged-computing/fluxq/pkg/api"
	"github.com/converged-computing/fluxq/pkg/cluster"
	"github.com/converged-computing/fluxq/pkg/estimate"
	"github.com/converged-computing/fluxq/pkg/events"
	"github.com/converged-computing/fluxq/pkg/graph"
	"github.com/converged-computing/fluxq/pkg/hold"
	"github.com/converged-computing/fluxq/pkg/identity"
	"github.com/converged-computing/fluxq/pkg/manager"
	"github.com/converged-computing/fluxq/pkg/queue"
	"github.com/converged-computing/fluxq/pkg/reconcile"
	"github.com/converged-computing/fluxq/pkg/transform"
)

// runServe starts the fleet and blocks until interrupted.
func runServe(args []string) error {
	stop := make(chan struct{})
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	go func() { <-sig; close(stop) }()
	return serve(args, stop)
}

// serve starts the fleet: manager loops + HTTP API. It comes up with zero
// clusters unless --fleet preloads a JGF directory. It blocks until done is
// closed.
func serve(args []string, done <-chan struct{}) error {
	fs := flag.NewFlagSet("serve", flag.ExitOnError)
	queueKind := fs.String("queue", "memory", "queue backend: memory | sqlite | postgres")
	dsn := fs.String("dsn", "", "DB DSN (sqlite file/':memory:' or postgres URL); default per backend / $DATABASE_URL")
	addr := fs.String("addr", ":8080", "HTTP listen address")
	fleetDir := fs.String("fleet", "", "optional JGF directory to preload clusters from")
	transformKind := fs.String("transform", "stub", "artifact transform: stub (deterministic templates) | agent (Claude via $ANTHROPIC_API_KEY)")
	join := fs.String("join", "open", "how a site agent that asks to join (`fluxq agent init`) gets in: open = at once, anyone who can reach this port and asks is admitted as a site (see them with `fluxq agents`, remove one with `fluxq agent revoke`); approve = it waits until the owner runs `fluxq agent approve`")
	ownerKey := fs.String("owner-key", "", "HARDENED MODE: the owner's public key (text or file). Every request must then be signed, jobspecs must be signed, and site agents can enroll")
	tlsCert := fs.String("tls-cert", "", "TLS certificate file (PEM)")
	tlsKey := fs.String("tls-key", "", "TLS private key file (PEM)")
	tlsAuto := fs.String("tls-auto", "", "directory for a self-signed TLS pair, created on first start; agents pin its key")
	publicURL := fs.String("public-url", "", "URL agents use to reach this server (goes into enrollment tokens)")
	insecureHTTP := fs.Bool("insecure-http", false, "allow hardened mode over plain HTTP (localhost testing, or behind a TLS-terminating proxy you trust)")
	heartbeat := fs.Duration("heartbeat", 15*time.Second, "interval site agents are told to pull at")
	offlineAfter := fs.Duration("offline-after", 0, "a site agent silent this long is offline: its resources are not counted or offered until it pulls again (default 3 heartbeats)")
	lostAfter := fs.Duration("lost-after", 0, "a site agent silent this long has lost its jobs: they are planned again, and cancelled at the site if it returns (default 8 heartbeats)")
	matcherKind := fs.String("matcher", "", "engine that allocates on clusters we own: "+engineHelp+" (default: fluxion when compiled in, else sim)")
	rememberMatches := fs.Bool("remember-matches", true, "keep what the graphs said of a request on a cluster until that cluster's graphs change, so the same thing is not searched for twice (false: every question is a search, for measuring one)")
	feasibilityKind := fs.String("feasibility", "", "engine that decides where a job could run, when it should differ from --matcher: matchbox[:quotient|twostage|exhaustive] | "+engineHelp)
	scorerKind := fs.String("scorer", "default", "how to choose between the clusters a job could run on: default (fit, then the shorter wait) | wait (the soonest expected start, nothing else) | cost (least price plus the cost of waiting; see --wait-value) | spread (the site with the fewest of our jobs not yet started) | random (any site that could run it) | first (the first that could run it, in a fixed order)")
	moveAfter := fs.String("move-after", "", "a job a site has not started after this long (3m) is moved when the rule would now send it to another site and expects it to start there in under half the time. Empty: never")
	patience := fs.String("patience", "", "a job a site has not started after this long (15m) is taken back and placed again, if another site could take it. Empty: no limit")
	waitFrom := fs.String("wait-from", manager.WaitFromSite, "the wait a site is ranked on: mixed (the control plane's own estimate, learned from the event log: what the site says, the starts seen and the waiting seen, each counted by its record there), or stated, starts or waiting alone. The earlier way: site (what the site says, corrected by how its estimates have turned out) | learned (the control plane's own estimate, from how long jobs it sent there took to start, wherever it has one)")
	unknownWait := fs.String("unknown-wait", manager.UnknownLearn, "what is done for a site that states no wait: learn (the control plane's own estimate, from the jobs it has seen start there, or at the other sites if none has) | none (ranked as having no wait) | last (ranked as having the longest wait) | a duration such as 10m (taken to have that wait)")
	explore := fs.Float64("explore", 0, "how far the control plane's own estimate of a wait is leant towards the hopeful side, in deviations of its uncertainty. Above 0, a site little is known of is ranked on a wait it may well beat, so that it is tried and found out; 1 is a usual value")
	learnHalfLife := fs.Duration("learn-half-life", 0, "how fast what the control plane has learned of a site's wait stops counting (default 2h)")
	trustHalfLife := fs.Duration("trust-half-life", agentlink.DefaultTrustHalfLife, "how fast what was seen of a site stops counting: a job a site took and did not start, or a wait that was not what it estimated, counts for half after this long. 0 keeps no record and ranks sites on what they say alone")
	trustWindow := fs.Int("trust-window", agentlink.DefaultTrustWindow, "how many of the jobs a site last took its record holds. Fewer notices a site that stops delivering sooner, and is swayed more by one bad job")
	trustFloor := fs.Float64("trust-floor", agentlink.DefaultTrustFloor, "a site where a job is less likely than this to start is held: sent no work, except one job now and then to find out whether it has recovered. 0 never holds a site")
	waitValue := fs.Float64("wait-value", 0, "with --scorer cost: what an hour of a job starting sooner is worth, in the unit sites price in. 0 always takes the cheapest site")
	holdKind := fs.String("hold", "backfill", "what decides which submitted jobs are let go to a site each pass: backfill (each as soon as it fits, in the order they came) | fcfs (strictly in order) | smallest, largest (as backfill, the job asking for the fewest or the most nodes first) | bids (the higher bid first where there is not room for all; a job's bid is attributes.user.hold.limits.price, and attributes.user.hold.weights says how its user weighs price against waiting) | grpc:HOST:PORT (a Hold served elsewhere, proto/fluxq/hold/v1/hold.proto)")
	allowances := fs.String("allowances", "", "a JSON file of what each user may spend, {\"<key id>\": 100, ...}. A user not in it is not limited. Kept in memory: a restart starts everyone again")
	dev := fs.Bool("dev", false, "dev/demo mode: dispatch every registered cluster through the emulator (no real backend, token, or cluster needed)")
	_ = fs.Parse(args)
	if err := checkAddresses(*addr, *publicURL); err != nil {
		return err
	}

	logger := log.New(os.Stdout, "", log.Ltime)
	ctx := context.Background()

	// Dispatch is agnostic: emulated by default, REAL per-cluster when a cluster
	// is registered with backend dispatch config (--config k=v). `drivers`
	// serves config-less clusters (emulated); `realDrivers` serves clusters that
	// carry connection metadata, using the backend driver for their manager.
	emuCfg := cluster.EmulatorConfig{Pending: 300 * time.Millisecond, Run: 1200 * time.Millisecond}
	drivers := cluster.NewEmulatedRegistry(emuCfg)
	// Real dispatch: Kubernetes is always available (client-go, pure Go). Flux
	// dispatch links libflux and is compiled in only with -tags fluxcore;
	// otherwise realFluxDriver() is nil and flux stays emulated-only.
	real := []cluster.Driver{cluster.NewK8sDriver()}
	if fd := realFluxDriver(); fd != nil {
		real = append(real, fd)
	}
	realDrivers := cluster.NewRegistry(real...)
	if *dev {
		realDrivers = nil
		logger.Println("dispatch: DEV MODE — all clusters run through the emulator (no real backends)")
	} else {
		logger.Println("dispatch: emulated by default; register a cluster with --config (flux: uri=local|ssh://…) to dispatch for real")
	}

	// Backend selection (see README): memory (default), sqlite, postgres.
	var (
		q         queue.Queue     = queue.NewMemory()
		linkStore agentlink.Store = agentlink.NewMemory()
		evStore   events.Store    = events.NewMemory(0)
		durable   bool
		makeRiver func(*manager.Manager) (manager.Dispatcher, func(context.Context) error, error)
	)
	switch *queueKind {
	case "memory":
		logger.Println("queue: in-memory (inline dispatch)")
	case "sqlite":
		d := *dsn
		if d == "" {
			d = "file:fluxq.sqlite3?_txlock=immediate"
		}
		db, err := queue.NewSQLiteDB(d)
		if err != nil {
			return fmt.Errorf("open sqlite %q: %w", d, err)
		}
		sq, err := queue.NewSQLite(ctx, db)
		if err != nil {
			return fmt.Errorf("init sqlite queue: %w", err)
		}
		q = sq
		if linkStore, err = agentlink.NewSQLite(ctx, db); err != nil {
			return err
		}
		if evStore, err = events.NewSQLite(ctx, db); err != nil {
			return err
		}
		durable = true
		makeRiver = func(m *manager.Manager) (manager.Dispatcher, func(context.Context) error, error) {
			return manager.NewRiverEngineSQLite(ctx, m, db)
		}
		logger.Printf("queue: river + SQLite (durable, no server) %s", d)
	case "postgres":
		d := *dsn
		if d == "" {
			if d = os.Getenv("DATABASE_URL"); d == "" {
				d = "postgres://fluxq:fluxq@localhost:5432/fluxq"
			}
		}
		pool, err := queue.NewPool(ctx, d)
		if err != nil {
			return fmt.Errorf("connect postgres %q: %w", d, err)
		}
		pg, err := queue.NewPostgres(ctx, pool)
		if err != nil {
			return fmt.Errorf("init postgres queue: %w", err)
		}
		q = pg
		makeRiver = func(m *manager.Manager) (manager.Dispatcher, func(context.Context) error, error) {
			return manager.NewRiverEnginePostgres(ctx, m, pool)
		}
		logger.Println("queue: river + Postgres (durable)")
	default:
		return fmt.Errorf("unknown --queue %q (want memory|sqlite|postgres)", *queueKind)
	}

	engine, err := buildMatcher(logger, *matcherKind, *feasibilityKind)
	if err != nil {
		return err
	}
	if r, ok := engine.(matcher.Rememberer); ok && !*rememberMatches {
		r.Remember(false)
		logger.Printf("matcher: nothing is remembered; every question is a search")
	}
	scorer, err := score.Named(*scorerKind, *waitValue)
	if err != nil {
		return fmt.Errorf("--scorer, --wait-value: %w", err)
	}
	logger.Printf("scorer: %s", scorer.Name())
	waits, err := manager.ParseWaits(*waitFrom, *unknownWait, *explore)
	if err != nil {
		return fmt.Errorf("--wait-from, --unknown-wait, --explore: %w", err)
	}
	logger.Printf("waits: %s", waits)
	move, err := manager.ParseMove(*moveAfter, *patience)
	if err != nil {
		return fmt.Errorf("--move-after, --patience: %w", err)
	}
	logger.Printf("moves: %s", move)
	// Every change to a job, and everything said to or by a site, goes into
	// one numbered log that clients read with a cursor (GET /v1/events).
	evlog := events.New(evStore)
	q = events.Recording(q, evlog)
	theHold, err := hold.Named(*holdKind)
	if err != nil {
		return fmt.Errorf("--hold: %w", err)
	}
	if c, ok := theHold.(io.Closer); ok {
		defer c.Close()
	}
	logger.Printf("hold: %s", theHold.Name())
	var ledger hold.Ledger
	if *allowances != "" {
		raw, err := os.ReadFile(*allowances)
		if err != nil {
			return fmt.Errorf("--allowances: %w", err)
		}
		each := map[string]float64{}
		if err := json.Unmarshal(raw, &each); err != nil {
			return fmt.Errorf("--allowances %s: %w", *allowances, err)
		}
		for user, v := range each {
			if v < 0 || v != v {
				return fmt.Errorf("--allowances %s: %s has %v", *allowances, user, v)
			}
		}
		ledger = hold.NewAllowances(each)
		logger.Printf("allowances: %d user(s) from %s", len(each), *allowances)
	}
	m := &manager.Manager{
		Hold:        theHold,
		Ledger:      ledger,
		Scorer:      scorer,
		Waits:       waits,
		Move:        move,
		Fleet:       graph.NewFleet(), // start EMPTY; clusters register at runtime
		Queue:       q,
		Matcher:     engine,
		Trans:       chooseTransform(*transformKind, logger),
		Drivers:     drivers,
		RealDrivers: realDrivers,
		Tick:        300 * time.Millisecond,
		Logger:      logger,
		Reconciler:  reconcile.RepackReconciler{},
	}

	if makeRiver != nil {
		disp, stopRiver, err := makeRiver(m)
		if err != nil {
			return fmt.Errorf("start river engine: %w", err)
		}
		m.Dispatcher = disp
		defer func() { _ = stopRiver(ctx) }()
		logger.Println("dispatch: river workers (retryable)")
	}

	// Hardened mode: an owner key turns on signed requests, signed jobspecs and
	// site agents. Without it this is the open prototype server.
	// The control plane's estimate of each site's wait is learned from the
	// event log and from nothing else: first what the log holds, so that it
	// is where it was before a restart, and then every event as it happens.
	waitEstimate, err := estimate.Named(estimate.NameMixed)
	if err != nil {
		return err
	}
	if n, err := evlog.Feed(waitEstimate); err != nil {
		return fmt.Errorf("learning waits from the event log: %w", err)
	} else if n > 0 {
		logger.Printf("waits: the estimate was learned again from %d events of the log", n)
	}
	m.Estimator = waitEstimate
	server := api.NewServer(m)
	server.Events = evlog
	certFile, keyFile := *tlsCert, *tlsKey
	if *tlsAuto != "" {
		var err error
		if certFile, keyFile, err = identity.EnsureSelfSigned(*tlsAuto, hostsOf(*publicURL)); err != nil {
			return fmt.Errorf("--tls-auto: %w", err)
		}
	}
	useTLS := certFile != "" && keyFile != ""
	if *ownerKey != "" {
		pub, err := identity.ParsePublicOrFile(*ownerKey)
		if err != nil {
			return fmt.Errorf("--owner-key: %w", err)
		}
		if !useTLS && !*insecureHTTP {
			return fmt.Errorf("hardened mode needs TLS: pass --tls-cert/--tls-key or --tls-auto DIR (or --insecure-http for localhost testing)")
		}
		// The flag's 0 is "no record"; the link's 0 is "the default".
		trust := *trustHalfLife
		if trust < 0 || *trustWindow < 1 {
			return errors.New("--trust-half-life cannot be negative, and --trust-window is at least 1")
		}
		if trust == 0 {
			trust = -1
		}
		floor := *trustFloor
		if floor < 0 || floor >= 1 {
			return errors.New("--trust-floor is a chance: at least 0 and below 1")
		}
		if floor == 0 {
			floor = -1
		}
		link := agentlink.New(linkStore, agentlink.Config{HeartbeatInterval: *heartbeat, StaleAfter: *offlineAfter, LostAfter: *lostAfter, TrustHalfLife: trust, TrustWindow: *trustWindow, TrustFloor: floor, LearnHalfLife: *learnHalfLife})
		link.Logger = logger
		link.OnRecord = events.FromLink(evlog, q)
		agentlink.Wire(link, m)
		if err := link.Restore(); err != nil {
			return err
		}
		server.Auth = api.NewAuth(pub)
		// Requests are signed for the host they were sent to, and this is
		// the only host they are accepted for: a request signed for another
		// control plane that trusts the same key cannot be replayed here.
		if host := identity.PublicHost(*publicURL); host != "" {
			server.Auth.Verifier.Hosts = []string{host}
			logger.Printf("auth: requests must be signed for %s", host)
		} else {
			logger.Println("auth: WARNING — no --public-url, so this server does not know its own name: a request signed for another control plane that trusts the same key would be accepted here. Set --public-url")
		}
		server.Link = link
		switch *join {
		case "open":
			server.JoinOpen = true
			logger.Println("auth: site agents that ask to join are admitted at once (--join open); --join approve makes them wait for the owner")
		case "approve":
		default:
			return fmt.Errorf("--join: %q is not open or approve", *join)
		}
		server.PublicURL = strings.TrimRight(*publicURL, "/")
		if useTLS {
			if server.TLSPin, err = identity.PinOfFile(certFile); err != nil {
				return err
			}
			logger.Printf("tls: serving with key pin %s", server.TLSPin)
		}
		logger.Printf("auth: HARDENED — owner %s; requests and jobspecs must be signed; site agents may enroll", identity.KeyID(pub))
		if !durable {
			logger.Println("auth: WARNING — agent registry is in memory with this queue backend; agents must re-enroll after a restart (use --queue sqlite)")
		}
	} else {
		logger.Println("auth: OPEN — no --owner-key; anyone who can reach this port can submit work. Do not expose it")
	}

	// Optional: preload clusters from a JGF directory.
	if *fleetDir != "" {
		f, err := graph.DirectoryLoader{}.LoadFleet(*fleetDir)
		if err != nil {
			return fmt.Errorf("preload --fleet %s: %w", *fleetDir, err)
		}
		for _, cg := range f.Clusters() {
			if err := m.RegisterCluster(cg); err != nil {
				return fmt.Errorf("register %s: %w", cg.ID, err)
			}
		}
	}
	logger.Printf("fleet ready with %d cluster(s)", m.Fleet.Len())

	stop := make(chan struct{})
	go m.Run(stop)

	srv := newHTTPServer(*addr, server.Routes(), *heartbeat)
	go func() {
		var err error
		if useTLS {
			logger.Printf("API listening on %s (https)", *addr)
			err = srv.ListenAndServeTLS(certFile, keyFile)
		} else {
			logger.Printf("API listening on %s (http)", *addr)
			err = srv.ListenAndServe()
		}
		if err != nil && err != http.ErrServerClosed {
			logger.Fatalf("http: %v", err)
		}
	}()

	<-done
	logger.Println("shutting down")
	close(stop)
	ctxSh, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	_ = srv.Shutdown(ctxSh)
	return nil
}

// newHTTPServer bounds what one connection can cost. A long poll is held open
// for at most one heartbeat, so the write timeout has to outlast that; the
// read timeout covers the slowest honest upload (a resource graph).
func newHTTPServer(addr string, h http.Handler, heartbeat time.Duration) *http.Server {
	if heartbeat <= 0 {
		heartbeat = 15 * time.Second
	}
	return &http.Server{
		Addr:              addr,
		Handler:           h,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       2 * time.Minute,
		WriteTimeout:      heartbeat + 2*time.Minute,
		IdleTimeout:       2 * time.Minute,
		MaxHeaderBytes:    64 << 10,
		TLSConfig:         &tls.Config{MinVersion: tls.VersionTLS12},
	}
}

// chooseTransform selects the artifact transformer. "agent" uses Claude (token
// from $ANTHROPIC_API_KEY) and enables the repair stage; "stub" is the
// deterministic default that needs no token.
func chooseTransform(kind string, logger *log.Logger) transform.Transformer {
	if kind == "agent" {
		a := transform.NewAgentTransformer()
		if a.APIKey == "" {
			logger.Println("WARNING: --transform agent but $ANTHROPIC_API_KEY is empty; generations will error")
		} else {
			logger.Printf("transform: Claude agent (model %s)", a.Model)
		}
		return a
	}
	logger.Println("transform: deterministic stub")
	return transform.Stub{}
}

// checkAddresses refuses addresses that would start a server nobody can find.
// An empty port is the one that bites: a unit file written with $PORT unset
// gives `--addr :`, which listens on a port picked at random, and
// `--public-url https://host:`, which no client's request is signed for.
func checkAddresses(addr, publicURL string) error {
	_, port, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("--addr %q: want [host]:port: %v", addr, err)
	}
	if port == "" {
		return fmt.Errorf("--addr %q has no port (was a variable empty?); want [host]:port, such as :8443", addr)
	}
	if publicURL == "" {
		return nil
	}
	u, err := url.Parse(publicURL)
	if err != nil {
		return fmt.Errorf("--public-url %q: %v", publicURL, err)
	}
	if (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" {
		return fmt.Errorf("--public-url %q: want http(s)://host[:port]", publicURL)
	}
	if strings.HasSuffix(u.Host, ":") {
		return fmt.Errorf("--public-url %q has an empty port (was a variable empty?); give the port or leave the colon out", publicURL)
	}
	return nil
}

// hostsOf returns the host of a URL, for the self-signed certificate's names.
func hostsOf(raw string) []string {
	if u, err := url.Parse(raw); err == nil && u.Hostname() != "" {
		return []string{u.Hostname()}
	}
	return nil
}
