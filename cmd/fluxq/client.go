package main

import (
	"bytes"
	"crypto/ed25519"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"sort"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/converged-computing/fluxq/pkg/api"
	"github.com/converged-computing/fluxq/pkg/events"
	"github.com/converged-computing/fluxq/pkg/graph"
	"github.com/converged-computing/fluxq/pkg/hold"
	"github.com/converged-computing/fluxq/pkg/identity"
	"github.com/converged-computing/fluxq/pkg/protocol"
	"github.com/converged-computing/fluxq/pkg/queue"
	"github.com/converged-computing/fluxq/pkg/score"
)

// --- tiny HTTP client ---

func httpDoAuth(method, url, secret string, body any) ([]byte, int, error) {
	var r io.Reader
	var raw []byte
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return nil, 0, err
		}
		raw = b
		r = bytes.NewReader(b)
	}
	req, err := http.NewRequest(method, url, r)
	if err != nil {
		return nil, 0, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if secret != "" {
		req.Header.Set("Authorization", "Bearer "+secret)
	}
	// With a user key every request is signed. An open server ignores the
	// signature; a hardened one requires it.
	if priv, _, err := userKey(); err != nil {
		return nil, 0, err
	} else if priv != nil {
		// A signature is not a secret, but what a hardened server answers
		// can be (an enrollment token). Off this machine it goes over TLS.
		if err := (identity.ClientOptions{AllowPlainHTTP: true}).CheckURL(url); err != nil {
			return nil, 0, fmt.Errorf("%s: %w", url, err)
		}
		identity.SignRequest(req, raw, identity.KeyID(priv.Public().(ed25519.PublicKey)), priv, time.Now())
	}
	client, err := apiClient()
	if err != nil {
		return nil, 0, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, 0, fmt.Errorf("%s %s: %w (is `fluxq serve` running?)", method, url, err)
	}
	defer resp.Body.Close()
	out, _ := io.ReadAll(resp.Body)
	if resp.StatusCode >= 300 {
		return out, resp.StatusCode, fmt.Errorf("%s: %s", resp.Status, strings.TrimSpace(string(out)))
	}
	return out, resp.StatusCode, nil
}

func httpDo(method, url string, body any) ([]byte, int, error) {
	return httpDoAuth(method, url, "", body)
}

// defaultServer is the control plane a client command talks to when it is
// given no --server: $FLUXQ_SERVER, else a server on this machine.
func defaultServer() string {
	if env := os.Getenv("FLUXQ_SERVER"); env != "" {
		return env
	}
	return "http://localhost:8080"
}

func serverFlag(fs *flag.FlagSet) *string {
	return fs.String("server", defaultServer(), "fluxq server URL (default $FLUXQ_SERVER, else http://localhost:8080)")
}

// secretFlag resolves the per-cluster secret from --secret or $FLUXQ_SECRET.
func secretFlag(fs *flag.FlagSet) *string {
	return fs.String("secret", os.Getenv("FLUXQ_SECRET"), "cluster secret (or $FLUXQ_SECRET) for edits")
}

// idArg resolves --server and a job id given either positionally (`job job-1`)
// or via a flag (`job --id job-1` / `--id=job-1`).
func idArg(args []string) (server, id string) {
	server = defaultServer()
	for i := 0; i < len(args); i++ {
		a := args[i]
		switch {
		case a == "--server" || a == "-server":
			if i+1 < len(args) {
				server = args[i+1]
				i++
			}
		case strings.HasPrefix(a, "--server="):
			server = strings.TrimPrefix(a, "--server=")
		case strings.HasPrefix(a, "-server="):
			server = strings.TrimPrefix(a, "-server=")
		case a == "--id" || a == "-id":
			if i+1 < len(args) {
				id = args[i+1]
				i++
			}
		case strings.HasPrefix(a, "--id="):
			id = strings.TrimPrefix(a, "--id=")
		default:
			if id == "" {
				id = a
			}
		}
	}
	return server, id
}

func serverAndArg(args []string) (server, arg string) {
	server = defaultServer()
	for i := 0; i < len(args); i++ {
		a := args[i]
		switch {
		case a == "--server" || a == "-server":
			if i+1 < len(args) {
				server = args[i+1]
				i++
			}
		case strings.HasPrefix(a, "--server="):
			server = strings.TrimPrefix(a, "--server=")
		case strings.HasPrefix(a, "-server="):
			server = strings.TrimPrefix(a, "-server=")
		default:
			if arg == "" {
				arg = a
			}
		}
	}
	return server, arg
}

// --- cluster ---

func runCluster(args []string) error {
	if len(args) == 0 {
		return fmt.Errorf("cluster: want register|list|unregister|subsystem|preferences")
	}
	switch args[0] {
	case "register":
		return clusterRegister(args[1:])
	case "list", "ls":
		return clusterList(args[1:])
	case "unregister", "rm":
		return clusterUnregister(args[1:])
	case "subsystem", "sub":
		return clusterSubsystem(args[1:])
	case "preferences", "prefs":
		return clusterPreferences(args[1:])
	default:
		return fmt.Errorf("cluster: unknown subcommand %q", args[0])
	}
}

func clusterRegister(args []string) error {
	fs := flag.NewFlagSet("cluster register", flag.ExitOnError)
	discover := fs.Bool("discover", false, "auto-create subsystems from the cluster's nodes (k8s: arch/gpu/network)")
	server := serverFlag(fs)
	name := fs.String("name", "", "cluster name (identity)")
	mgr := fs.String("manager", "", "manager: flux-operator|slurm-operator|k8s-job|flux-uri")
	handle := fs.String("handle", "", "native connection target (default: <manager>://<name>)")
	var conf multiKV
	fs.Var(&conf, "config", "backend dispatch metadata key=value (repeatable). flux: uri=local|ssh://host/run/flux/local ; k8s: context=NAME|kubeconfig=/path ; emulate=true simulates the backend (satisfy-only).")
	_ = fs.Parse(args)
	if *name == "" || *mgr == "" {
		return fmt.Errorf("usage: fluxq cluster register --name N --manager M [--handle H] [--config k=v ...]")
	}
	body := api.RegisterRequest{Name: *name, Manager: *mgr, Handle: *handle, Config: conf.Map(), Discover: *discover}
	out, _, err := httpDo("POST", *server+"/v1/clusters/register", body)
	if err != nil {
		return err
	}
	var resp api.RegisterResponse
	if err := json.Unmarshal(out, &resp); err != nil {
		return err
	}
	fmt.Printf("registered cluster %q (handle %s)\n", resp.Name, resp.Handle)
	haveContainment := false
	if len(resp.Discovered) > 0 {
		fmt.Printf("discovered subsystems: %s\n", strings.Join(resp.Discovered, ", "))
		for _, sub := range resp.Discovered {
			if sub == string(graph.ContainmentSubsystem) {
				haveContainment = true
			}
		}
	}
	if resp.DiscoverError != "" {
		fmt.Printf("discover warning: %s\n", resp.DiscoverError)
	}
	fmt.Printf("secret: %s\n", resp.Secret)
	fmt.Printf("save it for edits:  export FLUXQ_SECRET=%s\n", resp.Secret)
	// Only when the cluster really has nothing to schedule against. Discovery
	// registers containment itself, and saying otherwise sends people looking for
	// a problem that is not there.
	if !haveContainment {
		fmt.Println("note: the cluster is empty. Add a containment subsystem (JGF) before it can schedule.")
	}
	return nil
}

func clusterList(args []string) error {
	fs := flag.NewFlagSet("cluster list", flag.ExitOnError)
	server := serverFlag(fs)
	asJSON := fs.Bool("json", false, "Print what the control plane answered as JSON, for a program to read")
	_ = fs.Parse(args)
	out, _, err := httpDo("GET", *server+"/v1/clusters", nil)
	if err != nil {
		return err
	}
	if *asJSON {
		fmt.Println(strings.TrimSpace(string(out)))
		return nil
	}
	var infos []api.ClusterInfo
	if err := json.Unmarshal(out, &infos); err != nil {
		return err
	}
	if len(infos) == 0 {
		fmt.Println("(no clusters registered)")
		return nil
	}
	fmt.Printf("%-16s %-14s %-16s %-6s %s\n", "NAME", "MANAGER", "DISPATCH", "NODES", "SUBSYSTEMS")
	for _, c := range infos {
		var parts []string
		for _, name := range sortedKeys(c.Subsystems) {
			if vals := c.Subsystems[name]; len(vals) > 0 {
				parts = append(parts, name+"="+strings.Join(vals, "|"))
			} else {
				parts = append(parts, name)
			}
		}
		subs := strings.Join(parts, " ")
		if subs == "" {
			subs = "-"
		}
		fmt.Printf("%-16s %-14s %-16s %-6d %s\n", c.Name, c.Manager, c.Dispatch, c.Nodes, subs)
	}
	return nil
}

func clusterUnregister(args []string) error {
	fs := flag.NewFlagSet("cluster unregister", flag.ExitOnError)
	server := serverFlag(fs)
	secret := secretFlag(fs)
	name := fs.String("name", "", "cluster name")
	_ = fs.Parse(args)
	if *name == "" {
		return fmt.Errorf("usage: fluxq cluster unregister --name N --secret S")
	}
	if _, _, err := httpDoAuth("POST", *server+"/v1/clusters/"+*name+"/unregister", *secret, nil); err != nil {
		return err
	}
	fmt.Printf("unregistered cluster %q\n", *name)
	return nil
}

// --- cluster subsystem (JGF only) ---

func clusterSubsystem(args []string) error {
	if len(args) == 0 {
		return fmt.Errorf("cluster subsystem: want register|unregister|show")
	}
	switch args[0] {
	case "register", "add":
		return subsystemRegister(args[1:])
	case "unregister", "rm":
		return subsystemUnregister(args[1:])
	case "from-flux":
		return subsystemFromFlux(args[1:])
	case "show":
		return subsystemShow(args[1:])
	default:
		return fmt.Errorf("cluster subsystem: unknown subcommand %q", args[0])
	}
}

// subsystemShow prints one of a cluster's graphs: what a site has, a line
// each ("modules/gcc/12.1.0"), or the graph itself with --json.
func subsystemShow(args []string) error {
	fs := flag.NewFlagSet("cluster subsystem show", flag.ExitOnError)
	server := serverFlag(fs)
	cluster := fs.String("cluster", "", "the cluster")
	name := fs.String("name", "software", "the subsystem")
	asJSON := fs.Bool("json", false, "Print the graph as the control plane holds it (JGF), for a program to read")
	_ = fs.Parse(args)
	if *cluster == "" {
		return fmt.Errorf("usage: fluxq cluster subsystem show --cluster C [--name software] [--json]")
	}
	out, status, err := httpDo("GET", *server+"/v1/clusters/"+*cluster+"/subsystems/"+*name, nil)
	if status == http.StatusNotFound {
		return fmt.Errorf("%s has no %s subsystem (see `fluxq cluster list`)", *cluster, *name)
	}
	if err != nil {
		return err
	}
	if *asJSON {
		fmt.Println(strings.TrimSpace(string(out)))
		return nil
	}
	var spec api.SubsystemSpec
	if err := json.Unmarshal(out, &spec); err != nil {
		return err
	}
	if spec.Graph == nil {
		return fmt.Errorf("%s: the %s subsystem came back with no graph", *cluster, *name)
	}
	for _, line := range spec.Graph.TypePaths() {
		fmt.Println(line)
	}
	return nil
}

// clusterPreferences prints how the owner of the account at a site wants
// work submitted and run there: the text of preferences.md in the directory
// of the site's agent, as the agent passed it on.
func clusterPreferences(args []string) error {
	fs := flag.NewFlagSet("cluster preferences", flag.ExitOnError)
	server := serverFlag(fs)
	cluster := fs.String("cluster", "", "the cluster")
	_ = fs.Parse(args)
	if *cluster == "" {
		return fmt.Errorf("usage: fluxq cluster preferences --cluster C")
	}
	out, status, err := httpDo("GET", *server+"/v1/clusters/"+*cluster+"/preferences", nil)
	if status == http.StatusNotFound {
		return fmt.Errorf("%s has no preferences (they are written at the site: preferences.md in its agent's directory)", *cluster)
	}
	if err != nil {
		return err
	}
	var spec api.PreferencesSpec
	if err := json.Unmarshal(out, &spec); err != nil {
		return err
	}
	// Printed as text from somewhere else: nothing that drives a terminal.
	fmt.Println(strings.TrimRight(protocol.CleanOutput(spec.Text, protocol.MaxPreferences), "\n"))
	return nil
}

func subsystemRegister(args []string) error {
	fs := flag.NewFlagSet("cluster subsystem register", flag.ExitOnError)
	server := serverFlag(fs)
	secret := secretFlag(fs)
	cluster := fs.String("cluster", "", "cluster to attach the subsystem to")
	name := fs.String("name", "", "subsystem name (default: from --file base name); e.g. containment, software")
	descriptive := fs.Bool("descriptive", true, "satisfy-only (true) vs countable/allocated (false, e.g. containment)")
	file := fs.String("file", "", "JGF file for the subsystem graph")
	_ = fs.Parse(args)
	if *cluster == "" || *file == "" {
		return fmt.Errorf("usage: fluxq cluster subsystem register --cluster C --file g.json [--name N] [--descriptive=false] --secret S")
	}
	sub := *name
	if sub == "" {
		sub = strings.TrimSuffix(baseName(*file), ".json")
	}
	raw, err := os.ReadFile(*file)
	if err != nil {
		return err
	}
	body := map[string]any{"descriptive": *descriptive, "graph": json.RawMessage(raw)}
	out, _, err := httpDoAuth("POST", *server+"/v1/clusters/"+*cluster+"/subsystems/"+sub, *secret, body)
	if err != nil {
		return err
	}
	fmt.Printf("registered subsystem: %s\n", strings.TrimSpace(string(out)))
	return nil
}

func subsystemUnregister(args []string) error {
	fs := flag.NewFlagSet("cluster subsystem unregister", flag.ExitOnError)
	server := serverFlag(fs)
	secret := secretFlag(fs)
	cluster := fs.String("cluster", "", "cluster")
	name := fs.String("name", "", "subsystem name")
	_ = fs.Parse(args)
	if *cluster == "" || *name == "" {
		return fmt.Errorf("usage: fluxq cluster subsystem unregister --cluster C --name N --secret S")
	}
	if _, _, err := httpDoAuth("DELETE", *server+"/v1/clusters/"+*cluster+"/subsystems/"+*name, *secret, nil); err != nil {
		return err
	}
	fmt.Printf("unregistered subsystem %s on %s\n", *name, *cluster)
	return nil
}

func baseName(p string) string {
	if i := strings.LastIndexAny(p, "/\\"); i >= 0 {
		return p[i+1:]
	}
	return p
}

// --- jobs (jobspecs are files) ---

func jobFromFile(fs *flag.FlagSet, args []string) (string, json.RawMessage, error) {
	server := serverFlag(fs)
	file := fs.String("file", "", "Jobspec JSON file")
	_ = fs.Parse(args)
	if *file == "" {
		return *server, nil, fmt.Errorf("a --file jobspec.json is required")
	}
	raw, err := os.ReadFile(*file)
	if err != nil {
		return *server, nil, err
	}
	return *server, unwrapJobspec(raw), nil
}

// unwrapJobspec accepts either a bare jobspec or the authoring envelope the
// selector writes ({"jobspec": {...}, "provenance": {...}}), so
// `fluxq satisfy --file jobspecs/<app>/jobspec.json` works directly on
// fluxq-select output with no extraction step.
func unwrapJobspec(raw []byte) json.RawMessage {
	var env struct {
		Jobspec json.RawMessage `json:"jobspec"`
	}
	if err := json.Unmarshal(raw, &env); err == nil && len(env.Jobspec) > 0 &&
		string(env.Jobspec) != "null" {
		return env.Jobspec
	}
	return json.RawMessage(raw)
}

func runSubmit(args []string) error {
	fs := flag.NewFlagSet("submit", flag.ExitOnError)
	site := fs.String("site", "", "let only these clusters run the job (comma-separated); default: the scheduler may place it on any cluster that trusts your key")
	maxWait := fs.Duration("max-wait", identity.DefaultValidity, "the longest the job may wait to be placed (30m, 2h); past it the job fails and no site will take it. It is part of what you sign")
	server, js, err := jobFromFile(fs, args)
	if err != nil {
		return err
	}
	// With a user key the jobspec itself is signed: what reaches a site is
	// what was in this file, and the control plane cannot change it.
	var body any = js
	if priv, _, err := userKey(); err != nil {
		return err
	} else if priv != nil {
		// Where the job runs is the scheduler's choice, made after this
		// signature and possibly more than once (a site declines, goes
		// offline, or a better one appears), so by default the signature
		// names no site. Each site still runs a signature at most once.
		// --site narrows it to clusters you name.
		var sites []string
		for _, s := range strings.Split(*site, ",") {
			if s = strings.TrimSpace(s); s != "" {
				sites = append(sites, s)
			}
		}
		if *maxWait <= 0 {
			return fmt.Errorf("--max-wait %s: give a time the job may wait, as 30m or 2h", *maxWait)
		}
		signed, err := identity.SignJobspec(priv, js, identity.SignOptions{Sites: sites, Validity: *maxWait})
		if err != nil {
			return err
		}
		body = signed
		if len(sites) > 0 {
			fmt.Fprintf(os.Stderr, "signed; may run only on: %s\n", strings.Join(sites, ", "))
		} else {
			fmt.Fprintln(os.Stderr, "signed; the scheduler picks the cluster (see `fluxq jobs`)")
		}
	}
	out, _, err := httpDo("POST", server+"/v1/jobs/submit", body)
	if err != nil {
		return err
	}
	fmt.Println(strings.TrimSpace(string(out)))
	return nil
}

func runSatisfy(args []string) error {
	fs := flag.NewFlagSet("satisfy", flag.ExitOnError)
	asJSON := fs.Bool("json", false, "Print what the control plane answered as JSON, for a program to read")
	why := fs.Bool("why", false, "Also say, for each cluster that cannot run the job, what it lacks (with --json: {\"candidates\": ..., \"trace\": ...})")
	server, js, err := jobFromFile(fs, args)
	if err != nil {
		return err
	}
	url := server + "/v1/jobs/satisfy"
	if *why {
		url += "?trace=1"
	}
	out, _, err := httpDo("POST", url, js)
	if err != nil {
		return err
	}
	if *asJSON {
		var pretty bytes.Buffer
		if err := json.Indent(&pretty, out, "", "  "); err != nil {
			return err
		}
		fmt.Println(pretty.String())
		return nil
	}
	// With --why the answer is the candidates and how they were ranked;
	// the table is the candidates, and the clusters turned down follow it.
	var lacking []string
	if *why {
		var receipt struct {
			Candidates json.RawMessage `json:"candidates"`
			Trace      struct {
				Rejected []struct {
					Cluster string   `json:"cluster"`
					Missing []string `json:"missing"`
				} `json:"rejected"`
			} `json:"trace"`
		}
		if err := json.Unmarshal(out, &receipt); err != nil {
			return err
		}
		out = receipt.Candidates
		for _, r := range receipt.Trace.Rejected {
			lacking = append(lacking, fmt.Sprintf("%s: cannot run it; what it lacks: %s", r.Cluster, strings.Join(r.Missing, ", ")))
		}
	}
	defer func() {
		for _, l := range lacking {
			fmt.Println(l)
		}
	}()
	var cands []struct {
		Cluster   string   `json:"cluster"`
		FreeNow   bool     `json:"free_now"`
		FreeNodes int      `json:"free_nodes"`
		Matched   []string `json:"matched"`
		Score     float64  `json:"score"`
		Offline   string   `json:"offline"`
		EstWaitS  *int     `json:"est_wait_s"`
		Price     *float64 `json:"price_per_node_hour"`
		Trust     *float64 `json:"trust"`
		Expect    *int     `json:"expected_wait_s"`
		Learned   *int     `json:"learned_wait_s"`
		WaitFrom  string   `json:"wait_from"`
		Out       int      `json:"out"`
		Queues    []struct {
			Queue    string `json:"queue"`
			EstWaitS *int   `json:"est_wait_s"`
		} `json:"queues"`
	}
	if err := json.Unmarshal(out, &cands); err != nil {
		return err
	}
	if len(cands) == 0 {
		fmt.Println("(no feasible clusters)")
		return nil
	}
	// WAIT is the site's own estimate of how long the job would queue there,
	// and PRICE what it says a node costs for an hour. The rest is ours.
	// LEARNED is our own estimate of the wait, from how long jobs we sent
	// there took to start. EXPECT is the wait the ranking used, and under
	// the table is where each came from. OUT is how many jobs we have sent
	// there that have not started. TRUST is how often the site has started
	// what it took.
	dur := func(s *int) string {
		if s == nil {
			return "-"
		}
		return (time.Duration(*s) * time.Second).String()
	}
	row := "%-16s %-7s %-8s %-6s %-9s %-9s %-9s %-4s %-6s %-7s %s\n"
	fmt.Printf(row, "CLUSTER", "SCORE", "FREE-NOW", "FREE", "WAIT", "LEARNED", "EXPECT", "OUT", "TRUST", "PRICE", "MATCHED")
	var notes []string
	for _, c := range cands {
		if c.Offline != "" {
			// Could run there, but nothing can be sent now; what it last
			// reported is not shown as if it were current.
			fmt.Printf(row, c.Cluster, "-", "-", "-", "-", "-", "-", "-", "-", "-", c.Offline)
			continue
		}
		price := "-"
		if c.Price != nil {
			price = strconv.FormatFloat(*c.Price, 'f', -1, 64)
		}
		trust := "-"
		if c.Trust != nil {
			trust = strconv.FormatFloat(*c.Trust, 'f', 2, 64)
		}
		// FREE-NOW and FREE are the control plane's own count of nodes it
		// has placed nothing on. At a site that shares its nodes with other
		// users that says nothing (the site's WAIT does), so it is not shown.
		freeNow, free := strconv.FormatBool(c.FreeNow), strconv.Itoa(c.FreeNodes)
		if c.EstWaitS != nil {
			freeNow, free = "-", "-"
		}
		fmt.Printf(row, c.Cluster, strconv.FormatFloat(c.Score, 'f', 2, 64), freeNow, free, dur(c.EstWaitS), dur(c.Learned), dur(c.Expect),
			strconv.Itoa(c.Out), trust, price, strings.Join(c.Matched, ","))
		if c.WaitFrom != "" {
			notes = append(notes, fmt.Sprintf("%s: EXPECT is from %s", c.Cluster, c.WaitFrom))
		} else {
			notes = append(notes, fmt.Sprintf("%s: no wait is known, and it is ranked as having none", c.Cluster))
		}
		// Where the site lets work into more than one queue, its wait in
		// each: WAIT above is for the queue the job names, or the first.
		if len(c.Queues) > 1 {
			var each []string
			for _, q := range c.Queues {
				each = append(each, q.Queue+" "+dur(q.EstWaitS))
			}
			notes = append(notes, fmt.Sprintf("%s: the site's wait by queue: %s (a job that names none goes to %s)", c.Cluster, strings.Join(each, ", "), c.Queues[0].Queue))
		}
	}
	if len(notes) > 0 {
		fmt.Println()
		for _, n := range notes {
			fmt.Println(n)
		}
	}
	return nil
}

// runRule shows how the control plane chooses between the clusters a job
// could run on, or (rule set) changes it while the control plane runs.
func runRule(args []string) error {
	set := len(args) > 0 && args[0] == "set"
	if set {
		args = args[1:]
	}
	fs := flag.NewFlagSet("rule", flag.ExitOnError)
	server := serverFlag(fs)
	var c api.RuleChange
	if set {
		fs.StringVar(&c.Scorer, "scorer", "default", "how to choose between clusters: "+score.Names)
		fs.Float64Var(&c.WaitValue, "wait-value", 0, "with --scorer cost: what an hour of a job starting sooner is worth")
		fs.StringVar(&c.WaitFrom, "wait-from", "", "the wait a site is ranked on: mixed (the control plane's estimate: what the site says, the starts seen and the waiting seen, each counted by its record there), or stated, starts or waiting alone; site (the default) and learned are the earlier way")
		fs.StringVar(&c.History, "history", "", "what the estimate of waits starts from: none, all (the whole event log), or FROM..TO (those events, taken as just having happened; the same stretch gives every arm of an experiment the same start). Left out, it stays as it is")
		fs.StringVar(&c.UnknownWait, "unknown-wait", "", "for a site that states no wait: learn (the default), none, last, or a duration")
		fs.Float64Var(&c.Explore, "explore", 0, "how far a learned wait is leant to the hopeful side, 0 to 5")
		fs.StringVar(&c.MoveAfter, "move-after", "", "a job a site has not started after this long (3m) is moved when the rule would now send it to another site and expects it to start there in under half the time. Left out, never")
		fs.StringVar(&c.Patience, "patience", "", "a job a site has not started after this long (15m) is taken back and placed again, if another site could take it: no job is left in a queue that does not move. Left out, no limit")
		fs.BoolVar(&c.Forget, "forget", false, "also drop what was learned of every site from work sent there (waits and trust)")
		fs.StringVar(&c.Hold, "hold", "", "also change what decides which waiting jobs are let go to a site: "+hold.Names+" (as `fluxq serve --hold`). Left out, it stays as it is")
	}
	_ = fs.Parse(args)
	if fs.NArg() > 0 {
		return fmt.Errorf("rule: %q is not understood (fluxq rule, or fluxq rule set --scorer NAME)", fs.Arg(0))
	}
	var out []byte
	var err error
	if set {
		// A change says the whole rule: what is not named goes to its default.
		out, _, err = httpDo("POST", *server+"/v1/rule", c)
	} else {
		out, _, err = httpDo("GET", *server+"/v1/rule", nil)
	}
	if err != nil {
		return err
	}
	var info api.RuleInfo
	if err := json.Unmarshal(out, &info); err != nil {
		return err
	}
	fmt.Printf("scorer: %s\nwaits:  %s\n", info.Scorer, info.Waits)
	if info.Hold != "" {
		fmt.Printf("hold:   %s\n", info.Hold)
	}
	if info.Move != "" {
		fmt.Printf("moves:  %s\n", info.Move)
	}
	if info.History != "" {
		fmt.Println(info.History)
	}
	if info.Forgot != nil {
		fmt.Printf("forgot what was learned of %d sites\n", *info.Forgot)
	}
	if set {
		fmt.Println("(in force until the control plane restarts; jobs already placed stay where they are)")
	}
	return nil
}

func runManagers(args []string) error {
	server, _ := serverAndArg(args)
	out, _, err := httpDo("GET", server+"/v1/managers", nil)
	if err != nil {
		return err
	}
	var infos []api.ManagerInfo
	if err := json.Unmarshal(out, &infos); err != nil {
		return err
	}
	yesno := func(b bool) string {
		if b {
			return "yes"
		}
		return "no"
	}
	fmt.Printf("%-16s %-14s %s\n", "MANAGER", "REAL DISPATCH", "EMULATED")
	for _, m := range infos {
		fmt.Printf("%-16s %-14s %s\n", m.Manager, yesno(m.Real), yesno(m.Emulated))
	}
	fmt.Println()
	fmt.Println("REAL DISPATCH=yes: register with backend --config (flux-uri: uri=… ; k8s-job: context=…|kubeconfig=…).")
	fmt.Println("REAL DISPATCH=no:  register with --config emulate=true (satisfy-only; never dispatched).")
	return nil
}

func runJobs(args []string) error {
	fs := flag.NewFlagSet("jobs", flag.ContinueOnError)
	server := serverFlag(fs)
	workflow := fs.String("workflow", "", "only the jobs with this workflow label (attributes.user.workflow)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	path := "/v1/jobs"
	if *workflow != "" {
		path += "?workflow=" + url.QueryEscape(*workflow)
	}
	out, _, err := httpDo("GET", *server+path, nil)
	if err != nil {
		return err
	}
	var jobs []api.JobView
	if err := json.Unmarshal(out, &jobs); err != nil {
		return err
	}
	api.RenderJobs(os.Stdout, jobs, time.Now())
	return nil
}

func runJob(args []string) error {
	server, id := idArg(args)
	if id == "" {
		return fmt.Errorf("usage: fluxq job <id>")
	}
	asJSON := false
	for _, a := range args {
		if a == "--json" || a == "-json" {
			asJSON = true
		}
	}
	out, _, err := httpDo("GET", server+"/v1/jobs/"+id, nil)
	if err != nil {
		return err
	}
	if asJSON {
		fmt.Println(strings.TrimSpace(string(out)))
		return nil
	}
	var j api.JobView
	if err := json.Unmarshal(out, &j); err != nil {
		return err
	}
	at := func(t time.Time) string { return t.Local().Format("2006-01-02 15:04:05") }
	tw := tabwriter.NewWriter(os.Stdout, 0, 2, 2, ' ', 0)
	row := func(k, v string) {
		if v != "" {
			fmt.Fprintf(tw, "%s\t%s\n", k, v)
		}
	}
	row("job", j.ID)
	row("name", j.Spec.Name())
	row("state", string(j.State))
	row("note", j.Note)
	row("command", strings.Join(j.Spec.Command(), " "))
	limit := "none"
	if d := j.Spec.Duration(); d > 0 {
		limit = d.String()
	}
	row("asks for", fmt.Sprintf("%d node(s), time limit %s", j.Spec.Nodes(), limit))
	row("queue", j.Spec.Queue())
	row("submitted", at(j.SubmittedAt))
	row("cluster", j.ClusterID)
	if s := j.Site; s != nil {
		row("attempt", fmt.Sprintf("%d, with agent %s", s.Attempt, s.Agent))
		row("id at the site", s.Native)
		if s.OfferedAt != nil {
			row("offered", at(*s.OfferedAt))
		}
		if s.AcceptedAt != nil {
			row("accepted", at(*s.AcceptedAt))
		}
		if s.EstWaitS != nil {
			row("wait at offer", fmt.Sprintf("%s, as the site reported for a job like this when it was offered", time.Duration(*s.EstWaitS)*time.Second))
		}
		if s.LearnedWaitS != nil {
			row("wait we expected", fmt.Sprintf("%s, from the jobs the control plane had seen start (%d of ours were there and not started)", time.Duration(*s.LearnedWaitS)*time.Second, s.Ahead))
		}
		if s.ExpectedStart != nil {
			when := at(*s.ExpectedStart)
			if j.State == queue.Pending {
				if d := time.Until(*s.ExpectedStart).Round(time.Second); d >= 0 {
					when += fmt.Sprintf(" (in %s)", d)
				} else {
					when += fmt.Sprintf(" (%s ago, and it has not started)", -d)
				}
			}
			row("expected start", when+", by the site's scheduler")
		} else if j.State == queue.Pending {
			row("expected start", "the site's scheduler has not planned a start time for it")
		}
		if s.Restarts > 0 {
			row("restarted", fmt.Sprintf("%d time(s) by the site; last cause: %s", s.Restarts, s.Cause))
		}
	} else {
		row("handle", j.RemoteHandle)
	}
	if err := tw.Flush(); err != nil {
		return err
	}
	// What happened to it, in order. The waits are between these lines.
	if out, _, err := httpDo("GET", server+"/v1/events?after=0&limit=200&job="+url.QueryEscape(id), nil); err == nil {
		var page events.Page
		if json.Unmarshal(out, &page) == nil && len(page.Events) > 0 {
			fmt.Println("\nwhat happened:")
			for _, e := range page.Events {
				fmt.Println("  " + eventLine(e))
			}
		}
	}
	fmt.Println("\n(`fluxq job " + id + " --json` is everything recorded, with how the cluster was chosen)")
	return nil
}

func runCancel(args []string) error {
	server, id := idArg(args)
	if id == "" {
		return fmt.Errorf("usage: fluxq cancel <id>   (or: fluxq cancel all)")
	}
	path := "/v1/jobs/" + id + "/cancel"
	if id == "all" {
		path = "/v1/jobs/cancel"
	}
	out, _, err := httpDo("POST", server+path, nil)
	if err != nil {
		return err
	}
	fmt.Println(strings.TrimSpace(string(out)))
	return nil
}

func runLog(args []string) error {
	server, id := idArg(args)
	if id == "" {
		return fmt.Errorf("usage: fluxq log <id>")
	}
	out, _, err := httpDo("GET", server+"/v1/jobs/"+id+"/log", nil)
	if err != nil {
		return err
	}
	fmt.Print(string(out))
	return nil
}

// sortedKeys gives a stable display order for the subsystem map.
func sortedKeys(m map[string][]string) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// runEvents prints the control plane's event log from a cursor. With
// --follow it keeps a request open and prints each event as it happens.
func runEvents(args []string) error {
	fs := flag.NewFlagSet("events", flag.ContinueOnError)
	server := serverFlag(fs)
	after := fs.Int64("after", 0, "the number of the last event already seen; -1 is from now")
	job := fs.String("job", "", "only this job's events")
	workflow := fs.String("workflow", "", "only events of jobs with this workflow label")
	kind := fs.String("kind", "", "only this kind, or with a trailing dot every kind under it (job. or site.)")
	follow := fs.Bool("follow", false, "wait for more events and print them as they happen")
	until := fs.Bool("until-done", false, "with --job and --follow: stop when the job has ended, and exit 1 unless it completed")
	asJSON := fs.Bool("json", false, "one JSON object a line")
	head := fs.Bool("head", false, "print the number of the newest event and nothing else: a mark in the log, for `fluxq rule set --history FROM..TO`")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *until && (*job == "" || !*follow) {
		return fmt.Errorf("--until-done needs --job and --follow")
	}
	if *job != "" {
		// Following a job that does not exist would wait for ever.
		if _, _, err := httpDo("GET", *server+"/v1/jobs/"+url.PathEscape(*job), nil); err != nil {
			return fmt.Errorf("job %s: %w", *job, err)
		}
	}
	if *head {
		out, _, err := httpDo("GET", *server+"/v1/events?after=-1", nil)
		if err != nil {
			return err
		}
		var page events.Page
		if err := json.Unmarshal(out, &page); err != nil {
			return err
		}
		fmt.Println(page.Next)
		return nil
	}
	q := url.Values{}
	for k, v := range map[string]string{"job": *job, "workflow": *workflow, "kind": *kind} {
		if v != "" {
			q.Set(k, v)
		}
	}
	cursor := strconv.FormatInt(*after, 10)
	for {
		q.Set("after", cursor)
		if *follow && cursor != "-1" {
			q.Set("wait", "30")
		}
		out, _, err := httpDo("GET", *server+"/v1/events?"+q.Encode(), nil)
		if err != nil {
			return err
		}
		var page events.Page
		if err := json.Unmarshal(out, &page); err != nil {
			return err
		}
		if page.Missed > 0 {
			fmt.Fprintf(os.Stderr, "%d events before %d are no longer kept\n", page.Missed, page.Next+1)
		}
		for _, e := range page.Events {
			if *asJSON {
				line, _ := json.Marshal(e)
				fmt.Println(string(line))
			} else {
				fmt.Println(eventLine(e))
			}
			if *until && e.Terminal() {
				if e.Kind != "job.completed" {
					return fmt.Errorf("%s %s", e.Job, e.State)
				}
				return nil
			}
		}
		cursor = strconv.FormatUint(page.Next, 10)
		if !*follow {
			return nil
		}
	}
}

func eventLine(e events.Event) string {
	var b strings.Builder
	fmt.Fprintf(&b, "%-6d %s  %-18s", e.Seq, e.At.Local().Format("15:04:05"), e.Kind)
	if e.Job != "" {
		fmt.Fprintf(&b, " %s", e.Job)
	}
	if e.Attempt > 0 {
		fmt.Fprintf(&b, "#%d", e.Attempt)
	}
	if e.Cluster != "" {
		fmt.Fprintf(&b, " @%s", e.Cluster)
	}
	if e.Cause != "" {
		fmt.Fprintf(&b, " cause=%s", e.Cause)
	}
	if e.Exit != nil {
		fmt.Fprintf(&b, " exit=%d", *e.Exit)
	}
	if e.Detail != "" {
		fmt.Fprintf(&b, "  %s", e.Detail)
	}
	return b.String()
}
