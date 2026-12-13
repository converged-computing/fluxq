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
	"time"

	"github.com/converged-computing/fluxq/pkg/api"
	"github.com/converged-computing/fluxq/pkg/events"
	"github.com/converged-computing/fluxq/pkg/graph"
	"github.com/converged-computing/fluxq/pkg/identity"
	"github.com/converged-computing/fluxq/pkg/queue"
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
		return fmt.Errorf("cluster: want register|list|unregister|subsystem")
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
	_ = fs.Parse(args)
	out, _, err := httpDo("GET", *server+"/v1/clusters", nil)
	if err != nil {
		return err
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
		return fmt.Errorf("cluster subsystem: want register|unregister")
	}
	switch args[0] {
	case "register", "add":
		return subsystemRegister(args[1:])
	case "unregister", "rm":
		return subsystemUnregister(args[1:])
	case "from-flux":
		return subsystemFromFlux(args[1:])
	default:
		return fmt.Errorf("cluster subsystem: unknown subcommand %q", args[0])
	}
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
		signed, err := identity.SignJobspec(priv, js, identity.SignOptions{Sites: sites})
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
	server, js, err := jobFromFile(fs, args)
	if err != nil {
		return err
	}
	out, _, err := httpDo("POST", server+"/v1/jobs/satisfy", js)
	if err != nil {
		return err
	}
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
	}
	if err := json.Unmarshal(out, &cands); err != nil {
		return err
	}
	if len(cands) == 0 {
		fmt.Println("(no feasible clusters)")
		return nil
	}
	// WAIT is the site's own estimate of how long the job would queue there,
	// and PRICE what it says a node costs for an hour. TRUST and EXPECT are
	// ours: how often the site has started what it took, and the wait we
	// expect given its record, which is what the ranking uses.
	fmt.Printf("%-16s %-7s %-8s %-6s %-8s %-8s %-6s %-7s %s\n", "CLUSTER", "SCORE", "FREE-NOW", "FREE", "WAIT", "EXPECT", "TRUST", "PRICE", "MATCHED")
	for _, c := range cands {
		if c.Offline != "" {
			// Could run there, but nothing can be sent now; what it last
			// reported is not shown as if it were current.
			fmt.Printf("%-16s %-7s %-8s %-6s %-8s %-8s %-6s %-7s %s\n", c.Cluster, "-", "-", "-", "-", "-", "-", "-", c.Offline)
			continue
		}
		wait := "-"
		if c.EstWaitS != nil {
			wait = (time.Duration(*c.EstWaitS) * time.Second).String()
		}
		price := "-"
		if c.Price != nil {
			price = strconv.FormatFloat(*c.Price, 'f', -1, 64)
		}
		expect, trust := "-", "-"
		if c.Expect != nil {
			expect = (time.Duration(*c.Expect) * time.Second).String()
		}
		if c.Trust != nil {
			trust = strconv.FormatFloat(*c.Trust, 'f', 2, 64)
		}
		fmt.Printf("%-16s %-7.2f %-8v %-6d %-8s %-8s %-6s %-7s %s\n", c.Cluster, c.Score, c.FreeNow, c.FreeNodes, wait, expect, trust, price, strings.Join(c.Matched, ","))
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
	var jobs []queue.Job
	if err := json.Unmarshal(out, &jobs); err != nil {
		return err
	}
	api.RenderTable(os.Stdout, jobs)
	return nil
}

func runJob(args []string) error {
	server, id := idArg(args)
	if id == "" {
		return fmt.Errorf("usage: fluxq job <id>")
	}
	out, _, err := httpDo("GET", server+"/v1/jobs/"+id, nil)
	if err != nil {
		return err
	}
	fmt.Println(strings.TrimSpace(string(out)))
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
