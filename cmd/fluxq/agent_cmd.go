package main

// Identity and site-agent commands.
//
//	fluxq key generate                      # make your user key (once, on your own machine)
//	fluxq serve --owner-key <pub> --tls-auto DIR --queue sqlite
//	fluxq enroll --cluster hazel --manager flux      # prints a single-use token
//	FLUXQ_ENROLL_TOKEN=T fluxq agent init --dir D --principal <your public key>    # on the site
//	fluxq agent run  --dir D                                            # on the site
//	fluxq agents                            # who is enrolled, and are they reporting
//	fluxq agent revoke --id agt_...
//
// Client settings come from the environment:
//
//	FLUXQ_KEY     path to your private key (default ~/.config/fluxq/user.key, if it exists)
//	FLUXQ_PIN     the server's TLS key pin (printed by serve), for a self-signed server
//	FLUXQ_CACERT  or a CA bundle to trust instead

import (
	"crypto/ed25519"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"

	"github.com/converged-computing/fluxq/pkg/api"
	"github.com/converged-computing/fluxq/pkg/identity"
	"github.com/converged-computing/fluxq/pkg/protocol"
	"github.com/converged-computing/fluxq/pkg/siteagent"
)

func defaultKeyPath() string {
	home, err := os.UserHomeDir()
	if err != nil {
		return ""
	}
	return filepath.Join(home, ".config", "fluxq", "user.key")
}

// loadUserKey reads the key named by the environment. It is read on each use:
// a command makes a request or two, and nothing is gained by holding a private
// key in memory any longer than that.
func loadUserKey() (ed25519.PrivateKey, error) {
	path := os.Getenv("FLUXQ_KEY")
	if path == "" {
		path = defaultKeyPath()
		if _, err := os.Stat(path); err != nil {
			return nil, nil // no key configured: unsigned, as before
		}
	}
	priv, err := identity.LoadPrivate(path)
	if err != nil {
		return nil, fmt.Errorf("user key: %w", err)
	}
	return priv, nil
}

// userKey returns the caller's private key, or nil when none is configured.
func userKey() (ed25519.PrivateKey, string, error) {
	priv, err := loadUserKey()
	if err != nil || priv == nil {
		return nil, "", err
	}
	return priv, identity.KeyID(priv.Public().(ed25519.PublicKey)), nil
}

// apiClient is the HTTP client for the control plane named by the environment.
func apiClient() (*http.Client, error) {
	opt := identity.ClientOptions{Pin: os.Getenv("FLUXQ_PIN"), CAFile: os.Getenv("FLUXQ_CACERT")}
	return opt.HTTPClient(60 * time.Second)
}

func runKey(args []string) error {
	if len(args) == 0 || args[0] != "generate" {
		return fmt.Errorf("usage: fluxq key generate [--out PATH]")
	}
	fs := flag.NewFlagSet("key generate", flag.ExitOnError)
	out := fs.String("out", defaultKeyPath(), "where to write the private key")
	_ = fs.Parse(args[1:])
	pub, priv, err := identity.GenerateKey()
	if err != nil {
		return err
	}
	if err := identity.SavePrivate(*out, priv); err != nil {
		return fmt.Errorf("write %s: %w (an existing key is never overwritten)", *out, err)
	}
	fmt.Printf("private key: %s   (keep it on this machine; it signs your jobs)\n", *out)
	fmt.Printf("key id:      %s\n", identity.KeyID(pub))
	fmt.Printf("public key:  %s\n", identity.EncodePublic(pub))
	fmt.Println("\ngive the public key to `fluxq serve --owner-key` and to `fluxq agent init --principal` on each site")
	return nil
}

func runEnroll(args []string) error {
	fs := flag.NewFlagSet("enroll", flag.ExitOnError)
	server := serverFlag(fs)
	cluster := fs.String("cluster", "", "name the site will have in the fleet")
	manager := fs.String("manager", "flux", "the site's scheduler, which its agent will drive: flux | slurm | kubernetes (slurm is not yet tested on a real cluster)")
	allocations := fs.Bool("allocations", false, "let the agent add allocations the user makes at the site (`fluxq agent alloc`) as owned clusters, used ahead of the shared queue")
	owned := fs.Bool("owned", false, "the resources are an allocation you hold (allocate from them) rather than a shared queue (submit and wait)")
	ttl := fs.Duration("ttl", 15*time.Minute, "how long the token can be used")
	_ = fs.Parse(args)
	if *cluster == "" {
		return fmt.Errorf("usage: fluxq enroll --cluster NAME [--manager flux|slurm|kubernetes] [--owned] [--allocations] [--ttl 15m]")
	}
	known := false
	for _, m := range siteagent.Managers {
		known = known || m == *manager
	}
	if !known {
		return fmt.Errorf("--manager %q: an agent drives one of: %s", *manager, strings.Join(siteagent.Managers, ", "))
	}
	req := map[string]any{"cluster": *cluster, "manager": *manager, "owned": *owned, "ttl_s": int(ttl.Seconds())}
	if *allocations {
		req["scopes"] = []string{protocol.ScopeReport, protocol.ScopeAcceptWork, protocol.ScopeAllocate}
	}
	out, _, err := httpDo("POST", *server+"/v1/agents/enroll", req)
	if err != nil {
		return err
	}
	var resp api.EnrollResponse
	if err := json.Unmarshal(out, &resp); err != nil {
		return err
	}
	fmt.Printf("enrollment token for %q (single use, expires %s):\n\n%s\n\n", resp.Cluster,
		resp.ExpiresAt.Local().Format(time.Kitchen), resp.Token)
	fmt.Println("on the site, run:")
	fmt.Println("  export FLUXQ_ENROLL_TOKEN='<token>'    # the environment, not --token: other users can read a command line")
	fmt.Printf("  fluxq agent init --dir ~/.fluxq-agent --cluster %s --principal <your public key>\n", resp.Cluster)
	fmt.Println("  fluxq agent run  --dir ~/.fluxq-agent")
	return nil
}

func runAgents(args []string) error {
	fs := flag.NewFlagSet("agents", flag.ExitOnError)
	server := serverFlag(fs)
	_ = fs.Parse(args)
	out, _, err := httpDo("GET", *server+"/v1/agents", nil)
	if err != nil {
		return err
	}
	var infos []api.AgentInfo
	if err := json.Unmarshal(out, &infos); err != nil {
		return err
	}
	tw := tabwriter.NewWriter(os.Stdout, 0, 2, 2, ' ', 0)
	fmt.Fprintln(tw, "AGENT\tCLUSTER\tMANAGER\tKIND\tKEY\tLAST SEEN\tTRUST\tSTATUS")
	for _, a := range infos {
		kind := "shared"
		if a.Owned {
			kind = "owned"
		}
		status := "ok"
		if !a.Placeable {
			status = a.Why
		}
		// TRUST is the chance a job sent to the site now starts there, with
		// the counts behind it and what its wait estimates are multiplied by.
		trust := "-"
		if s := a.Standing; s != nil {
			trust = fmt.Sprintf("%.2f (started %d of its last %d; waits x%.2f)", s.Trust, s.Kept, s.Kept+s.Broken, s.WaitFactor)
		}
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s ago\t%s\t%s\n", a.ID, a.Cluster, a.Manager, kind, a.Key,
			time.Since(a.LastSeen).Round(time.Second), trust, status)
		// An allocation the agent holds is listed under it, as the cluster
		// it is in the fleet.
		for _, al := range a.Allocations {
			status := al.State
			if al.State == protocol.AllocActive {
				status = "ok, " + time.Until(al.ExpiresAt).Round(time.Second).String() + " left"
				if !a.Placeable {
					status = a.Why // reached through the same agent, so offline with it
				}
			} else {
				status = "waiting for the site to start it"
			}
			fmt.Fprintf(tw, "  └ %s\t%s\t%s\t%s\t\t\t\t%s\n", al.Native, protocol.AllocCluster(a.Cluster, al.Alloc), a.Manager, "owned", status)
		}
	}
	return tw.Flush()
}

func runAgent(args []string) error {
	if len(args) == 0 {
		return fmt.Errorf("usage: fluxq agent init|run|pause|resume|alloc|allocs|release|revoke ...")
	}
	switch args[0] {
	case "init":
		fs := flag.NewFlagSet("agent init", flag.ExitOnError)
		dir := fs.String("dir", "", "agent directory (created, mode 0700)")
		token := fs.String("token", os.Getenv("FLUXQ_ENROLL_TOKEN"), "enrollment token from `fluxq enroll`; prefer $FLUXQ_ENROLL_TOKEN, which other users on the machine cannot read from the process list")
		cluster := fs.String("cluster", "", "the cluster name you enrolled; if given, the control plane's answer must match it")
		principal := fs.String("principal", "", "public key (text or file) of the user whose signed jobs this agent will run")
		insecure := fs.Bool("allow-plain-http", false, "allow an http://localhost control plane (testing only)")
		_ = fs.Parse(args[1:])
		var missing []string
		if *dir == "" {
			missing = append(missing, "--dir")
		}
		if *token == "" {
			missing = append(missing, "$FLUXQ_ENROLL_TOKEN (the token `fluxq enroll` printed; it must be exported in this shell)")
		}
		if *principal == "" {
			missing = append(missing, "--principal")
		}
		if len(missing) > 0 {
			return fmt.Errorf("agent init: missing %s\nusage: FLUXQ_ENROLL_TOKEN=T fluxq agent init --dir D --principal PUBKEY [--cluster NAME]", strings.Join(missing, ", "))
		}
		cfg, err := siteagent.Init(siteagent.InitOptions{Dir: *dir, Token: *token, Principal: *principal, AllowPlainHTTP: *insecure, Cluster: *cluster})
		if err != nil {
			return err
		}
		fmt.Printf("enrolled as %s for cluster %q at %s\n", cfg.Agent, cfg.Cluster, cfg.URL)
		fmt.Printf("site policy: %s   <- review the limits before running\n", siteagent.PolicyPath(*dir))
		return nil
	case "run":
		fs := flag.NewFlagSet("agent run", flag.ExitOnError)
		dir := fs.String("dir", "", "agent directory")
		once := fs.Bool("once", false, "do one pull and exit")
		longPoll := fs.Bool("long-poll", false, "let the control plane hold each pull open (up to one interval) so offers arrive at once; default is a plain pull per interval")
		config := fs.String("config", "", "options file (default: agent.yaml in the agent directory, which `agent init` writes with every option explained)")
		waitEst := fs.String("wait", "", "how the site estimates a new job's wait: fcfs | windowed (overrides the options file)")
		declineOver := fs.Duration("decline-over-wait", 0, "turn away work that would wait in the shared queue longer than this; 0 takes all that policy allows (overrides the options file)")
		returnAfter := fs.Duration("return-after", 0, "hand back work that has not started after this long in the shared queue, to be placed elsewhere; 0 leaves it queued (overrides the options file)")
		price := fs.Float64("price", -1, "what one node here costs you for an hour, told to the control plane; -1 says nothing (overrides the options file)")
		_ = fs.Parse(args[1:])
		if *dir == "" {
			return fmt.Errorf("usage: fluxq agent run --dir D [--once] [--config FILE] [--long-poll] [--wait fcfs|windowed] [--decline-over-wait 30m] [--return-after 2h] [--price 1.50]")
		}
		path := *config
		if path == "" {
			path = siteagent.OptionsPath(*dir)
		} else if _, err := os.Stat(path); err != nil {
			return fmt.Errorf("--config: %w", err)
		}
		opt, err := siteagent.LoadOptions(path)
		if err != nil {
			return err
		}
		// A flag that was given wins over the file, for this run.
		fs.Visit(func(f *flag.Flag) {
			switch f.Name {
			case "long-poll":
				opt.LongPoll = longPoll
			case "wait":
				opt.Wait = waitEst
			case "decline-over-wait":
				text := declineOver.String()
				opt.DeclineOverWait = &text
			case "return-after":
				text := returnAfter.String()
				opt.ReturnAfter = &text
			case "price":
				opt.PricePerNodeHour = price
			}
		})
		resolved, err := opt.Resolve()
		if err != nil {
			return err
		}
		cfg, err := siteagent.ReadConfig(*dir)
		if err != nil {
			return err
		}
		backend, err := siteagent.BackendFor(cfg.Manager, resolved)
		if err != nil {
			return err
		}
		logger := log.New(os.Stdout, "agent ", log.Ltime)
		a, err := siteagent.Open(*dir, backend, logger)
		if err != nil {
			return err
		}
		if err := resolved.Apply(a); err != nil {
			return err
		}
		mode := "plain pull"
		if a.Config.LongPoll {
			mode = "long poll"
		}
		logger.Printf("agent %s for cluster %q -> %s (%s every %ds)", a.Config.Agent, a.Config.Cluster, a.Config.URL, mode, a.Config.HeartbeatS)
		decline := "takes all that policy allows"
		if resolved.DeclineOverWait > 0 {
			decline = "declines work that would wait over " + resolved.DeclineOverWait.String()
		}
		if resolved.ReturnAfter > 0 {
			decline += "; hands back work not started after " + resolved.ReturnAfter.String()
		}
		logger.Printf("scheduler %s; wait estimate %s; %s (options: %s)", backend.Name(), resolved.Wait, decline, path)
		if *once {
			_, err := a.Step(0)
			return err
		}
		stop := make(chan struct{})
		sig := make(chan os.Signal, 1)
		signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
		go func() { <-sig; close(stop) }()
		return a.Run(stop)
	case "alloc":
		// Run by the user at the site, with the user's own credentials there.
		fs := flag.NewFlagSet("agent alloc", flag.ExitOnError)
		dir := fs.String("dir", "", "agent directory")
		name := fs.String("name", "", "a name for the allocation (default a1, a2, ...)")
		nodes := fs.Int("nodes", 1, "nodes to ask the site for")
		walltime := fs.Duration("time", time.Hour, "how long to hold them")
		queue := fs.String("queue", "", "site queue to ask in")
		bank := fs.String("bank", "", "site bank to charge")
		_ = fs.Parse(args[1:])
		if *dir == "" {
			return fmt.Errorf("usage: fluxq agent alloc --dir D --nodes N --time 1h [--name A] [--queue Q] [--bank B]")
		}
		cfg, err := siteagent.ReadConfig(*dir)
		if err != nil {
			return err
		}
		if cfg.Scopes != nil && !contains(cfg.Scopes, protocol.ScopeAllocate) {
			return fmt.Errorf("this agent was not enrolled to add allocations; enroll the site again with `fluxq enroll --cluster %s --allocations`", cfg.Cluster)
		}
		if *name == "" {
			have, _ := siteagent.LoadAllocations(*dir)
			for i := 1; *name == ""; i++ {
				n := fmt.Sprintf("a%d", i)
				taken := false
				for _, a := range have {
					taken = taken || a.Name == n
				}
				if !taken {
					*name = n
				}
			}
		}
		backend, err := siteagent.BackendOf(*dir)
		if err != nil {
			return err
		}
		a, err := siteagent.NewAllocation(*dir, backend, siteagent.AllocRequest{Name: *name, Nodes: *nodes,
			Walltime: *walltime, Queue: *queue, Bank: *bank}, time.Now())
		if err != nil {
			return err
		}
		fmt.Printf("asked the site for %d node(s) for %s: %s\n", a.Nodes, *walltime, a.Native)
		fmt.Printf("when it starts, the agent running on %s adds it to the fleet as %q,\n", *dir, protocol.AllocCluster(cfg.Cluster, a.Name))
		fmt.Println("and jobs are sent there first while it has room. Release it early with:")
		fmt.Printf("  fluxq agent release --dir %s --name %s\n", *dir, a.Name)
		return nil
	case "allocs":
		fs := flag.NewFlagSet("agent allocs", flag.ExitOnError)
		dir := fs.String("dir", "", "agent directory")
		_ = fs.Parse(args[1:])
		if *dir == "" {
			return fmt.Errorf("usage: fluxq agent allocs --dir D")
		}
		cfg, err := siteagent.ReadConfig(*dir)
		if err != nil {
			return err
		}
		list, err := siteagent.LoadAllocations(*dir)
		if err != nil {
			return err
		}
		backend, err := siteagent.BackendOf(*dir)
		if err != nil {
			return err
		}
		allocator, ok := backend.(siteagent.Allocator)
		if !ok {
			return fmt.Errorf("the %s backend cannot make allocations", backend.Name())
		}
		tw := tabwriter.NewWriter(os.Stdout, 0, 2, 2, ' ', 0)
		fmt.Fprintln(tw, "NAME\tCLUSTER\tNATIVE\tNODES\tSTATE")
		for _, a := range list {
			state := "over"
			if st, err := allocator.Allocation(a.Native); err != nil {
				state = "unknown (" + err.Error() + ")"
			} else if st.State == protocol.AllocActive {
				state = "active, " + time.Until(st.ExpiresAt).Round(time.Second).String() + " left"
			} else if st.State != "" {
				state = st.State
			}
			fmt.Fprintf(tw, "%s\t%s\t%s\t%d\t%s\n", a.Name, protocol.AllocCluster(cfg.Cluster, a.Name), a.Native, a.Nodes, state)
		}
		return tw.Flush()
	case "release":
		fs := flag.NewFlagSet("agent release", flag.ExitOnError)
		dir := fs.String("dir", "", "agent directory")
		name := fs.String("name", "", "allocation to give back")
		_ = fs.Parse(args[1:])
		if *dir == "" || *name == "" {
			return fmt.Errorf("usage: fluxq agent release --dir D --name A")
		}
		backend, err := siteagent.BackendOf(*dir)
		if err != nil {
			return err
		}
		if err := siteagent.ReleaseAllocation(*dir, backend, *name); err != nil {
			return err
		}
		fmt.Println("released", *name)
		return nil
	case "options":
		// Shows what `agent run` would use, and writes the commented template
		// into a directory that was enrolled before there was one.
		fs := flag.NewFlagSet("agent options", flag.ExitOnError)
		dir := fs.String("dir", "", "agent directory")
		_ = fs.Parse(args[1:])
		if *dir == "" {
			return fmt.Errorf("usage: fluxq agent options --dir D")
		}
		cfg, err := siteagent.ReadConfig(*dir)
		if err != nil {
			return err
		}
		wrote, err := siteagent.WriteOptionsTemplate(*dir)
		if err != nil {
			return err
		}
		path := siteagent.OptionsPath(*dir)
		if wrote {
			fmt.Printf("wrote %s with every option commented out at its default\n", path)
		}
		opt, err := siteagent.LoadOptions(path)
		if err != nil {
			return err
		}
		r, err := opt.Resolve()
		if err != nil {
			return err
		}
		fmt.Printf("options file:       %s\n", path)
		fmt.Printf("scheduler:          %s (set when the site was enrolled)\n", cfg.Manager)
		fmt.Printf("long_poll:          %v\n", r.LongPoll || cfg.LongPoll)
		fmt.Printf("wait:               %s\n", r.Wait)
		fmt.Printf("decline_over_wait:  %s\n", r.DeclineOverWait)
		fmt.Printf("return_after:       %s\n", r.ReturnAfter)
		fmt.Printf("price_per_node_hour: %v\n", r.PricePerNodeHour)
		if cfg.Manager == "kubernetes" {
			k := r.Kubernetes
			fmt.Printf("kubernetes:         namespace=%q context=%q kubeconfig=%q image=%q\n", k.Namespace, k.Context, k.Kubeconfig, k.Image)
		}
		return nil
	case "pause", "resume":
		fs := flag.NewFlagSet("agent "+args[0], flag.ExitOnError)
		dir := fs.String("dir", "", "agent directory")
		reason := fs.String("reason", "", "why (pause only; kept in the agent directory for whoever looks next)")
		_ = fs.Parse(args[1:])
		if *dir == "" {
			return fmt.Errorf("usage: fluxq agent %s --dir D", args[0])
		}
		if args[0] == "pause" {
			if err := siteagent.Pause(*dir, *reason); err != nil {
				return err
			}
			fmt.Println("paused: the agent takes no new work from its next pull on. Jobs already at the site keep running and are still reported.")
			fmt.Println("        `fluxq agent resume --dir " + *dir + "` to carry on")
			return nil
		}
		if err := siteagent.Resume(*dir); err != nil {
			return err
		}
		fmt.Println("resumed: the agent takes work again from its next pull on")
		return nil
	case "revoke":
		fs := flag.NewFlagSet("agent revoke", flag.ExitOnError)
		server := serverFlag(fs)
		id := fs.String("id", "", "agent id")
		_ = fs.Parse(args[1:])
		if *id == "" {
			return fmt.Errorf("usage: fluxq agent revoke --id agt_...")
		}
		if _, _, err := httpDo("POST", *server+"/v1/agents/"+*id+"/revoke", nil); err != nil {
			return err
		}
		fmt.Println("revoked", strings.TrimSpace(*id))
		return nil
	}
	return fmt.Errorf("unknown agent command %q (want init|run|pause|resume|alloc|allocs|release|revoke)", args[0])
}

func contains(xs []string, x string) bool {
	for _, v := range xs {
		if v == x {
			return true
		}
	}
	return false
}
