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
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"

	"github.com/converged-computing/fluxq/pkg/agentlink"
	"github.com/converged-computing/fluxq/pkg/api"
	"github.com/converged-computing/fluxq/pkg/identity"
	"github.com/converged-computing/fluxq/pkg/protocol"
	"github.com/converged-computing/fluxq/pkg/provisioner"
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
	manager := fs.String("manager", protocol.ManagerAuto, "the site's scheduler, which its agent will drive: auto (the agent finds Flux or Slurm itself when it starts) | flux | slurm | kubernetes")
	allocations := fs.Bool("allocations", false, "let the agent add allocations the user makes at the site (`fluxq agent alloc`) as owned clusters, used ahead of the shared queue")
	owned := fs.Bool("owned", false, "the resources are an allocation you hold (allocate from them) rather than a shared queue (submit and wait)")
	ttl := fs.Duration("ttl", 15*time.Minute, "how long the token can be used")
	prov := fs.Bool("provisioner", false, "enroll a provisioner: an agent that creates the instances each job runs on (its site policy's provision section says which, and its provisioner.json names the program that does it)")
	_ = fs.Parse(args)
	if *prov {
		*manager = provisionerManager
	}
	if *cluster == "" {
		return fmt.Errorf("usage: fluxq enroll --cluster NAME [--manager auto|flux|slurm|kubernetes] [--owned] [--allocations] [--provisioner] [--ttl 15m]")
	}
	known := *prov || *manager == protocol.ManagerAuto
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
	if *prov {
		req["scopes"] = []string{protocol.ScopeReport, protocol.ScopeAcceptWork, protocol.ScopeProvision}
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
	fmt.Printf("  fluxq agent init --cluster %s --principal <your public key>\n", resp.Cluster)
	fmt.Println("  fluxq agent run  --cluster " + resp.Cluster)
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
	if err := tw.Flush(); err != nil {
		return err
	}
	// Sites that asked to join and wait for the owner. An older control
	// plane has no such list, which is not an error.
	if out, _, err := httpDo("GET", *server+"/v1/agents/joins", nil); err == nil {
		var joins []agentlink.Join
		if json.Unmarshal(out, &joins) == nil && len(joins) > 0 {
			fmt.Println("\nwaiting for your approval (compare KEY with what `agent init` printed at the site):")
			tw := tabwriter.NewWriter(os.Stdout, 0, 2, 2, ' ', 0)
			fmt.Fprintln(tw, "CLUSTER\tMANAGER\tKEY\tASKS FOR\tASKED\tTO ADMIT IT")
			for _, j := range joins {
				asks := "jobs"
				if j.Allocations {
					asks = "jobs, allocations"
				}
				if j.Provisioner {
					asks = "jobs, creating instances to run them"
				}
				fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s ago\tfluxq agent approve --cluster %s\n", j.Cluster, j.Manager, j.Key, asks,
					time.Since(j.AskedAt).Round(time.Second), j.Cluster)
			}
			return tw.Flush()
		}
	}
	return nil
}

func runAgent(args []string) error {
	if len(args) == 0 {
		return fmt.Errorf("usage: fluxq agent init|expect|approve|deny|check|run|log|pause|resume|alloc|allocs|release|revoke ...")
	}
	switch args[0] {
	case "init":
		fs := flag.NewFlagSet("agent init", flag.ExitOnError)
		dir := fs.String("dir", "", "the root under which each site's agent has its own directory, ROOT/NAME for --cluster NAME (created, mode 0700; default ~/.fluxq-agent)")
		token := fs.String("token", os.Getenv("FLUXQ_ENROLL_TOKEN"), "enrollment token from `fluxq enroll`, for a site invited that way; prefer $FLUXQ_ENROLL_TOKEN, which other users on the machine cannot read from the process list. Without one the agent asks to join and waits for the owner to approve it")
		cluster := fs.String("cluster", "", "the name to ask for (or, with a token, the name you enrolled, which the answer must match)")
		principal := fs.String("principal", "", "public key (text or file) of the user whose signed jobs this agent will run. When asking to join it can be left out: the agent then trusts the owner who approves it")
		server := fs.String("server", os.Getenv("FLUXQ_SERVER"), "the control plane's URL, when asking to join (default $FLUXQ_SERVER)")
		pin := fs.String("pin", os.Getenv("FLUXQ_PIN"), "the control plane's TLS key pin, when asking to join (default $FLUXQ_PIN); it is public")
		allocations := fs.Bool("allocations", false, "when asking to join: ask to add allocations made here (`fluxq agent alloc`) to the fleet")
		wait := fs.Duration("wait", 30*time.Minute, "when asking to join: how long to wait for the owner's approval")
		insecure := fs.Bool("allow-plain-http", false, "allow an http://localhost control plane (testing only)")
		prov := fs.Bool("provisioner", false, "when asking to join: join as a provisioner, an agent that creates the instances each job runs on. --cloud names its settings")
		cloudFile := fs.String("cloud", "", "with --provisioner: the provisioner's settings (a provisioner.json; see `fluxq agent init --help-cloud`), copied into the agent's directory with the template and offers file it names")
		interactive := fs.Bool("interactive", false, "after joining, ask for the site policy's limits (nodes, time, jobs, queue, bank, output) and write them to policy.json; Enter keeps each default")
		_ = fs.Parse(args[1:])
		var missing []string
		if *principal == "" && *token != "" {
			missing = append(missing, "--principal (an enrollment token is set, in $FLUXQ_ENROLL_TOKEN or --token, and a token needs it; unset the token to ask to join instead)")
		}
		if *token == "" {
			if *server == "" {
				missing = append(missing, "$FLUXQ_SERVER (or --server)")
			}
			if *pin == "" && !*insecure {
				missing = append(missing, "$FLUXQ_PIN (or --pin)")
			}
			if *cluster == "" {
				missing = append(missing, "--cluster")
			}
		}
		if *prov && *token != "" {
			return fmt.Errorf("agent init: --provisioner is for asking to join; an enrollment token already says what the agent is (`fluxq enroll --provisioner`)")
		}
		if (*cloudFile != "") != *prov && *token == "" {
			return fmt.Errorf("agent init: --provisioner and --cloud FILE go together: a provisioner needs its cloud's settings, and only a provisioner has any")
		}
		var cloud *cloudSettings
		if *cloudFile != "" {
			// Read before anything is asked of the control plane: a file
			// that cannot be used must not leave a half-made agent behind.
			c, err := readCloudSettings(*cloudFile)
			if err != nil {
				return fmt.Errorf("agent init: --cloud: %w", err)
			}
			cloud = c
		}
		if len(missing) > 0 {
			return fmt.Errorf("agent init: missing %s\nusage: FLUXQ_SERVER=URL FLUXQ_PIN=PIN fluxq agent init --cluster NAME [--dir ROOT] [--allocations] [--principal PUBKEY] [--interactive]\n   or: FLUXQ_SERVER=URL FLUXQ_PIN=PIN fluxq agent init --cluster NAME --provisioner --cloud FILE [--interactive]\n   or: FLUXQ_ENROLL_TOKEN=T fluxq agent init --cluster NAME --principal PUBKEY [--dir ROOT]\n(the agent is kept in ROOT/NAME; ROOT is ~/.fluxq-agent unless --dir says otherwise)", strings.Join(missing, ", "))
		}
		// With no --dir the agent's directory is named for the site:
		// ~/.fluxq-agent/NAME. Home is often one mount across a centre's
		// clusters, and each site's agent needs its own.
		if d, err := newAgentDir(*dir, *cluster); err != nil {
			return fmt.Errorf("agent init: %w", err)
		} else {
			*dir = d
		}
		opt := siteagent.InitOptions{Dir: *dir, Token: *token, Principal: *principal, AllowPlainHTTP: *insecure, Cluster: *cluster}
		if *token == "" {
			opt.Server, opt.Pin, opt.Allocations, opt.Wait, opt.Provisioner = *server, *pin, *allocations, *wait, *prov
			opt.Asked = func(key string) {
				fmt.Printf("asked %s to join as %q. This agent's key: %s\n", *server, *cluster, key)
				// The owner's key is here ($FLUXQ_KEY), so this is the owner
				// asking: approve it with that key, tied to the key just made.
				if priv, id, _ := userKey(); priv != nil {
					if _, _, err := httpDo("POST", strings.TrimRight(*server, "/")+"/v1/agents/joins/"+*cluster+"/approve", map[string]string{"key": key}); err == nil {
						fmt.Printf("approved it with your key %s, which is on this machine\n", id)
						return
					} else {
						fmt.Printf("could not approve it with the key here (%s): %v\n", id, err)
					}
				}
				fmt.Println("waiting for the owner to approve it, from where their key is:")
				fmt.Printf("  fluxq agents                          # shows this request and that key\n")
				fmt.Printf("  fluxq agent approve --cluster %s\n", *cluster)
			}
		}
		var trusts string
		opt.Trusted = func(key string) { trusts = key }
		cfg, err := siteagent.Init(opt)
		if err != nil {
			return err
		}
		if *principal == "" {
			fmt.Printf("let in. This agent runs only jobs signed by the owner's key, %s (yours: `fluxq agents` on your machine signs with it)\n", trusts)
		}
		fmt.Printf("enrolled as %s for cluster %q at %s\n", cfg.Agent, cfg.Cluster, cfg.URL)
		path := siteagent.PolicyPath(*dir)
		var offers []provisioner.Offer
		if cloud != nil {
			if err := cloud.install(*dir); err != nil {
				return fmt.Errorf("joined, but the cloud's settings could not be put in %s: %w", *dir, err)
			}
			offers = cloud.file.Offers
			fmt.Printf("cloud settings: %s\n", provisionerPath(*dir))
		}
		if *interactive {
			policy, _, err := siteagent.LoadPolicy(path)
			if err != nil {
				return err
			}
			askPolicy(os.Stdin, os.Stdout, &policy, offers)
			if err := siteagent.SavePolicy(path, policy); err != nil {
				return err
			}
			fmt.Printf("site policy written: %s\n", path)
			return nil
		}
		fmt.Printf("site policy: %s   <- review the limits before running (or answer for them: --interactive)\n", path)
		if cloud != nil {
			fmt.Println("it has no provision section yet, so this agent may create nothing: --interactive asks for one")
		}
		return nil
	case "expect":
		// The owner's approval given ahead: the named sites join by
		// themselves when their `agent init` asks.
		fs := flag.NewFlagSet("agent expect", flag.ExitOnError)
		server := serverFlag(fs)
		_ = fs.Parse(args[1:])
		if fs.NArg() == 0 {
			return fmt.Errorf("usage: fluxq agent expect NAME [NAME ...]")
		}
		for _, name := range fs.Args() {
			out, _, err := httpDo("POST", *server+"/v1/agents/joins/"+name+"/expect", map[string]string{})
			if err != nil {
				return fmt.Errorf("%s: %w", name, err)
			}
			var got map[string]string
			_ = json.Unmarshal(out, &got)
			if got["state"] == "admitted" {
				fmt.Printf("%s: an agent was already waiting; admitted %s (%s) with your key %s\n", name, got["agent"], got["manager"], got["by"])
			} else {
				fmt.Printf("%s: expected. The next agent to ask for this name within a day joins without your answer, trusting your key %s\n", name, got["by"])
			}
		}
		return nil
	case "approve", "deny":
		// The owner's answer to a site that asked to join.
		fs := flag.NewFlagSet("agent "+args[0], flag.ExitOnError)
		server := serverFlag(fs)
		cluster := fs.String("cluster", "", "the name the waiting agent asked for")
		key := fs.String("key", "", "approve only if the waiting agent's key is this one (as `fluxq agent init` printed it)")
		_ = fs.Parse(args[1:])
		if *cluster == "" {
			return fmt.Errorf("usage: fluxq agent %s --cluster NAME", args[0])
		}
		out, _, err := httpDo("POST", *server+"/v1/agents/joins/"+*cluster+"/"+args[0], map[string]string{"key": *key})
		if err != nil {
			return err
		}
		var got map[string]string
		_ = json.Unmarshal(out, &got)
		if args[0] == "deny" {
			fmt.Printf("denied: nothing is waiting as %q now\n", *cluster)
			return nil
		}
		fmt.Printf("approved %s as cluster %q (%s) with your key %s; its `agent init` finishes within a few seconds and names that key\n", got["agent"], got["cluster"], got["manager"], got["by"])
		return nil
	case "log":
		fs := flag.NewFlagSet("agent log", flag.ExitOnError)
		dir := fs.String("dir", "", "the root under which each site's agent has its own directory, ROOT/NAME (default ~/.fluxq-agent)")
		cluster := fs.String("cluster", os.Getenv("FLUXQ_CLUSTER"), "which site's agent, the one in ROOT/NAME (default $FLUXQ_CLUSTER, or the agent that joined from a machine like this one)")
		n := fs.Int("n", 40, "how many of the last lines to print")
		_ = fs.Parse(args[1:])
		if d, err := agentDir(*dir, *cluster); err != nil {
			return fmt.Errorf("agent %s: %w", args[0], err)
		} else {
			*dir = d
		}
		lines, err := siteagent.LogTail(*dir, *n)
		if err != nil {
			return fmt.Errorf("no log yet (%w); `fluxq agent run` writes it", err)
		}
		for _, l := range lines {
			fmt.Println(l)
		}
		return nil
	case "check":
		fs := flag.NewFlagSet("agent check", flag.ExitOnError)
		dir := fs.String("dir", "", "the root that holds the provisioner's agent directory, ROOT/NAME (default ~/.fluxq-agent)")
		cluster := fs.String("cluster", os.Getenv("FLUXQ_CLUSTER"), "which site's agent, the one in ROOT/NAME (default $FLUXQ_CLUSTER, or the agent that joined from a machine like this one)")
		_ = fs.Parse(args[1:])
		if d, err := agentDir(*dir, *cluster); err != nil {
			return fmt.Errorf("agent %s: %w", args[0], err)
		} else {
			*dir = d
		}
		return provisionerCheck(*dir)
	case "giveback":
		fs := flag.NewFlagSet("agent giveback", flag.ExitOnError)
		dir := fs.String("dir", "", "the root that holds the provisioner's agent directory, ROOT/NAME (default ~/.fluxq-agent)")
		cluster := fs.String("cluster", os.Getenv("FLUXQ_CLUSTER"), "which site's agent, the one in ROOT/NAME (default $FLUXQ_CLUSTER, or the agent that joined from a machine like this one)")
		_ = fs.Parse(args[1:])
		if d, err := agentDir(*dir, *cluster); err != nil {
			return fmt.Errorf("agent %s: %w", args[0], err)
		} else {
			*dir = d
		}
		b, _, err := provisionerBackend(*dir, "", -1)
		if err != nil {
			return err
		}
		ids, err := b.GiveBack()
		for _, id := range ids {
			fmt.Printf("%s: cancelled, its fleet given back\n", id)
		}
		if len(ids) == 0 {
			fmt.Println("no job here holds a fleet")
		}
		return err
	case "run":
		fs := flag.NewFlagSet("agent run", flag.ExitOnError)
		dir := fs.String("dir", "", "the root under which each site's agent has its own directory, ROOT/NAME (default ~/.fluxq-agent)")
		cluster := fs.String("cluster", os.Getenv("FLUXQ_CLUSTER"), "which site's agent, the one in ROOT/NAME (default $FLUXQ_CLUSTER, or the agent that joined from a machine like this one)")
		once := fs.Bool("once", false, "do one pull and exit")
		longPoll := fs.Bool("long-poll", false, "let the control plane hold each pull open (up to one interval) so offers arrive at once; default is a plain pull per interval")
		config := fs.String("config", "", "options file (default: agent.yaml in the agent directory, which `agent init` writes with every option explained)")
		waitEst := fs.String("wait", "", "how the site estimates a new job's wait: fcfs | windowed (overrides the options file)")
		declineOver := fs.Duration("decline-over-wait", 0, "turn away work that would wait in the shared queue longer than this; 0 takes all that policy allows (overrides the options file)")
		returnAfter := fs.Duration("return-after", 0, "hand back work that has not started after this long in the shared queue, to be placed elsewhere; 0 leaves it queued (overrides the options file)")
		price := fs.Float64("price", -1, "what one node here costs you for an hour, told to the control plane; -1 says nothing (overrides the options file)")
		anyHost := fs.Bool("any-host", false, "run even though this machine does not look like the cluster the agent joined from (see the error it gives)")
		strategy := fs.String("strategy", "", "a provisioner's order of fleets: cheapest | most-instances | fewest-instances | fastest | weighted (overrides provisioner.json)")
		perHour := fs.Float64("per-hour", -1, "a provisioner's price on an hour of the job's time, for --strategy weighted; 0 orders by the dollars of a run (overrides provisioner.json)")
		_ = fs.Parse(args[1:])
		if d, err := agentDir(*dir, *cluster); err != nil {
			return fmt.Errorf("agent %s: %w", args[0], err)
		} else {
			*dir = d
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
		hostNote := ""
		if !*anyHost {
			if hostNote, err = siteagent.CheckHost(*dir); err != nil {
				return fmt.Errorf("agent run: %w", err)
			}
		}
		cfg, err := siteagent.ReadConfig(*dir)
		if err != nil {
			return err
		}
		var backend siteagent.Backend
		chooses := ""
		if cfg.Manager == provisionerManager {
			backend, chooses, err = provisionerBackend(*dir, *strategy, *perHour)
		} else {
			backend, err = siteagent.BackendFor(cfg.Manager, resolved)
		}
		if err != nil {
			return err
		}
		// One agent a directory: a second would have both dropped as repeats.
		unlock, lockWarn, err := siteagent.Lock(*dir)
		if err != nil {
			return fmt.Errorf("agent run: %w", err)
		}
		defer unlock()
		// The agent keeps its own log in its directory, and also prints it,
		// so it can be read later however the agent was started.
		var sink io.Writer = os.Stdout
		if lf, err := siteagent.OpenLog(*dir); err != nil {
			fmt.Fprintf(os.Stderr, "warning: no log file (%v); logging to the terminal only\n", err)
		} else {
			defer lf.Close()
			sink = io.MultiWriter(os.Stdout, lf)
		}
		logger := log.New(sink, "agent ", log.Ldate|log.Ltime)
		// The machine is named: on a cluster with several login nodes the
		// log, in a shared home, is how the one running the agent is found.
		on, _ := os.Hostname()
		logger.Printf("started on %s (pid %d, fluxq %s); log: %s", on, os.Getpid(), siteagent.Version, siteagent.LogPath(*dir))
		if hostNote != "" {
			logger.Print(hostNote)
		}
		if lockWarn != "" {
			logger.Print("warning: " + lockWarn)
		}
		if chooses != "" {
			logger.Printf("provisioner: fleets ordered %s", chooses)
		}
		a, err := siteagent.Open(*dir, backend, logger)
		if err != nil {
			return err
		}
		if err := resolved.Apply(a); err != nil {
			return err
		}
		if pb, ok := backend.(*provisioner.Backend); ok && a.Price == nil {
			// A cloud has a price, and choosing by cost needs it said.
			if least, any := pb.LeastPerInstance(); any {
				a.Price = &least
				logger.Printf("provisioner: tells the control plane a node costs %.4f an hour, the cheapest instance type site policy allows (price_per_node_hour in %s says otherwise)", least, path)
			}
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
		if resolved.TimeoutElsewhere {
			decline += "; a job that reaches its time limit here is to run elsewhere"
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
		dir := fs.String("dir", "", "the root under which each site's agent has its own directory, ROOT/NAME (default ~/.fluxq-agent)")
		cluster := fs.String("cluster", os.Getenv("FLUXQ_CLUSTER"), "which site's agent, the one in ROOT/NAME (default $FLUXQ_CLUSTER, or the agent that joined from a machine like this one)")
		name := fs.String("name", "", "a name for the allocation (default a1, a2, ...)")
		nodes := fs.Int("nodes", 1, "nodes to ask the site for")
		walltime := fs.Duration("time", time.Hour, "how long to hold them")
		queue := fs.String("queue", "", "site queue to ask in")
		bank := fs.String("bank", "", "site bank to charge")
		_ = fs.Parse(args[1:])
		if d, err := agentDir(*dir, *cluster); err != nil {
			return fmt.Errorf("agent %s: %w", args[0], err)
		} else {
			*dir = d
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
		dir := fs.String("dir", "", "the root under which each site's agent has its own directory, ROOT/NAME (default ~/.fluxq-agent)")
		cluster := fs.String("cluster", os.Getenv("FLUXQ_CLUSTER"), "which site's agent, the one in ROOT/NAME (default $FLUXQ_CLUSTER, or the agent that joined from a machine like this one)")
		_ = fs.Parse(args[1:])
		if d, err := agentDir(*dir, *cluster); err != nil {
			return fmt.Errorf("agent %s: %w", args[0], err)
		} else {
			*dir = d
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
		dir := fs.String("dir", "", "the root under which each site's agent has its own directory, ROOT/NAME (default ~/.fluxq-agent)")
		cluster := fs.String("cluster", os.Getenv("FLUXQ_CLUSTER"), "which site's agent, the one in ROOT/NAME (default $FLUXQ_CLUSTER, or the agent that joined from a machine like this one)")
		name := fs.String("name", "", "allocation to give back")
		_ = fs.Parse(args[1:])
		if *name == "" {
			return fmt.Errorf("usage: fluxq agent release --name A [--cluster NAME | --dir D]")
		}
		if d, err := agentDir(*dir, *cluster); err != nil {
			return fmt.Errorf("agent %s: %w", args[0], err)
		} else {
			*dir = d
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
		dir := fs.String("dir", "", "the root under which each site's agent has its own directory, ROOT/NAME (default ~/.fluxq-agent)")
		cluster := fs.String("cluster", os.Getenv("FLUXQ_CLUSTER"), "which site's agent, the one in ROOT/NAME (default $FLUXQ_CLUSTER, or the agent that joined from a machine like this one)")
		_ = fs.Parse(args[1:])
		if d, err := agentDir(*dir, *cluster); err != nil {
			return fmt.Errorf("agent %s: %w", args[0], err)
		} else {
			*dir = d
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
		fmt.Printf("on_timeout:         %s\n", map[bool]string{false: "stop", true: "elsewhere"}[r.TimeoutElsewhere])
		if cfg.Manager == "kubernetes" {
			k := r.Kubernetes
			fmt.Printf("kubernetes:         namespace=%q context=%q kubeconfig=%q image=%q\n", k.Namespace, k.Context, k.Kubeconfig, k.Image)
		}
		return nil
	case "pause", "resume":
		fs := flag.NewFlagSet("agent "+args[0], flag.ExitOnError)
		dir := fs.String("dir", "", "the root under which each site's agent has its own directory, ROOT/NAME (default ~/.fluxq-agent)")
		cluster := fs.String("cluster", os.Getenv("FLUXQ_CLUSTER"), "which site's agent, the one in ROOT/NAME (default $FLUXQ_CLUSTER, or the agent that joined from a machine like this one)")
		reason := fs.String("reason", "", "why (pause only; kept in the agent directory for whoever looks next)")
		_ = fs.Parse(args[1:])
		if d, err := agentDir(*dir, *cluster); err != nil {
			return fmt.Errorf("agent %s: %w", args[0], err)
		} else {
			*dir = d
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
