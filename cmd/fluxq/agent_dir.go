package main

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"

	"github.com/converged-computing/fluxq/pkg/siteagent"
)

// Where a site's agent keeps its key, policy, state and log. --dir names a
// root, and each site's agent has its own directory under it, by the
// site's name:
//
//	ROOT/NAME      ROOT is --dir, or $FLUXQ_AGENT_HOME, or ~/.fluxq-agent
//
// A home directory is often the same mount on every cluster of a centre, so
// the same root is seen from all of them, and the same command has to find
// a different agent on each. Which one is said with --cluster (or
// $FLUXQ_CLUSTER), and where it is not said, it is the agent that joined
// from a machine like this one. It is never just whichever agent is there:
// that would run one site's agent, with its key, on another site's
// scheduler.

var agentClusterName = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,62}$`)

func agentRoot(dir string) (string, error) {
	if dir != "" {
		return dir, nil
	}
	if base := os.Getenv("FLUXQ_AGENT_HOME"); base != "" {
		return base, nil
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "", fmt.Errorf("no --dir given and the home directory is not known: %w", err)
	}
	return filepath.Join(home, ".fluxq-agent"), nil
}

type foundAgent struct {
	name, dir string
	cfg       siteagent.Config
}

// agentsIn lists the agents under root. An agent kept straight in root,
// from before directories were named for sites, is listed under the name
// in its own configuration.
func agentsIn(root string) []foundAgent {
	var found []foundAgent
	if cfg, err := siteagent.ReadConfig(root); err == nil && cfg.Cluster != "" {
		found = append(found, foundAgent{cfg.Cluster, root, cfg})
	}
	entries, _ := os.ReadDir(root)
	for _, e := range entries {
		if !e.IsDir() || !agentClusterName.MatchString(e.Name()) {
			continue
		}
		dir := filepath.Join(root, e.Name())
		if cfg, err := siteagent.ReadConfig(dir); err == nil {
			found = append(found, foundAgent{e.Name(), dir, cfg})
		}
	}
	sort.Slice(found, func(i, j int) bool { return found[i].name < found[j].name })
	return found
}

// newAgentDir is where `agent init` puts a new agent: ROOT/NAME. Only an
// enrollment token with no --cluster, whose site's name is not known until
// it is spent, puts the agent straight into the directory given.
func newAgentDir(dir, cluster string) (string, error) {
	if cluster == "" && dir != "" {
		return dir, nil
	}
	if !agentClusterName.MatchString(cluster) {
		return "", fmt.Errorf("the agent's directory is named for the site, and %q cannot name one: give --cluster NAME (lower case letters, digits, . _ -)", cluster)
	}
	root, err := agentRoot(dir)
	if err != nil {
		return "", err
	}
	return filepath.Join(root, cluster), nil
}

// here reports whether an agent may be taken to belong to this machine
// without being named: it joined from a machine named like this one, or it
// is not an agent that lives on a login node at all.
func (f foundAgent) here(host string) bool {
	if f.cfg.Manager != "flux" && f.cfg.Manager != "slurm" {
		return true
	}
	return f.cfg.EnrolledOn != "" && siteagent.HostFamily(f.cfg.EnrolledOn) == siteagent.HostFamily(host)
}

// agentDir finds an agent that exists under the root: the one for the site
// named, or the one that joined from a machine like this.
func agentDir(dir, cluster string) (string, error) {
	root, err := agentRoot(dir)
	if err != nil {
		return "", err
	}
	found := agentsIn(root)
	if cluster != "" {
		for _, f := range found {
			if f.name == cluster {
				return f.dir, nil
			}
		}
		return "", fmt.Errorf("no agent for %q under %s%s\n(`fluxq agent init --cluster %s` makes one)", cluster, root, have(found), cluster)
	}
	if len(found) == 0 {
		return "", fmt.Errorf("no agent under %s: run `fluxq agent init --cluster NAME` first", root)
	}
	host, _ := os.Hostname()
	var mine []foundAgent
	for _, f := range found {
		if f.here(host) {
			mine = append(mine, f)
		}
	}
	switch {
	case len(mine) == 1:
		return mine[0].dir, nil
	case len(mine) > 1:
		return "", fmt.Errorf("%s holds more than one agent that could be this machine's%s: say which with --cluster NAME (or $FLUXQ_CLUSTER)", root, have(mine))
	case len(found) == 1 && found[0].cfg.EnrolledOn == "":
		// From before the machine was written down: there is nothing to
		// tell it by. `agent run` writes down the machine it starts on.
		return found[0].dir, nil
	}
	return "", fmt.Errorf("no agent under %s joined from a machine like this one, %s%s.\n"+
		"If this cluster has no agent yet:  fluxq agent init --cluster NAME\n"+
		"If one of those is this cluster's: name it with --cluster NAME (or $FLUXQ_CLUSTER)", root, host, have(found))
}

func have(found []foundAgent) string {
	if len(found) == 0 {
		return ""
	}
	names := make([]string, 0, len(found))
	for _, f := range found {
		n := f.name
		if f.cfg.EnrolledOn != "" {
			n += " (joined from " + f.cfg.EnrolledOn + ")"
		}
		names = append(names, n)
	}
	return " (it has: " + strings.Join(names, ", ") + ")"
}
