package siteagent

import (
	"fmt"
	"os"
	"strings"
)

// A home directory is often one mount across every cluster of a centre, so
// an agent's directory can be reached from a cluster it does not belong to.
// Run there, it would drive the wrong scheduler under the right site's
// name: report that cluster's nodes as its own site's, and submit its
// site's jobs to them. The agent's key says which site it is, not which
// machine it is on, so the machine it joined from is written down and
// checked when it runs.

// HostFamily is a host name with its domain and trailing digits removed:
// the login nodes of one cluster ("oak1001", "oak1003.site.gov") share it.
func HostFamily(host string) string {
	if i := strings.IndexByte(host, '.'); i > 0 {
		host = host[:i]
	}
	return strings.TrimRight(strings.ToLower(host), "0123456789")
}

// CheckHost refuses to run the agent in dir on a machine that does not
// look like the cluster it joined from. An agent that joined before this
// was recorded has the machine it is first run on written down, and says so.
func CheckHost(dir string) (note string, err error) {
	here, err := os.Hostname()
	if err != nil || here == "" {
		return "", nil // nothing to compare
	}
	cfg, err := ReadConfig(dir)
	if err != nil {
		return "", err
	}
	if cfg.Manager != "flux" && cfg.Manager != "slurm" {
		return "", nil // only a login node has a name that stays put
	}
	if cfg.EnrolledOn == "" {
		cfg.EnrolledOn = here
		if err := writeJSON(configPath(dir), cfg, 0o600); err != nil {
			return "", err
		}
		return fmt.Sprintf("this agent, for cluster %q, is now tied to machines named like %s; it will refuse to run on another cluster", cfg.Cluster, here), nil
	}
	if HostFamily(cfg.EnrolledOn) == HostFamily(here) {
		return "", nil
	}
	return "", fmt.Errorf("this agent is for cluster %q and joined from %s; this machine is %s, which looks like another cluster.\n"+
		"A home directory shared between clusters is the usual reason. Run on this cluster it would report this cluster's nodes, and submit jobs to them, as %q.\n"+
		"Give this cluster its own agent:  fluxq agent init --cluster NAME   then   fluxq agent run --cluster NAME\n"+
		"(if this is the same cluster under another host name, run with --any-host)",
		cfg.Cluster, cfg.EnrolledOn, here, cfg.Cluster)
}
