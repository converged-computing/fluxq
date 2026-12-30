// Command fluxq is both the server and its client.
//
//	fluxq serve [--queue memory|sqlite|postgres] [--addr :8080] [--fleet DIR]
//	  Start the fleet. It comes up with ZERO clusters unless --fleet preloads a
//	  JGF directory. Register clusters and submit jobs against it via the API.
//
//	fluxq cluster register --name c1 --manager flux-operator --nodes 4:64 --caps lammps,efa
//	fluxq cluster list
//	fluxq cluster unregister c1
//	fluxq submit --name job1 --image img --command "lmp -i in.reaxff" --nodes 4 --tasks-per-node 64 --caps lammps,efa
//	fluxq jobs
//	fluxq job <id>
//	fluxq log <id>
//
// The client commands talk to a running server (--server, default
// http://localhost:8080).
package main

import (
	"fmt"
	"os"
)

func usage() {
	fmt.Fprint(os.Stderr, `fluxq — fleet-level dispatch queue

server:
  fluxq serve [--queue memory|sqlite|postgres] [--dsn DSN] [--addr :8080] [--fleet DIR]
              [--matcher sim|fluxion|foldmatch] [--feasibility matchbox|...]   # match engines
              [--scorer default|cost] [--wait-value N]                         # choosing between sites: fit and wait, or price against waiting
              [--heartbeat 15s] [--offline-after D] [--lost-after D]           # site agents: pull interval, and how long silence is tolerated

clusters (edits need --secret / $FLUXQ_SECRET):
  fluxq managers                                                # supported managers + real/emulated dispatch
  fluxq cluster register --name N --manager M [--handle H]      # prints a secret
  fluxq cluster list [--json]
  fluxq cluster unregister --name N
  fluxq cluster subsystem register   --cluster C --file g.json [--name S] [--descriptive=false]
  fluxq cluster subsystem unregister --cluster C --name S
  fluxq cluster subsystem show --cluster C [--name software] [--json]   # what a site has, a line each (modules/gcc/12.1.0)
  fluxq cluster preferences --cluster C                                # how its owner wants work run there (the site's preferences.md)

jobs (content is a Flux jobspec file):
  fluxq submit  --file job.json       # signed by your key; the scheduler picks the cluster (--site A,B limits it)
  fluxq satisfy --file job.json       # dry-run: ranked feasible clusters, allocates nothing (--json for a program; --why: what the others lack)
  fluxq rule                          # how the control plane chooses between clusters, now
  fluxq rule set --scorer wait [--unknown-wait none] [--forget]
                                      # change it while it runs; --forget drops what was learned of sites
  fluxq jobs [--workflow LABEL]
  fluxq events [--after N] [--job ID] [--workflow LABEL] [--kind job.] [--follow] [--json]
                                      # what happened, in order; --follow waits for more (no polling)
  fluxq job <id>
  fluxq log <id>
  fluxq cancel <id> | all

identity and site agents (hardened mode: serve --owner-key):
  fluxq key generate                                  # your user key; signs requests and jobspecs
  fluxq enroll --cluster N [--manager flux] [--owned] [--allocations]   # prints a single-use enrollment token
  fluxq agents                                        # enrolled agents and whether they report
  fluxq agent init --dir D --token T --principal PUB  # on the site: enroll
  fluxq agent run  --dir D [--once] [--config FILE]   # on the site: pull work, submit, report (options: D/agent.yaml)
  fluxq agent options --dir D                         # on the site: the options in effect; writes the template if missing
  fluxq agent alloc --dir D --nodes N --time 1h [--name A] [--queue Q] [--bank B]
                                                      # on the site: get an allocation; it joins the fleet as a priority cluster
  fluxq agent allocs --dir D                          # on the site: allocations asked for, and their state
  fluxq agent release --dir D --name A                # on the site: give one back early
  fluxq agent init --cluster NAME --provisioner --cloud FILE [--interactive]
                                                      # where your cloud credentials are: join as a provisioner, which creates what each job runs on
  fluxq agent check --dir D                           # on the site, a provisioner: its cloud, looked at and not changed
  fluxq agent giveback --dir D                        # on the site, a provisioner that is stopped: release every fleet its jobs hold
  fluxq agent revoke --id A                           # from your machine: cut an agent off

experiments (no server, no scheduler: the real control plane and agents against made-up sites):
  fluxq simulate --scenario FILE [--out DIR] [--seed N] [--json]   # see examples/simulate and docs/simulate.md

Client commands accept --server (default http://localhost:8080) and read
$FLUXQ_KEY (your private key), $FLUXQ_PIN or $FLUXQ_CACERT (server TLS).
`)
}

func main() {
	// If invoked as a Fluxion worker subprocess, serve reapi and exit (fluxion build only).
	maybeFluxionWorker()
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	var err error
	switch os.Args[1] {
	case "serve":
		err = runServe(os.Args[2:])
	case "cluster":
		err = runCluster(os.Args[2:])
	case "managers":
		err = runManagers(os.Args[2:])
	case "submit":
		err = runSubmit(os.Args[2:])
	case "satisfy":
		err = runSatisfy(os.Args[2:])
	case "rule":
		err = runRule(os.Args[2:])
	case "jobs":
		err = runJobs(os.Args[2:])
	case "events":
		err = runEvents(os.Args[2:])
	case "job":
		err = runJob(os.Args[2:])
	case "log":
		err = runLog(os.Args[2:])
	case "cancel":
		err = runCancel(os.Args[2:])
	case "key":
		err = runKey(os.Args[2:])
	case "enroll":
		err = runEnroll(os.Args[2:])
	case "agents":
		err = runAgents(os.Args[2:])
	case "agent":
		err = runAgent(os.Args[2:])
	case "simulate":
		err = runSimulate(os.Args[2:])
	case "-h", "--help", "help":
		usage()
		return
	default:
		fmt.Fprintf(os.Stderr, "unknown command %q\n\n", os.Args[1])
		usage()
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}
