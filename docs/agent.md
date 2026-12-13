# Starting a site agent

A site agent runs at a cluster, as you, and pulls work from the control
plane. This page is everything needed to start one and keep it running. The
README's "Site agents" section explains what it is for.

## 1. Enroll (once)

On your machine, ask the control plane for a token, naming the scheduler the
agent will drive (`flux`, `slurm` or `kubernetes`):

```bash
fluxq enroll --cluster hazel --manager flux
# prints a single-use token (fqe1....), good for 15 minutes
```

At the site:

```bash
export FLUXQ_ENROLL_TOKEN='fqe1....'
fluxq agent init --dir ~/.fluxq-agent --cluster hazel --principal 'ed25519:...'   # your public key
unset FLUXQ_ENROLL_TOKEN
```

That creates the agent's directory. Everything about this agent is in it:

| file | what it is | who edits it |
|---|---|---|
| `policy.json` | what the site will run and for whom: the keys whose signed jobs it accepts, and limits per job. Always checked first | you, at the site |
| `agent.yaml` | how the agent runs: the options below | you, at the site |
| `config.json` | where the control plane is, its TLS pin, and which scheduler was enrolled | nobody; written at enrollment |
| `agent.key` | the agent's own key | nobody |
| `state.json` | the work the agent holds | nobody |

## 2. Review the two files that are yours

```bash
$EDITOR ~/.fluxq-agent/policy.json     # the default is cautious: one node, one hour, four jobs at a time
$EDITOR ~/.fluxq-agent/agent.yaml      # every option, commented out at its default
```

`agent.yaml` as `agent init` writes it. To change an option, remove the `#`
in front of it and edit the value:

```yaml
# Options for this site's agent: how `fluxq agent run` behaves here.
#
# Every option is listed below at its default and commented out. To change
# one, remove the "#" in front of it and edit the value. A flag given to
# `fluxq agent run` overrides this file for that run, and
# `fluxq agent options --dir <this directory>` shows what is in effect.
#
# This is not the site's policy. policy.json (beside this file) says what
# work the site will run and for whom, and is always checked first. Nothing
# here can let in work that policy refuses.

# How the agent collects work from the control plane.
#   false  ask on a fixed interval (the interval is set by the control plane)
#   true   let the control plane hold each request open until there is work,
#          so an offer arrives at once. Needs a network path that allows a
#          request to stay open for up to one interval.
# Flag: --long-poll
#long_poll: false

# How the site estimates how long a new job would wait in its queue. The
# control plane uses the estimate to choose between sites.
#   fcfs      the queue played forward first come, first served, taking each
#             job's time limit as its run time. Simple, and pessimistic.
#   windowed  the same, corrected by how this agent's recent jobs really
#             fared (a sliding window), so it follows the site over time.
# Flag: --wait
#wait: fcfs

# Turn away work that policy allows when the site expects it to wait in the
# shared queue longer than this, so the control plane places it somewhere it
# starts sooner. A duration such as 30m or 2h. 0s takes everything that
# policy allows. Work for an allocation you hold is never turned away.
# Flag: --decline-over-wait
#decline_over_wait: 0s

# Hand back work the site took that has still not started after this long in
# the shared queue: the agent removes it from the queue and the control plane
# places it somewhere else (it may come back here later). A duration such as
# 30m or 2h. 0s leaves a job queued for as long as the scheduler keeps it. A
# job that has started is never taken back, nor is work in an allocation you
# hold.
# Flag: --return-after
#return_after: 0s

# What one node here costs you for an hour, in whatever unit you count cost
# in (dollars for a cloud; 0 for a cluster where your time is already
# granted). It is told to the control plane, which can weigh it against how
# long a job would wait when choosing between sites (fluxq serve --scorer
# cost). -1 says nothing about price.
# Flag: --price
#price_per_node_hour: -1

# Only for a site enrolled with --manager kubernetes. Ignored otherwise.
#kubernetes:
#  # The kubeconfig file and the context in it to use. Empty is kubectl's
#  # own default (the KUBECONFIG variable or ~/.kube/config, and its current
#  # context).
#  kubeconfig: ""
#  context: ""
#  # The namespace jobs are created in. The agent needs permission there to
#  # create, read and delete Jobs and to read Pods, and permission to list
#  # Nodes.
#  namespace: default
#  # The container image for a job that names none (a jobspec names one in
#  # attributes.user.image). Empty refuses such a job.
#  image: ""
```

An option the agent does not know stops it from starting and names the option,
so a misspelling is never silently ignored. Nothing in this file can let in
work that `policy.json` refuses.

## 3. Start it

```bash
fluxq agent run --dir ~/.fluxq-agent
```

That is the whole command, every time: the options come from `agent.yaml`.
It stays in the foreground and logs what it is running with:

```
agent 05:50:00 agent agt_... for cluster "hazel" -> https://control.example.org:8443 (plain pull every 15s)
agent 05:50:00 scheduler flux; wait estimate fcfs; takes all that policy allows (options: /home/you/.fluxq-agent/agent.yaml)
```

Where it must be started:

| scheduler | start the agent |
|---|---|
| `flux` | inside the Flux instance it is to submit to (for a test: in the shell `flux start --test-size=4` gives you) |
| `slurm` | on a login node where `sbatch` and `squeue` work for you. **Not yet tested on a real Slurm**; see the notes at the top of `pkg/siteagent/slurm.go` |
| `kubernetes` | anywhere `kubectl` reaches the cluster. Set `kubernetes.namespace` and, for jobs that name no image, `kubernetes.image` in `agent.yaml` |

## Day to day

```bash
fluxq agent options --dir ~/.fluxq-agent     # what is in effect (and writes agent.yaml if the directory predates it)
fluxq agent pause   --dir ~/.fluxq-agent     # take no new work; running jobs carry on and are still reported
fluxq agent resume  --dir ~/.fluxq-agent
```

- **Change an option:** edit `agent.yaml` and restart `agent run`.
- **Change policy:** edit `policy.json`; it is read again for every offer, with no restart.
- **Try an option once** without editing the file: give it as a flag, which wins for that run, such as `fluxq agent run --dir ~/.fluxq-agent --wait windowed`. `--config FILE` uses a different options file.
- **Stop:** Ctrl-C. Jobs already at the site keep running; start the agent again and it reports them. No new token is needed.
