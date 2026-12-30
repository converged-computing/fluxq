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

That creates the agent's directory, `~/.fluxq-agent/hazel`: `--dir` is a
root, and each site's agent has its own directory under it, by the site's
name. Everything about this agent is in it:

| file | what it is | who edits it |
|---|---|---|
| `policy.json` | what the site will run and for whom: the keys whose signed jobs it accepts, and limits per job. Always checked first | you, at the site |
| `agent.yaml` | how the agent runs: the options below | you, at the site |
| `config.json` | where the control plane is, its TLS pin, and which scheduler was enrolled | nobody; written at enrollment |
| `agent.key` | the agent's own key | nobody |
| `state.json` | the work the agent holds | nobody |
| `subsystems/` | optional: what the site has beyond its nodes (software, network, ...), one graph a file. See "What the site has" below | you, or a program you run |
| `preferences.md` | optional: how you want work submitted and run here, in your own words. See "How you want work run here" below | you, at the site |

## 2. Review the two files that are yours

```bash
$EDITOR ~/.fluxq-agent/hazel/policy.json     # the default is cautious: one node, one hour, four jobs at a time
$EDITOR ~/.fluxq-agent/hazel/agent.yaml      # every option, commented out at its default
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

# What the agent says about how long a job would wait in the site's queue.
#   scheduler only what the site's own scheduler says, and nothing where it
#             says nothing. For a new job: Slurm is asked when it would
#             start; Flux cannot be asked, so the wait is the median its
#             scheduler plans for the jobs of that size already waiting. For
#             each waiting job: the start time the scheduler has planned.
#   fcfs      a model worked out by the agent, not the scheduler's word: the
#             queue played forward with backfill, each job taken to run to
#             its time limit. It has been wrong in both directions.
#   windowed  that model, corrected by how this agent's recent jobs fared.
# Flag: --wait
#wait: scheduler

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

# What the site advises when a job reaches its time limit here: "stop" (the
# job is over; running it again would only repeat it) or "elsewhere" (the
# control plane runs it at another site and does not send it here again).
# "elsewhere" is for a site where a job can hang, in its launch or on a bad
# node, and be ended by the limit having done nothing; it also means a job
# that was only given too little time is run a second time somewhere else,
# so set it where the jobs' limits are known to be generous. No flag: set it
# here.
#on_timeout: stop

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
agent 05:50:00 scheduler flux; wait estimate fcfs; takes all that policy allows (options: /home/you/.fluxq-agent/hazel/agent.yaml)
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

## What a job is told: `FLUXQ_CLUSTER`

Every job the agent starts has `FLUXQ_CLUSTER` in its environment, set to
the name the site was enrolled with (`hazel`), whatever the job says of that
itself. A job that may run at any of several sites is the same command at
each, and this is how it finds what is there for that site alone: a program
built for it in a directory named for it, on a filesystem the other sites
see too (`/usr/workspace/you/fluxq/$FLUXQ_CLUSTER/bin/lmp`). Nothing else of
the job's environment is touched. A cloud's provisioner does not set it: a
job there runs in the container the cloud's template names.

## How you want work run here: `preferences.md`

Some things about a site are yours to say and no program can find out:
where there is room to build and where there is not, which queue suits a
short job, what to load first. Write them, in plain words, in

```
~/.fluxq-agent/hazel/preferences.md
```

```
Work under /usr/workspace/me/fluxq. Never write in the home directory:
there is little room there.
Use the pdebug queue for anything under 30 minutes.
```

The agent passes the text on with its heartbeat (when it changes; a file
that is removed or emptied is dropped at the control plane) and does not act
on it. It is for whoever writes a job for this site to read first: you, with
`fluxq cluster preferences --cluster hazel`, or an agent on your machine
(`python -m fluxq prepare` reads each site's before it writes a script for
that site, and is told they hold for that site alone).

It is apart from what the site has (the next section). That is the site's
state: graphs, which jobs are matched against. Preferences are how to submit
and run work, and nothing is matched against them. At most 16 KiB of text;
anything that is not text is left out.

Nothing enforces what you write there. It is advice to the writer of a job,
and an agent that reads it is a model following instructions.

## What the site has: software and other subsystems

A job can require more than nodes: `"requires": {"software": [{"type":
"lammps", "with": [{"type": "kokkos"}]}]}` asks for a site that has LAMMPS
built with Kokkos. A site is matched on what it says it has, and it says it
with files in the agent's directory:

```
~/.fluxq-agent/hazel/subsystems/software.json
~/.fluxq-agent/hazel/subsystems/network.json
```

Each file is one graph in JGF (the format Flux's schedulers read), and the
file's name is the subsystem's name. The agent does not look for software
itself and knows nothing of any program that does. It reads the directory
with every heartbeat and passes on what is there; the control plane matches
`requires` against it and allocates nothing from it. No restart is needed
when a file changes, and a file that is removed is no longer claimed.

The files can be written by anything. [resource-secretary](https://github.com/converged-computing/resource-secretary)
writes them from what it finds on the machine (Spack, environment modules,
MPI, network, storage, hardware), with no model involved:

```bash
resource-secretary inventory --jgf ~/.fluxq-agent/hazel/subsystems
```

Run it when the software changes, or from cron. A graph is sent to the
control plane when it changes and not otherwise: a heartbeat carries each
subsystem's name and a hash of its graph (95 bytes), and the graph only when
the control plane does not hold that hash. It writes each file beside
its place and moves it in, so the agent never reads half of one.

In a software graph a vertex's type is the thing's own name: `spack` or
`modules` under the root, a package under that (`lammps`), and under a
package its version and the variants it was built with (`20240829`,
`kokkos`). A `requires` entry matches a vertex by type, with the entries
under `with` among its children.

The agent's log says what it read and what it left out, once for each
change:

```
agent 19:04:10 subsystems: software read, 11 vertices
agent 19:07:31 subsystems: network.json: not a graph in JGF: unexpected end of JSON input; what was read before stands
agent 19:09:02 subsystems: software is gone and is no longer reported
```

| limit | |
|---|---|
| file name | lowercase letters, digits, `.`, `_`, `-`, ending `.json`; `containment` is the nodes themselves and cannot be given as a file |
| files | 16 |
| size of one | 16 MiB as it is sent (without spaces): about 50,000 vertices, which is some 7,500 packages each with a version and five variants |
| text in a vertex | a name 256 bytes, a property 4096; printable |

From the user's side, `fluxq cluster list` shows each site's subsystems, and
`fluxq satisfy --file job.json --why` says what a site that cannot run the
job lacks:

```
(no feasible clusters)
hazel: cannot run it; what it lacks: software
```
