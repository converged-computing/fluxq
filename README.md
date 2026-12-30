# fluxq

> a fleet-level queue manager for descriptive dispatch

[![DOI](https://zenodo.org/badge/1297171006.svg)](https://doi.org/10.5281/zenodo.22239934)

![docs/img/fluxq-small.png](docs/img/fluxq-small.png)

A prototype of the `text prompt → select → transform → dispatch → monitor`
pipeline, built with Fluxion. `fluxq` is the fleet-level analog of Flux's
`qmanager`: it allows for registration and query against **fleet resource graphs**
(whole clusters as vertices) to pick a target cluster. After candidate scoring
and selection, each jobspec is transformed and dispatched.

## Quickstart

Everything you give the server is **JGF** (resource graphs) or a **jobspec**.
Since Fluxion has limitations for subsystems and query, we use an approach that
defines a separate resource graph per cluster subsystem, and runs matches concurrently.
Each cluster receives a secret, and attaches subsystems as JGF graphs. Subsystems
are either descriptive or not, where non-descriptive means there are countable
things. For example, the containment subsystem is not descriptive in that when
we allocate a core to a user, that user exclusively gets it. A software subsystem
is descriptive because we primarily need to ensure that a piece of software or
dependency exists, and there is hypothetically unlimited access to it. Descriptive
subsystems always have satisfy run against them, and non-descriptive need a match
allocate. Let's do a quickstart to create a 3-cluster faux fleet.

| cluster | manager | nodes×cores | software (tree) |
|---------|---------|-------------|-----------------|
| alpha | flux-operator | 2×8 | `lammps→kokkos`, `gromacs` |
| beta | slurm-operator | 4×16 | `lammps→openmp`, `amber` |
| gamma | k8s-job | 2×4 | `gromacs`, `amber` |

So `lammps` is on alpha+beta (but with **different** dependency subtrees),
`gromacs` on alpha+gamma, `amber` on beta+gamma.

```bash
# Terminal 1 — build with the REAL Fluxion matcher. Run this inside the
# .devcontainer, where flux-sched and LD_LIBRARY_PATH are already set (see §7).
make fluxion
./bin/fluxq serve
```

And now in a second terminal, let's register a new cluster.

```bash
# Register alpha (empty). Prints a secret — save it for edits.
# ./bin/fluxq cluster register --name alpha --manager flux-operator
./bin/fluxq cluster register --name alpha --manager flux-operator --config emulate=true
export FLUXQ_SECRET=<the printed secret>
```

Now let's define subsystems. Descriptive subsystems are for things that aren't technically countable.
For example, software is uniform across nodes, and me using spack or MPI does not block it for anyone else.
We just need to know it is there.

```bash
# Attach containment (countable) and software (descriptive) — both JGF files.
./bin/fluxq cluster subsystem register --cluster alpha --name containment --descriptive=false --file data/quickstart/alpha.containment.json
./bin/fluxq cluster subsystem register --cluster alpha --name software --descriptive=true  --file data/quickstart/alpha.software.json
```

Now view the list - we have a cluster! Note that it is emulated.

```bash
./bin/fluxq cluster list

# Ask which clusters could run lammps-WITH-kokkos — ranked, allocates NOTHING:
./bin/fluxq satisfy --file examples/job-lammps-kokkos.json
./bin/fluxq submit --file examples/job-lammps-kokkos.json
./bin/fluxq jobs
```

Now view the list — we have a cluster. The DISPATCH column shows `emulated`: an
emulated cluster is **satisfy-only** (it informs selection but is never
dispatched to — emulating a real submit isn't meaningful). When you are done, you
can unregister it:

```bash
# Done experimenting with selection? Unregister it and register a real target:
./bin/fluxq cluster unregister --name alpha
```

### Dispatching to a real flux instance

The clusters above are **emulated** (no `--config`, so dispatch is validated and
faked, never contacted). To dispatch for real, register a cluster with backend
**dispatch config**. For Flux that's a `uri`: `local` reaches the ambient broker
this server runs inside; a remote instance is `ssh://host/run/flux/local`. Omit
`--config` and the cluster stays emulated.

```bash
flux start
# --config uri=local opts this cluster into REAL dispatch (the ambient broker)
./bin/fluxq cluster register --name local --manager flux-uri --config uri=$FLUX_URI
export FLUXQ_SECRET=<printed>

# Derive the containment subsystem straight from the running instance (RV1):
./bin/fluxq cluster subsystem from-flux --cluster local --print
./bin/fluxq cluster subsystem from-flux --cluster local

# Submit — this actually runs `flux submit` on your broker:
./bin/fluxq satisfy --file examples/job-hostname.json
./bin/fluxq submit --file examples/job-hostname.json
./bin/fluxq jobs
./bin/fluxq log job-0002
./bin/fluxq cluster unregister --name local
```

### Dispatching to Kubernetes (a local kind cluster)

Same model, different backend. Create a local cluster and register it with a
kubeconfig **context** (kind names it `kind-<clustername>`), or an explicit
`kubeconfig` path; add `namespace` if not `default`. k8s jobs need a container
image (`attributes.user.image`).

```bash
# You likely need to run this outside of the dev container
make kind-up

./bin/fluxq cluster register --name k8s --manager k8s-job --config context=kind-fluxq
export FLUXQ_SECRET=<printed>

# Get the kubeconfig from your local machine and write to /home/vscode/.kube/config
mkdir -p /home/vscode/.kube
# From outside
kind get kubeconfig --name fluxq --internal > kubeconfig-internal.yaml
mv ./kubeconfig-internal.yaml ~/.kube/config

# attach containment describing the cluster's nodes (a JGF; see data/quickstart)
./bin/fluxq cluster subsystem register --cluster k8s --name containment --descriptive=false --file data/quickstart/alpha.containment.json

./bin/fluxq submit --file examples/job-k8s.json   # kubectl apply a batch/v1 Job
./bin/fluxq jobs                                   # HANDLE is job.batch/<name>
make kind-down
```

### A mixed fleet: one job to flux, another to Kubernetes

With both backends registered, selection routes each job to the cluster that can
actually satisfy it. The lever is the **software** subsystem: give each cluster a
different package set and a job's `requires.software` decides where it can land.
Here the flux cluster has `lammps→kokkos` and the kind cluster has `gromacs`, so
the two demo jobs (`data/demo/`, `examples/job-{lammps,gromacs}.json`) are each
feasible on exactly one backend.

```bash
# 1. a real flux instance and a real kind cluster
flux start
make kind-up

# 2. flux cluster: containment from the live instance + lammps/kokkos software
./bin/fluxq cluster register --name hpc --manager flux-uri --config uri=$FLUX_URI
export HPC=<printed secret>
FLUXQ_SECRET=$HPC ./bin/fluxq cluster subsystem from-flux --cluster hpc
FLUXQ_SECRET=$HPC ./bin/fluxq cluster subsystem register --cluster hpc --name software --descriptive=true --file data/demo/flux.software.json

# 3. kind cluster: containment (sample JGF stand-in) + gromacs software
./bin/fluxq cluster register --name k8s --manager k8s-job --config context=kind-fluxq
export K8S=<printed secret>
FLUXQ_SECRET=$K8S ./bin/fluxq cluster subsystem register --cluster k8s --name containment --descriptive=false --file data/quickstart/alpha.containment.json
FLUXQ_SECRET=$K8S ./bin/fluxq cluster subsystem register --cluster k8s --name software --descriptive=true --file data/demo/k8s.software.json

# 4. predict the routing, then dispatch — lammps only fits hpc, gromacs only k8s
./bin/fluxq satisfy --file examples/job-lammps.json     # CLUSTER: hpc  (MATCHED software)
./bin/fluxq satisfy --file examples/job-gromacs.json    # CLUSTER: k8s  (MATCHED software)
./bin/fluxq submit  --file examples/job-lammps.json
./bin/fluxq submit  --file examples/job-gromacs.json
./bin/fluxq jobs
# JOBID     NAME         STATE      CLUSTER  HANDLE
# job-0001  lammps-job   COMPLETED  hpc      ƒsqnNWs                 <- real flux jobid
# job-0002  gromacs-job  COMPLETED  k8s      job.batch/gromacs-job   <- kubectl-applied Job
```

The routing is feasibility: `lammps→kokkos` is absent from the kind cluster
and `gromacs` is absent from the flux cluster, so each job matches exactly.
A job too large for one cluster's nodes is
infeasible there regardless of software.

### Site agents: clusters that register and pull work

Most HPC sites cannot be reached from outside, but can make outbound
requests. A **site agent** runs on a login node as you, registers with the
control plane over HTTPS, and pulls offers of work. The control plane never connects to the site and
never holds its credentials. This needs **hardened mode** (`--owner-key`):
every request is signed, and so is every jobspec.

```bash
# 1. On your machine: make your key. It signs your requests and your jobs.
./bin/fluxq key generate                  # writes ~/.config/fluxq/user.key, prints your public key

# 2. In the cloud: start the control plane for that key.
./bin/fluxq serve --owner-key 'ed25519:...' --tls-auto ./tls --queue sqlite \
    --public-url https://control.example.org:8080     # logs its TLS key pin
export FLUXQ_PIN='sha256:...'             # the pin from the serve log
S='--server https://control.example.org:8080'       # every client command takes --server

# 3. Invite a site. The token is single-use and expires in 15 minutes (--ttl).
#    --allocations lets you add allocations from that site later (see below).
./bin/fluxq enroll $S --cluster hazel --manager flux --allocations

# 4. On the site's login node (inside or beside a Flux instance):
export FLUXQ_ENROLL_TOKEN='fqe1....'     # not --token: a command line is visible to other users
./bin/fluxq agent init --dir ~/.fluxq-agent --cluster hazel --principal 'ed25519:...'
unset FLUXQ_ENROLL_TOKEN
$EDITOR ~/.fluxq-agent/hazel/policy.json        # the site's own limits; review them
$EDITOR ~/.fluxq-agent/hazel/agent.yaml         # how the agent runs: every option, commented out at its default
./bin/fluxq agent run --dir ~/.fluxq-agent            # leave it running (--once: one pull, then exit)

# 5. Back on your machine: submit as usual. The jobspec is signed on the way.
./bin/fluxq agents  $S                # who is enrolled, last seen, ok or offline
./bin/fluxq satisfy $S --file examples/job-hostname.json   # where it could go; allocates nothing
./bin/fluxq submit  $S --file examples/job-hostname.json   # signed here; the scheduler picks the cluster
./bin/fluxq jobs    $S                # OFFERED -> PENDING -> RUNNING -> COMPLETED

# 6. On the site: turn part of it into resources of your own.
./bin/fluxq agent alloc   --dir ~/.fluxq-agent --nodes 16 --time 2h   # also --name, --queue, --bank
./bin/fluxq agent allocs  --dir ~/.fluxq-agent                        # pending, then active
./bin/fluxq agent release --dir ~/.fluxq-agent --name a1              # give it back early

# 7. From your machine: cut an agent off for good (its cluster leaves the fleet).
./bin/fluxq agent revoke $S --id agt_...
```

Every agent command, and where it is run:

| command | run it | what it does |
|---|---|---|
| `fluxq key generate [--out PATH]` | your machine | makes your user key; never overwrites one |
| `fluxq enroll --cluster N [--manager flux\|slurm\|kubernetes] [--allocations] [--owned] [--ttl 15m]` | your machine | prints a single-use token for one site, and says which scheduler its agent will drive |
| `fluxq agents` | your machine | enrolled agents, their allocations, `ok` or why not |
| `fluxq agent revoke --id A` | your machine | cuts an agent off; its work is planned again |
| `FLUXQ_ENROLL_TOKEN=T fluxq agent init --dir D --principal PUB [--cluster NAME]` | the site | spends the token, makes the agent key, writes `policy.json` |
| `fluxq agent run --dir D [--once] [--config FILE] [--long-poll] [--wait fcfs\|windowed] [--decline-over-wait 30m] [--return-after 2h] [--price 1.50]` | the site | pulls offers, submits to the site's scheduler as you, reports back; the last three choose how the site estimates its wait, whether it turns work away, and whether it hands back work that does not start (below) |
| `fluxq agent options --dir D` | the site | the options in effect; writes the commented `agent.yaml` template if there is none |
| `fluxq agent pause --dir D [--reason WHY]` | the site | the running agent takes no new work from its next pull on; jobs already there keep running and are still reported, and a job that was on its way waits for the site |
| `fluxq agent resume --dir D` | the site | the agent takes work again |
| `fluxq agent alloc --dir D --nodes N --time 1h [--name A] [--queue Q] [--bank B]` | the site | asks the site scheduler for an allocation |
| `fluxq agent allocs --dir D` | the site | allocations asked for and their state |
| `fluxq agent release --dir D --name A` | the site | gives an allocation back early |

#### Which scheduler the agent drives

The agent reaches a site's scheduler through one small interface (resources,
render, submit, status, cancel, and optionally the queue and allocations),
and each scheduler is one implementation of it that runs the scheduler's own
commands. Which one is decided when the site is enrolled:

| `--manager` | commands it runs | state |
|---|---|---|
| `flux` (default) | `flux` | tested against real Flux instances on every pull request |
| `slurm` | `sinfo`, `sbatch`, `scontrol`, `sacct`, `squeue`, `scancel` | **not yet run on a real Slurm.** Written from Slurm's documented formats and tested against canned output only; `pkg/siteagent/slurm.go` lists what to check on a real cluster. No allocations yet |
| `kubernetes` | `kubectl` | tested against a real cluster (kind) on every pull request: `make kubernetes-test`. One node and one task per job, run as one pod; no wait estimate and no allocations yet |

A Flux jobspec is given to Flux unchanged. For Slurm it is translated into a
batch script (nodes, tasks, cores per task, GPUs per node, time limit, queue
as partition, bank as account, environment, working directory, and the
command under `srun`); a jobspec that cannot be translated faithfully is
refused.

For Kubernetes it becomes a `batch/v1` Job: one pod, one container running
the jobspec's command directly (no shell), with the cores and GPUs asked for
as requests and limits and the time limit as the Job's deadline. The image is
the jobspec's `attributes.user.image`, or the site's default from its options
file. A jobspec for more than one node or task is refused: that is one
parallel program on an HPC scheduler and would become independent copies
here; running it properly needs an operator, which is not built in.

```bash
./bin/fluxq enroll --cluster kube --manager kubernetes
# at the cluster, with kubectl able to reach it:
FLUXQ_ENROLL_TOKEN='fqe1....' ./bin/fluxq agent init --dir ~/.fluxq-agent --principal 'ed25519:...'
$EDITOR ~/.fluxq-agent/kube/agent.yaml        # kubernetes: namespace, context, default image
./bin/fluxq agent run --dir ~/.fluxq-agent
```

#### Try all of it on one machine

In the devcontainer, with a four-node Flux test instance standing in for the
site. Plain HTTP is allowed here only because everything is on loopback.

```bash
make build
flux start --test-size=4                  # a shell inside a 4-node instance; run the rest there

export FLUXQ_KEY=/tmp/fq/user.key S='--server http://127.0.0.1:8099'
./bin/fluxq key generate --out $FLUXQ_KEY                 # copy the "public key:" value
PUB='ed25519:...'

./bin/fluxq serve --owner-key "$PUB" --insecure-http --addr 127.0.0.1:8099 \
    --public-url http://127.0.0.1:8099 --queue sqlite --dsn /tmp/fq/q.db \
    --heartbeat 2s --matcher foldmatch --feasibility matchbox &

./bin/fluxq enroll $S --cluster hazel --manager flux --allocations      # copy the fqe1... token
./bin/fluxq agent init --dir /tmp/fq/agent --token 'fqe1...' --principal "$PUB" --allow-plain-http
./bin/fluxq agent run --dir /tmp/fq/agent &

./bin/fluxq agents $S                                     # hazel, shared, ok
./bin/fluxq submit $S --file examples/job-hostname.json   # the only cluster so far is hazel
./bin/fluxq jobs $S                                       # COMPLETED on hazel

./bin/fluxq agent alloc --dir /tmp/fq/agent --nodes 2 --time 5m
./bin/fluxq agent allocs --dir /tmp/fq/agent              # a1  hazel.a1  active
./bin/fluxq satisfy $S --file examples/job-hostname.json  # hazel.a1 3.00, hazel 0.75
./bin/fluxq submit $S --file examples/job-hostname.json   # goes to hazel.a1: owned and free comes first

kill %2                                                   # stop the agent; wait three heartbeats (6s)
./bin/fluxq agents $S                                     # offline: no heartbeat for 8s
./bin/fluxq satisfy $S --file examples/job-hostname.json  # both clusters offline, nothing free
./bin/fluxq submit $S --file examples/job-hostname.json   # accepted; waits until a cluster is back
./bin/fluxq agent run --dir /tmp/fq/agent &               # one heartbeat and it is back
./bin/fluxq jobs $S                                       # the waiting job has run

./bin/fluxq agent release --dir /tmp/fq/agent --name a1   # hazel.a1 leaves the fleet
./bin/fluxq agent revoke $S --id agt_...                  # id from `fluxq agents`
```

What each side trusts:

- **The site trusts your key, not the control plane.** `--principal` is given
  at the site and stored in `policy.json`. The agent runs only jobspecs signed
  by a listed key, at most as many times as the signature allows, and only
  within the limits in that file. A missing limit denies.
- **The control plane trusts the agent's key.** The agent makes its key at
  `init`; the enrollment token is spent registering it and is never used again.
  `fluxq agent revoke --id ...` cuts an agent off.
- **Agents pin the control plane's TLS key**, carried in the enrollment token,
  so a self-signed server is fine and a proxy in between is not.
- **A signed request is good once, for one server.** The signature covers the
  method, the host it was sent to, the path, a timestamp, a nonce and the
  body, so a captured request cannot be replayed, changed, or presented to
  another control plane that trusts the same key. `--public-url` is how the
  server knows its own name: it accepts only requests signed for that host,
  so clients must use that address (a proxy in front may rewrite the `Host`
  header freely). Without `--public-url` the server cannot tell a request
  meant for another control plane from one meant for it, and `serve` says so
  at startup. The client will not send a signed request over plain HTTP
  except to localhost, and never follows a redirect.
- **Nothing is read from a stranger, and nothing is remembered about one.**
  The control plane reads a request body only after the caller has named a key
  it knows and sent whole signature headers with a current timestamp; the one
  exception is agent registration, which is capped at 64 KB and, without a
  live token, leaves no nonce and no audit record behind.
- **Neither side trusts the other's text or volume.** Text an agent reports
  (job ids, failure details, limits) is stripped of control characters and
  bounded before it is stored or shown, and a resource graph carrying such
  text is refused. One sync takes at most 1024 messages and an agent may
  report at most 64 allocations; an allocation's cluster name can never be
  given to another agent. The agent holds the control plane to the same
  standard: it checks the ids in the registration answer (`agent init
  --cluster NAME` also checks the cluster name), refuses a sequence number far
  ahead of the last, stops taking messages while 4096 answers are
  unacknowledged, and cleans anything it logs.
- **Site policy judges the job Flux will run.** A job for a shared queue must
  ask for its resources as nodes; one that names bare slots or cores is
  refused, since `max_nodes` could not be held to it. A jobspec that two JSON
  readers could understand differently (the same key twice in one object, or
  keys that differ only by case, such as `count` and `Count`) is refused, and
  a duration or count too large to represent counts as too large, never as
  small.
- **The enrollment token is a secret until it is spent.** Pass it as
  `$FLUXQ_ENROLL_TOKEN`, not `--token`: other users on a login node can read a
  command line.

Nothing stands in for Flux in the tests. The site agent and CLI tests start a
real Flux instance each (`flux start --test-size=N`, see `internal/fluxtest`)
and check what happened by asking it; `make flux-test` runs them, and without
`flux` on the PATH they are skipped. `make agent-e2e` runs all of this for real inside a Flux instance (the real
binary, TLS with a pinned self-signed key, a signed job completing in Flux, a
control-plane restart, revocation, and each refusal above); CI runs it on
every pull request.

**Shared or owned.** fluxq models two kinds of resource differently:

- A cluster enrolled without `--owned` is a **shared queue**, which fluxq can
  reach and does not control. It checks that a job could run there and offers
  it; the site's scheduler decides when. No allocations are kept for it here,
  because they would only drift from what the site is really doing.
- A cluster enrolled with `--owned` is an **allocation you hold** (the agent
  runs inside it: a `flux alloc`, a cloud cluster you started). fluxq models
  it exactly: it allocates from it, knows when it is full without asking, and
  ranks it ahead of any shared queue while it has room.

**You sign the job, the scheduler picks the cluster.** `fluxq submit` signs
the jobspec with your key wherever you run it (your laptop, a login node), and
that says nothing about where the job runs: the control plane places it on the
best cluster that trusts your key, and moves it if that cluster declines it,
goes offline, or loses it. `--site a,b` limits it to clusters you name, and it
then waits for those rather than move. Each site runs a given signature at most
once, but no site can see what another ran, so a copy of an unrestricted
signature could be run once at each of your sites. For one person running
their own control plane that is the right trade; use `--site` when it is not.

**Getting an allocation from the site.** You do not need a second enrollment
to turn part of a shared site into resources of your own. Enroll the site with
`--allocations`, then run `fluxq agent alloc` on the site (step 6 above).

The request goes through the site's own queue like any batch job. When the site
starts it, the agent already running there reports it, and it joins the fleet as
an owned cluster named `<site>.<name>` (`hazel.a1`): modelled exactly, ranked
first while it has room, and reached through the same agent and key. Jobs sent
to it run in the allocation's own Flux instance, not the site queue. A job that
would outlive the allocation is not started in it, and when the allocation ends
it leaves the fleet and any job still inside is planned again. A job signed for
the site (`--site hazel`) may run in the site's allocations too.

The agent may decline an offer (`policy`, `over_limit`, `untrusted`, ...). A
site that only says "not now" (it is full, its queue is too deep) is left
alone for a while and asked again; a job fails when every site it could run
at has refused it for a reason that will not change, and says the last one.

**A site that stops pulling is offline.** The control plane only knows what
an agent last told it. When an agent misses three heartbeats (`serve
--offline-after`), its cluster and every allocation reached through it are
treated as gone: `fluxq agents` and `fluxq satisfy` show `offline: no heartbeat
for ...`, their free nodes are not counted, they rank after every cluster that
is reporting, and nothing new is sent or signed for them. A job that can only
go there waits and says so. One heartbeat brings the cluster back. Jobs already
at the site are left alone until eight heartbeats pass (`--lost-after`); then
they are planned again, and if the agent returns it is told to cancel the
copies it still has. Raise `--lost-after` if your agents may be down longer
than that while their jobs keep running.

The agent asks for work with a plain request every heartbeat and nothing is
held open (`fluxq agent run --long-poll` opts into held requests, bounded by one
heartbeat, when offers must arrive within the second).

### Choosing between sites: the one where the job starts sooner

A shared site's queue is not ours to manage, but it is the site's to describe.
On every pull the agent reads the site's queue (every user's jobs, with
`flux jobs -A`) and reports how long a new job of a few sizes would wait. The
control plane ranks on that: between sites that could both run a job, it goes
where it starts sooner, and `fluxq satisfy` shows the estimate it used.

```
$ ./bin/fluxq satisfy --file examples/job-hostname.json
CLUSTER          SCORE   FREE-NOW FREE   WAIT     EXPECT   TRUST  PRICE   MATCHED
birch            0.75    true     4      0s       0s       1.00   -
hazel            -1.25   true     4      20m0s    20m0s    1.00   -
```

WAIT is what the site said. EXPECT and TRUST are the control plane's own,
from what it has seen the site do (below), and EXPECT is what the ranking
uses.

The estimate is conservative on purpose. It plays the queue forward first
come, first served, on whole nodes, taking each job's time limit as its run
time (an hour for a job with none). A real scheduler backfills and jobs end
early, so a job rarely waits longer than this says. The wait is one term of
the score: a long queue outweighs a better fit, a few seconds does not, and no
wait outweighs a subsystem the job asked for. An allocation you hold that is
free now still comes first.

### Choosing between sites: price against waiting

A site may also say what one of its nodes costs you for an hour
(`price_per_node_hour` in its options, or `agent run --price 1.50`): dollars
for a cloud, 0 for a cluster where your time is already granted. `fluxq
satisfy` shows it beside the wait.

By default the price is only shown. Start the control plane with `--scorer
cost` and it decides by it: for each site that could run a job it adds what
the site would charge (price x nodes x the hours the job asks for) to what
the waiting costs you (the wait expected there x `--wait-value`),
and sends the job where the sum is least.

```sh
fluxq serve ... --scorer cost --wait-value 20   # an hour of starting sooner is worth 20
```

`--wait-value` is the one knob. At 0 the cheapest site wins however long its
queue; as it grows, paying to start sooner wins for more and more jobs. A
site that states no price is taken to cost nothing.

### Trust: what a site did, against what it said

A site's wait estimate and its taking of a job are both promises, and
neither can be checked in advance. A cloud takes a job and has no capacity
for it; a scheduler's estimate is built on time limits nobody reaches. So
the control plane checks afterwards, by its own clock, and keeps a short
record for each site: the last twelve jobs it took, whether each started or
came back unstarted (handed back, never answered, or lost with the agent),
how long a job that came back had been there, and for each that started the
wait the site had estimated beside the wait it had.

From that record it works out two things, and ranks on them in place of the
site's word:

- **the chance a job sent there now starts** (TRUST). A run of failures at a
  site that otherwise delivers is read as an outage, and an outage that has
  lasted a while is expected to last about as long again.
- **whether the site is sent work at all.** When that chance is under one in
  four (`--trust-floor`) the site is *held*: nothing is sent there, however
  long the queue anywhere else, and `fluxq satisfy` says why. One job at a
  time is risked on it to find out whether it has recovered, at gaps that
  grow with how long it has been failing (between a quarter of an hour and
  an hour at the defaults), and the first job it starts ends the hold.
- **failing before the site says so.** A job that a site took and has not
  started, for more than twice as long as any job it lately started took
  (or twice the wait the site itself estimated, if longer), counts as a
  failure while it stays unstarted. A cloud whose instances come up in two
  minutes is seen to have stopped after about five, not when it gives up.
- **the wait to expect** (EXPECT): the site's estimate, scaled by how its
  estimates have turned out, plus the time a job should expect to lose to
  work coming back. A site that says "no wait" and hands back half of what
  it takes after ten minutes is expected to cost ten minutes.

A site that declines a job has broken nothing (it said no before the job
lost any time), and a job that ran and failed is not held against the site.
Nothing a site says about itself can raise its standing. `fluxq agents`
shows each site's record:

```
AGENT         CLUSTER  ...  TRUST                                        STATUS
agt_3kZ...    cloud    ...  0.21 (started 9 of its last 12; waits x1.00)  ok
agt_9pQ...    hazel    ...  1.00 (started 12 of its last 12; waits x0.31) ok
```

`fluxq serve --trust-half-life 30m --trust-window 12 --trust-floor 0.25`
are the settings (how fast an outcome stops counting, how many are kept,
and below what chance a site is held). `--trust-floor 0` never holds a
site; `--trust-half-life 0` keeps no record and ranks on what sites say
alone.

### When a job fails: the site says what next

A job that started and failed is not always the job's fault, and only the
site can tell. So the site's agent says, with the failure, what it advises:

- **stop**: the program exited badly, or ran out of the time it asked for.
  Running it again would repeat it. The job is failed, as before.
- **here**: the scheduler ended the job because of something under it (with
  Flux, an `exec` exception: a node or broker lost). The remedy is at the
  site, so the site applies it: the agent starts the job again itself, as
  a new job in the same attempt, and tells the control plane that it has
  and why. Nothing is placed again.
- **elsewhere**: that has now happened twice, or the site could not keep
  the job's resources. The site is struck off for this job and it is placed
  on another; with no other, it fails and the note says why.

Every report of a failure says why, as far as the site can tell (`exit`,
`timeout`, `node`, `alloc`). A start the site makes itself is spent from
the same allowance as any other: one signature starts a job at one site at
most four times. When that is used up the site advises elsewhere. Only the Flux backend reads a cause so
far; Slurm and Kubernetes sites always advise stop.

### Following what happens: the event log

Everything that happens to a job, and everything a site is sent or says, is
one numbered event in one log. Read it with a cursor, and let the request
wait for the next event instead of asking again and again:

```bash
./bin/fluxq events $S                            # everything so far
./bin/fluxq events $S --follow --after -1        # from now on, as it happens
./bin/fluxq events $S --follow --workflow run-7  # one workflow run (attributes.user.workflow in its jobspecs)
./bin/fluxq events $S --job job-0001 --follow --until-done   # exits 0 if it completed, 1 if not
./bin/fluxq jobs   $S --workflow run-7
```

```
1      04:09:35  job.submitted      job-0001
3      04:09:36  job.matched        job-0001#1 @alpha
4      04:09:36  job.dispatching    job-0001#1 @alpha
5      04:09:36  job.running        job-0001#1 @alpha  dispatched
9      04:09:37  job.completed      job-0001#1 @alpha  [emu] MiniCluster COMPLETED; exit 0
```

Over HTTP it is `GET /v1/events?after=N&wait=30` with optional `job`,
`workflow` and `kind` (`job.` for every job event, `site.` for the sites');
the answer carries the cursor for the next request. A job's last event says
why it ended (`cause`, `exit`), which is how a tool running a workflow tells
a step that failed from a step a site lost: a job that is moved to another
site keeps its id and shows `job.requeued` on the way. A site reports its
states only when it pulls, so a short job may never be seen `running`.
With `--queue sqlite` the log is kept in the same file as the jobs.

### The agent's options file

[docs/agent.md](docs/agent.md) is the short guide to starting an agent, with
the whole file as it is written.

`fluxq agent init` writes `agent.yaml` beside the agent's key, with every
option present, explained, and commented out at its default. `fluxq agent
run --dir D` reads it, so starting the agent is the same command every time;
a flag on `agent run` overrides the file for that run, `--config FILE` names
a different one, and `fluxq agent options --dir D` shows what is in effect
(and writes the template into a directory enrolled before there was one). An
option the agent does not know stops it from starting, so a misspelling is
not silently ignored.

```yaml
#long_poll: false
#wait: scheduler
#decline_over_wait: 0s
#return_after: 0s
#price_per_node_hour: -1
#kubernetes:
#  kubeconfig: ""
#  context: ""
#  namespace: default
#  image: ""
```

This is not the site's policy. `policy.json` says what the site will run and
for whom and is always checked first; `agent.yaml` says how the agent goes
about it, and nothing in it can let in work that policy refuses.

### What the site decides for itself

Some judgements are the site's to make, and each is a function in the agent
with a plain default and room for something that learns or reasons to stand
in its place (`pkg/siteagent/decide.go`). Policy always comes first: an offer
is checked against the signature and `policy.json` before any of this is
asked, so what is described here can make a site take less work and never
more.

| judgement | `agent run` flag | choices |
|---|---|---|
| how long a new job would wait here | `--wait` | `fcfs` (default): the queue played forward first come, first served. `windowed`: that, corrected by how this agent's recent jobs really fared, over a sliding window, so it follows the site through the day |
| whether to take an offer that policy allows | `--decline-over-wait 30m` | default: take all of it. With the flag, work that would wait in the shared queue longer than that is turned away, and the control plane offers it elsewhere |

| whether to keep a job that is not starting | `--return-after 2h` | default: leave it in the queue. With the flag, a job the site took that has still not started after that long is removed from the shared queue and handed back, and the control plane places it again |

Turning work away, or handing it back, says "not now" and nothing against
the job. The control plane leaves that site alone for a while (the time the
site suggests, five minutes if it suggests none) and offers the job to the
next best site that could run it; when every such site has said not now, the
job waits and the first of them is asked again when its time is up. `fluxq
job ID` says which site that is and when. A job fails only when every site
that could run it has refused it for a reason that will not change: it is
outside the site's policy, or the site does not trust the signature.

### Simulating a fleet

`fluxq simulate` runs the real control plane and real site agents against
sites that are made up, on a clock moved by hand: a cluster with a queue
that other people use, a cloud that makes nodes on demand and does not
always have them. A day of work takes seconds, costs nothing, and comes out
the same for the same seed. It needs no server and no scheduler.

```sh
fluxq simulate --scenario examples/simulate/hpc-and-cloud.yaml --out results/
```

It is for experiments (what happens to work when a cloud has no capacity,
how placement follows a site's queue), not a substitute for the tests,
which run real schedulers. [docs/simulate.md](docs/simulate.md) says what in
it is real, what is not, and what every key of a scenario means.

### Choosing the match engines

Matching is two questions, and each can be given to a different engine:

```bash
./bin/fluxq serve --matcher foldmatch                        # one engine for both
./bin/fluxq serve --matcher foldmatch --feasibility matchbox # one for each
```

| | answers | engines |
|---|---|---|
| `--feasibility` | where *could* this job run, across everything reachable | `matchbox[:quotient\|twostage\|exhaustive]`, or any of the below |
| `--matcher` | allocate it *exactly here*, on clusters that are owned | `sim` (dev double), `fluxion` (`-tags fluxion`), `foldmatch` |

[foldmatch](https://github.com/converged-computing/foldmatch) matches by
Fluxion's rules on a folded graph, in pure Go.
[matchbox](https://github.com/converged-computing/matchbox) answers feasibility
only, for node shapes across the whole fleet at once. With no flags the engine is
Fluxion when it is compiled in and the dev double otherwise. Every engine and
pairing runs the same tests (`pkg/matcher/engines_test.go`), which include
agreeing with each other, and with real Fluxion under `make fluxion-test`.

### The Jobspec

We are using the Flux v1 jobspec (RFC 25) with an added block requires for subsystems.
This is based on work that I did for [jobspec nextgen](https://compspec.github.io/jobspec/docs/#/spec?id=requires).
I still like the design :)

```json
{
  "version": 1,
  "resources": [
    {"type": "node", "count": 1, "with": [
      {"type": "slot", "count": 1, "label": "default",
       "with": [{"type": "core", "count": 8}]}
    ]}
  ],
  "tasks": [{"command": ["lmp", "-i", "in.reaxff"], "slot": "default",
             "count": {"per_slot": 1}}],
  "attributes": {"system": {"duration": 3600, "job": {"name": "lammps-kokkos"}},
                 "user": {"image": "lammps:latest"}},
  "requires": {
    "software": [{"type": "lammps", "with": [{"type": "kokkos"}]}]
  }
}
```

The top-level resources, tasks, and attributes are the **containment** request,
matched as-is (it is already a valid Flux jobspec. Each `requires.<subsystem>`
is another section, in the *same* Flux resource vocabulary, that we use for
fluxq to query subsystems. This allows us to fully define a job's requirements
across subsystems in one jobspec. Preloading is also JGF: `serve --fleet <dir>`
loads a directory of JGF clusters. And storage backends:

```bash
./bin/fluxq serve --queue sqlite        # durable queue, local file, no server
./bin/fluxq serve --queue postgres      # durable queue for production
make fluxion                             # build with the REAL Fluxion matcher (see §7)
```

An empty cluster (no containment yet) is legal — it just can't schedule anything
until a countable subsystem is attached.


## The pipeline

```
POST /v1/jobs/submit ─▶ [queue: provisional]
                      │  schedule loop (policy picks order)
                      ▼
               [matcher: Satisfy?] ── impossible ─▶ FAIL (+ optional suggestion)
                      │  feasible on ≥1 cluster
                      ▼
               [matcher: Match] ── all full now ─▶ wait, recheck next pass
                      │  allocation = a chosen cluster
                      ▼
               [transform] ─▶ native manifest | command
                      │
                      ▼
               [driver.Submit] ─▶ native remote handle
                      │  monitor loop
                      ▼
               [driver.Status] ─▶ terminal ─▶ matcher.Free (release the nodes)
```

The **jobspec is the interlingua** (`pkg/jobspec`) — a real Flux jobspec
(RFC 25) plus a `requires` block: selection matches on it, transform compiles
out of it.

## Concepts

- **Fleet & JGF graphs.** Each cluster is a set of flux-sched resource graphs — countable containment plus descriptive capability trees like software or network.
- **Matcher.** Checks which clusters can satisfy every requested subsystem (feasibility), then allocates the countable ones on the chosen cluster when it is one we own (placement). The two are separate engines behind one seam: Fluxion, foldmatch, matchbox, or a pure-Go double offline.
- **Scoring.** Among feasible clusters, prefers the best fit and breaks ties randomly.
- **Policies.** Decide queue order — first-come-first-served, or backfill so a blocked job doesn't hold up smaller ones.
- **Queue.** In-memory by default, or durable via SQLite/Postgres.
- **Transform.** Turns the jobspec into each backend's native form; today templated, eventually agentic.
- **Dispatch.** One driver per backend; emulated clusters are satisfy-only, Kubernetes applies any manifest generically, Flux dispatches through libflux.
- **Reconcile.** When a job can't fit anywhere, optionally suggest a reshaped one that would.

Here is the architecture:

![docs/img/architecture.png](docs/img/architecture.png)

## Life of a Job

Follow the numbers against the commands in §1.

1. **Submit.** `fluxq submit` (or `POST /v1/jobs/submit`) puts a job in the queue in
   the `SUBMITTED` (provisional) state.

2. **Schedule pass (policy).** Every tick the manager pulls provisional jobs in
   the order the **policy** dictates (`FCFS` or `Backfill`) and tries to place
   each one. Backfill can run a small job behind a reserved head-of-line job.

3. **Feasibility — can this job EVER run?** (`matcher.Satisfy`) A cluster passes
   if every subsystem the job requests **satisfies** against that cluster's
   graph (e.g. `lammps`, `efa`) AND its containment shape could structurally
   hold the job (enough nodes of the right size).
   - If the fleet is **empty**, nothing is "impossible" yet → the job **waits**.
   - If clusters exist but **none** can ever satisfy it (missing software, or
     too big for every cluster) → the job **FAILS** as impossible.

4. **Capacity — can it run right now?** (`matcher.Match`) Among the feasible
   clusters, is there one with **free** nodes? If yes, the job is assigned to
   that cluster (an *allocation*). If all feasible clusters are momentarily
   full, the job is **not** failed — it waits with a "waiting: N candidates,
   none free" note and is rechecked each pass.

5. **Transform.** The chosen cluster's manager type decides the native form:
   a MiniCluster CR (flux-operator), a `batch/v1` Job (k8s), a SlurmJob
   (slurm-operator), or a `flux submit` command (flux-uri). `transform` renders
   the agnostic jobspec into that dialect.

6. **Dispatch.** The per-manager `driver.Submit` sends the artifact to the
   cluster and returns a native handle (a real flux jobid, or an emulated
   handle like `fluxjob-fA1B2`). Backend drivers handle dispatch.

7. **Monitor & free.** A monitor loop polls `driver.Status` for active jobs.
   On a terminal state (completed/failed/timeout) it releases the allocation
   (`matcher.Free`) so those nodes are available again. `fluxq jobs` shows the
   whole queue at any moment.


### In the devcontainer

> recommended

`.devcontainer/` builds on `ghcr.io/converged-computing/fluxq-base`
(`Dockerfile.base`, built with `make base-image`), which has a pinned release
of flux-sched prebuilt at `/opt/flux-sched` (plus Postgres for the durable
queue). The image tag, `REAPI_BINDINGS` in the Makefile and `go.mod` name the
same flux-sched release and move together. Open the
repo in it — VS Code “Reopen in Container”, or `devcontainer up
--workspace-folder .` — then use the Fluxion make targets (the CGO flags for
`/opt/flux-sched` are baked in):

```bash
make fluxion        # build with the REAL Fluxion matcher
make fluxion-test   # run the whole suite against real reapi (incl. the cross-matcher conformance)
make flux-test      # site agent + CLI tests, each against a real Flux instance it starts
make agent-e2e      # hardened control plane + site agent + this container's Flux, end to end
make fluxion-bench  # real Fluxion match benchmarks
make run            # serve with real Fluxion selection
```

### Jobspecs

```bash
pip install -e ./client/py[aws] --break-system-packages
```

Run

```bash
fluxq-select --manifests-dir manifests --clusters clusters.json --goal "run LAMMPS REAX efficiently, CPU to minimize costs." --out-dir jobspecs --model us.anthropic.claude-sonnet-5
```

### To test flux-core

```bash
make fluxcore
flux start bash -c '
  ./bin/fluxq serve &
  sleep 1

  ./bin/fluxq managers        # flux-uri -> REAL DISPATCH: yes  (proves libflux is linked)

  SECRET=$(./bin/fluxq cluster register --name hpc --manager flux-uri --config uri=local | sed -n "s/^secret: //p")
  export FLUXQ_SECRET=$SECRET
  ./bin/fluxq cluster subsystem from-flux --cluster hpc

  ./bin/fluxq submit --file examples/job-hostname.json
  sleep 2
  ./bin/fluxq jobs            # HANDLE is a real ƒ jobid; STATE COMPLETED; NOTE "finished (exit 0)"
'
```


### TODO:

- Right now the real dispatch returns a JobID. Arguably we can do some kind of request to the cluster to get a lot, status, etc.
- The Kubernetes interfaces should have common underlying abstraction.
- Agentic transform needs to be done.
- It should not be possible to re-register an existing cluster!


### Reapi Issues

These are issues I am logging as I work with reapi:

 - [InitContext](https://github.com/flux-framework/flux-sched/issues/1525) cannot extend beyond one process due to string interner. fluxq works around it by running one reapi context per worker subprocess.
 - `reapi_cli_match_satisfy` reported `sat=false` whenever `errno` was `ENODEV`, without checking its own return code, and `errno` is not reset on success: after one unsatisfiable request a context answered "unsatisfiable" (rc 0, sat false) to requests that match. A CPU-only cluster stayed infeasible for good after the first job that did not fit it. **Fixed upstream** in flux-sched v0.53.0 ([#1522](https://github.com/flux-framework/flux-sched/pull/1522)); v0.55.0 ([#1526](https://github.com/flux-framework/flux-sched/pull/1526)) then dropped the `sat` parameter. fluxq is pinned to flux-sched v0.58.0 (`REAPI_BINDINGS` in the Makefile, `go.mod`, and `FLUX_SCHED_VERSION` in `Dockerfile.base`, which must move together) and reads that return code: 0 satisfiable, 1 not, -1 an error (`pkg/matcher/fluxion_worker.go`).
 - The traverser requires a containment subsystem, so every subsystem graph fluxq loads carries a containment backbone (its resource types are the subsystem's, but the structural subsystem is `containment`).

## License

HPCIC DevTools is distributed under the terms of the MIT license.
All new contributions must be made under this license.

See [LICENSE](https://github.com/converged-computing/cloud-select/blob/main/LICENSE),
[COPYRIGHT](https://github.com/converged-computing/cloud-select/blob/main/COPYRIGHT), and
[NOTICE](https://github.com/converged-computing/cloud-select/blob/main/NOTICE) for details.

SPDX-License-Identifier: (MIT)

LLNL-CODE- 842614
