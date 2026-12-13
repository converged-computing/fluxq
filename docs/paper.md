# fluxq: a pull-based control plane for work across sites that cannot be reached

Working notes for a paper (IEEE conference format, eventually). This file is
the record of the design as it is built: what exists, what was measured, what
was decided and why, and what is still open. Each claim is marked:

- **[built]** in the repository, with tests
- **[run]** also exercised by hand on a real deployment
- **[planned]** agreed, not built
- **[open]** undecided

Keep it current. Nothing here should be a result until it has been measured;
section 8 lists the experiments that would produce the results.

Last updated: 2026-12-08.

## Abstract

*To write last.* One sentence of the claim so far: a user can hold one queue
across HPC sites and clouds that will not accept inbound connections, without
any site trusting the service that holds the queue, because sites pull work
that the user has signed and remain the authority on their own state.

## 1. Introduction

The problem, in the order the paper should make it:

1. A scientist's work could run in several places: allocations at HPC centres,
   a group cluster, a cloud account. Each has its own scheduler and queue.
2. A meta-scheduler that pushes work to sites needs a way in, and credentials
   for each site, held centrally. Most HPC centres allow neither: no inbound
   connections, and no service holding a user's credentials.
3. Sites do allow outbound requests from a login node, by a user's own
   process.
4. So: invert it. The site runs a small agent as the user. The agent pulls.
   The control plane never connects to a site and never holds a site
   credential.
5. That raises the question the design answers: if the control plane cannot
   be trusted with the site, what stops it running anything it likes there?
   The user signs each job; the site checks the signature and its own limits.

*Relation to the earlier fluxq paper (matching a job against a fleet's
containment and descriptive subsystems): to be written by vsoch. This paper
is those components built into a service that sites join.*

## 2. Design principles

1. **Sites pull.** Every connection is made by the site, outbound, over HTTPS.
   **[built] [run]**
2. **The site is the authority on its own state.** Resources, running work
   and limits are reported by the site on each pull; the control plane keeps a
   copy, not the truth. A control plane that loses its copy is told again.
   **[built]** for resources and for work the control plane still has a
   record of; **[planned]** for rebuilding a lost queue from what sites report
   (section 7).
3. **The control plane is not trusted with the site.** It can withhold or
   delay a user's job. It cannot invent one, change one, or exceed the limits
   the site's owner wrote down. **[built]**
4. **Reserve what is ours; only ask about what is not.** Resources the user
   holds (an allocation) are modelled exactly and reserved. A site's shared
   queue is only checked for feasibility, because the control plane cannot see
   the other users in it. **[built]**
5. **Nothing is configured twice.** A site is enrolled once. Restarting the
   control plane, the agent, or the machine under either needs no new
   enrollment. **[built] [run]**

## 3. Architecture

Figure: `docs/design/fluxq-architecture.png`.

**Control plane** (`fluxq serve`). One static binary. Holds the queue (river
on SQLite, on local disk), the fleet model, the enrolled agents, and its TLS
key. Decides which cluster a job goes to and offers it there.

**Site agent** (`fluxq agent run`). Runs on a site's login node as the user,
inside or beside a Flux instance. On each pull it sends a heartbeat (its
resources, its limits, the state of work it holds, whether it is paused) and
receives offers and cancellations. It submits accepted work to Flux as the
user and reports back. Plain pull on an interval (15 s by default), or a long
poll so an offer arrives at once. **[built] [run]**

**Client** (`fluxq submit`, `jobs`, `agents`, ...). Signs requests and jobs
with the user's key.

**The backend is Flux only, today.** The agent's backend is an interface
(resources, submit, status, cancel, allocate, release); Flux is its one
implementation. **[built]** Other backends: **[planned]**, see section 6.

## 4. Trust and authentication

Three keys and a pin. No shared secret is stored on the control plane.

| what | held by | proves |
|---|---|---|
| user key (Ed25519) | the user | requests to the control plane are the owner's; a jobspec is the user's |
| agent key (Ed25519) | each site agent | a pull comes from that enrolled agent |
| enrollment token | printed once, single-use, 15 minutes | this new agent was invited by the owner |
| TLS key and its pin | the control plane; the pin by everyone else | this server is the one that was enrolled with |

- **Requests.** Signed by the user key, bound to the host in the control
  plane's `--public-url`, so a request signed for one control plane cannot be
  replayed at another that trusts the same key. Checked before the body is
  read. **[built]**
- **Jobs.** The jobspec is signed at submit. The agent verifies the signature
  against the principals in its own `policy.json` before anything reaches
  Flux. **[built] [run]**
- **Site policy.** `policy.json`, written at the site by the account's owner,
  never fetched: the principals whose jobs will run; limits per job (nodes,
  walltime, cores and GPUs per node) and on jobs active at once; the queues
  and banks a job may name. The agent refuses anything outside it. **[built]**
- **Transport.** TLS with a self-signed key, trusted by the pin of its public
  key, carried to the agent inside the enrollment token. No certificate
  authority. **[built] [run]**
- **Identity is not location.** The control plane's address can change
  without re-enrolling anything: trust rests on the pin and the keys.
  **[built]**; moving address is still three manual steps, see
  `docs/google-cloud.md`.
- **Hostile input.** Jobspecs are parsed strictly (duplicate or case-folded
  keys, excessive depth and trailing documents are refused). Both sides bound
  what the other may send (batch sizes, outbox, work held, sequence jumps),
  and text a site reports is cleaned before it is shown. **[built]**
- **Revocation.** The owner cuts off an agent's key; its cluster leaves the
  fleet and its work is planned again. **[built]**

**Threat model, to state precisely in the paper [open]:** what a compromised
control plane can do (withhold, delay, replay an already-signed job within
its validity, lie to the user about state) and cannot do (run unsigned work,
exceed site policy, obtain site credentials); what a compromised agent can do
(lie about its resources and its jobs' results) and cannot (act for another
site, read another user's work).

## 5. Modelling a cluster

Unchanged from the earlier fluxq work: a cluster is a set of named subsystem
graphs in JGF. One is `containment`. Each is either *countable* (allocated
from) or *descriptive* (satisfy-only).

What is new is where the graphs come from and which kind they are:

- Enrolling an agent registers an empty cluster.
- The agent reports containment, built from `flux resource R`, on each pull;
  the control plane replaces its copy when the hash changes. A site that
  grows, shrinks or drains is seen on the next pull. **[built] [run]**
- **A shared site's containment is descriptive.** The matcher asks whether a
  job could fit, and never reserves. **[built]**
- **An owned site, or an allocation, is countable.** An allocation made with
  `fluxq agent alloc` is a cluster of its own, linked to its site, reserved
  from exactly, and known to be full without asking. **[built]**
- **Descriptive subsystems (software, architecture, network) are not
  reported by agents yet.** An agent cluster matches on resources alone.
  Decision: the site should describe these itself through its agent, signed
  like its resources, not have them attached centrally. **[planned]**, after
  the hardening experiments.

## 6. Selection and placement

Two questions, each given to an engine through one interface:

| question | flag | engines |
|---|---|---|
| where could this job run, across everything reachable | `--feasibility` | matchbox, or any below |
| which exact resources, on clusters that are owned | `--matcher` | Fluxion (flux-sched 0.58.0), foldmatch, sim (a test double) |

Every engine and pairing runs one conformance suite, including agreement with
each other and with Fluxion. **[built]** The pairing matchbox + foldmatch is
tested against real Flux instances for owned allocations; it has not yet been
run on the cloud deployment, which used sim. **[planned]** as experiment E1.

**Ranking today [built]:** matched subsystems first, then best fit on
containment, a small bonus for free-now, and a larger one for owned resources
that are free now (an allocation already held beats a queue someone else
runs).

**Wait time [built], on branch `wait-aware-selection`.** Decision
(2026-12-08): the control plane does not try to control a site's queue. The
site describes its queue; the control plane only chooses where to submit.

- *The signal.* On each pull the agent reads the site's queue for every user
  (`flux jobs -A`, and node counts from `flux resource list`) and reports the
  estimated wait for a new job of 1, 2, 4, ... and all nodes
  (`Heartbeat.ETABuckets`). The control plane reads the estimate for the
  smallest reported size at least as large as the job. Allocations report
  none: they are accounted for exactly.
- *The estimate.* The agent plays the queue forward first come, first served,
  on whole nodes, taking each job's time limit as its run time (an hour for a
  job with no limit). It is conservative by construction: backfill and early
  finishes make the real wait shorter, rarely longer. It needs only the job
  list, so it is the same for any scheduler. Flux's own start estimates
  (`annotations.sched.t_estimate`, present under sched-simple, and under
  Fluxion only for jobs it has reserved) are not used; comparing against them
  is a possible experiment.
- *The score.* A penalty of `3 * w / (w + 600 s)`: nothing for no wait, 1.5
  at ten minutes, at most 3. So a long queue outweighs fit and the free-now
  bonus together (1.5), a few seconds does not, and no wait outweighs a
  matched subsystem (10). An owned allocation free now (+2) still comes
  first. A site that gives no estimate is not penalised. The two constants
  are a first guess and should be justified or swept in E4.
- *Checked* with two real four-node Flux instances, one loaded directly with
  jobs that are not ours: the idle one ranks first without a tie, four jobs in
  a row go there, and the loaded site's wait returns to zero when its queue
  clears. Also through the real binary in the end-to-end script.

Known gaps **[open]**:

1. *Staleness.* The estimate is as old as the last pull (15 s by default).
   Jobs the control plane offers between two reports are all ranked on the
   same numbers, so a burst can pile onto the site that looked idle. It
   corrects on the next report. Counting our own not-yet-reported offers
   would close most of it.
2. *Queues.* One estimate per site, across all its queues. A site whose
   queues have separate nodes or limits needs one per queue; the protocol
   field (`Partition`) exists.
3. *Whole nodes.* A job asking for cores is counted as the nodes those cores
   need, and a node is "free" as the scheduler lists it. Sites that pack
   several jobs on a node are estimated pessimistically.
4. *A second chance.* A job pending at a site well past its estimate, while
   another site could start it, could be withdrawn and offered again. Cancel
   and re-plan exist (for a lost agent); this would be a new trigger. Not
   built; measure whether it is needed first.
5. *Cost on the site.* Three extra `flux` commands per pull.

## 7. Operation and failure

- **Durable queue.** With `--queue sqlite` jobs and enrolled agents survive a
  restart of the control plane. **[built] [run]**
- **Agents wait.** While the control plane is down an agent retries; jobs
  already at the site keep running; when it answers, the agent reports them.
  The end-to-end test restarts the control plane mid-run. **[built]**
- **Silence.** An agent quiet for 3 heartbeats is offline (not offered work);
  for 8, its jobs are planned again and cancelled at the site if it returns.
  **[built]**
- **Pause.** `fluxq agent pause` at the site: no new work from the next pull;
  running jobs continue and are reported; a job on its way waits and is not
  counted as declined. **[built]**
- **Losing the control plane's database. [planned]** Today nothing rebuilds
  the queue. But each agent holds the work it was given, with the user's
  signature on every job, so the sites together hold the truth about running
  work. The control plane should re-adopt what agents report, as it already
  re-learns their resources. Open: jobs that were queued and not yet offered
  exist nowhere else and are lost; whether the client should keep a record.

## 8. Experiments

Deployment used so far **[run]**: control plane on one Google Cloud VM
(e2-small, Debian 12, static binary, systemd, reserved address, sqlite, TLS
auto); one site, a four-node Flux test instance in a container on a laptop;
client on the laptop. A signed job was submitted, offered, pulled, checked
against policy, run by Flux, and reported complete. Steps: `docs/google-cloud.md`.

Planned, in order:

- **E1. Real selection.** Switch the control plane to matchbox + foldmatch;
  enroll a second site of a different size; check ranking and placement.
- **E2. Owned allocation.** `agent alloc` on one site; jobs go there first,
  fill it exactly, spill to the shared site.
- **E3. Failure on a real network.** Stop the VM mid-job; kill an agent
  mid-job; pause with work queued; let an allocation expire with jobs in it.
- **E4. Wait-aware selection.** The mechanism is built and tested (section
  6). Still to measure: time to start against random choice across a
  workload; how far the conservative estimate is from the real wait under
  backfill; sensitivity to the two score constants and to the pull interval
  (the staleness gap).
- **E5. A real site.** An agent on a login node at an HPC centre. Untested
  there: `--bank` (needs flux-accounting), real queue names, a real firewall.

Measurements the paper will want **[open]**: time from submit to offer to
start, against pull interval and long poll; control-plane cost per agent and
per pull; behaviour with many agents; time to recover after each failure.

## 8a. The site agent's backends and its decisions

Two things an agent has that are easy to confuse, and a third that is not an
agent of this kind at all. Terms fixed 2026-12-08:

- **Site agent** (cluster agent): runs at a site as the user, pulls work.
  Everything in sections 3 to 7.
- **Backend:** how a site agent reaches that site's scheduler.
- **Service agent:** a service of the control plane, launched by it for a
  scoped piece of work (section 9). Not a site agent, and not what this
  section is about.

### Backends [built: Flux, Kubernetes, Slurm (untested on real Slurm)]

The agent reaches the scheduler through one interface: resources, submit,
status, cancel, and optionally allocate/release and queue. Decision
(2026-12-08): a backend drives the scheduler's own executable as a
subprocess, with an argument vector and never a shell string. No SDKs or
language bindings for now. Why: the agent stays one static binary that runs
on any login node; the cost (a fork per call, parsing output, polling rather
than events) is accepted until an experiment shows it matters.

- **Slurm [built; NOT RUN ON A REAL SLURM].** Written from Slurm's documented
  formats and tested against canned output only, by agreement (2026-12-08),
  until it can be run on a real cluster; `pkg/siteagent/slurm.go` marks what
  to check there. No allocations yet. The same interface over `sinfo`/`scontrol`
  (resources), `sbatch` (submit), `squeue`/`sacct` (status), `scancel`,
  a held job for an allocation, and `squeue` for the queue. Partitions map
  to queues and accounts to banks. Slurm reports its own start estimates,
  which should replace the first-come-first-served estimate there. The hard
  part is rendering a Flux jobspec as a batch script. Must be tested against
  a real Slurm, as Flux is.
- **Kubernetes [built; tested against a real cluster in CI with kind].**
  Driven through `kubectl`. A persistent cluster is enrolled like any site.
  A jobspec of one node and one task becomes one `batch/v1` Job: one pod,
  one container running the command directly, cores and GPUs as requests and
  limits, the time limit as the Job's deadline, the image from the jobspec
  or the site's default. The manifest is built as data, not text. Decision:
  a jobspec for several nodes or tasks is refused rather than run as
  independent copies; running one parallel program needs an operator (the
  Flux Operator), not built. Not built: a wait estimate (so a Kubernetes
  site looks like no wait beside a busy HPC site, which is a bias to
  measure), allocations, and the ephemeral case, a cluster provisioned for
  work and then removed, which belongs with provisioning (section 9). Open:
  what "resources", "queue" and "wait" mean for a cluster that can grow.

**The agent's options [built].** How an agent runs is a file beside its key
(`agent.yaml`), written at enrollment with every option commented out at its
default, so the choices are recorded at the site and the command to start it
never changes. It is deliberately not the policy: policy says what may run,
options say how the agent goes about it, and nothing in the options can
widen the policy.

### Decisions the agent makes, and functions it may call [first step built]

The idea (vsoch, 2026-12-08): the agent should be able to *reason* about a
decision and call functions we provide to carry it out, in the manner of MCP
tools. For example a model that estimates wait, backed by streaming machine
learning that learns over a window (as River does), which suits HPC where a
queue's behaviour drifts through the day; or deciding whether to accept an
offer, and then calling the function that accepts and submits it. A library
of such functions, each backed by some kind of model, is the goal.

What this is and is not:

- The agent calls **functions we provide**, each a typed operation. It does
  not compose commands or run subprocesses of its own choosing.
- It is the *site's* agent deciding about the *site's* part: whether, when
  and how to take work it has been offered.
- **Policy is the first point of entry** (decided 2026-12-08). An offer meets
  the signature check and `policy.json` before anything is asked to think, so
  a job the site does not allow is refused at once and cheaply. Whatever
  decides afterwards sees only allowed work and can only narrow: its whole
  vocabulary is "take it" or "not now". It cannot widen what the site does.

**Built** (`pkg/siteagent/decide.go`), each a function with typed facts in,
a typed answer out, and a fixed rule as the default:

1. *Wait estimate* (`WaitEstimator`; `agent run --wait`). `fcfs` is the
   default (section 6). `windowed` is the first learner: the agent records,
   for each of its own jobs, what FCFS predicted at submit and what the wait
   turned out to be, and corrects the estimate by two medians over a sliding
   window: the ratio actual/predicted for jobs predicted to wait, and the
   actual wait of jobs predicted to start at once (the site's floor). The
   ratio is clamped to [0.05, 3]. Estimators are stateless: the window is an
   input, kept in the agent's state file, so an answer can be reproduced.
   The arithmetic is tested; **whether it estimates better than FCFS on a
   real workload is not measured** (experiment E4).
2. *Taking an offer* (`Decider`; `agent run --decline-over-wait`). Default:
   take everything policy allows. `DeclineOverWait` turns away shared-queue
   work the site expects to wait longer than a limit, so it is placed
   elsewhere. Tested with real Flux: a decider is never asked about a job
   policy refuses; a declined job goes to the next site.

Limits of what is built, and what is open:

- The actual wait is measured to when the agent noticed the job had started,
  so it is late by up to one pull.
- Observations come only from the agent's own jobs, so a site that receives
  little of our work learns slowly. Other users' jobs could be observed from
  the queue too.
- "Not now" is retried (section 8b): the site is left alone for the time it
  asked and the job is placed again. Until 2026-12-08 a job declined by
  every site failed.
- **Not built: the model, and the MCP shape.** There is no reasoning model
  behind any function yet, and the functions are Go interfaces, not tools a
  model can list and call. Next: a registry that describes each function
  (name, purpose, typed input and output) so that an MCP server over it is a
  thin layer; then a decider that is a model given those tools. To settle:
  where the model runs (at the site, which may have no outbound access
  beyond the control plane), what it costs per decision, and recording each
  decision and the calls behind it so a placement can be explained.
- Candidates for further decision points: when to ask for or release an
  allocation; which allowed queue or bank to use.

## 9. Next: services and provisioning

**A service [planned; design open].** Definition agreed 2026-12-08: a cloud
service or instance, launched by the control plane, to do one scoped piece of
work. Analogous to a site agent, but created on demand rather than enrolled
by a person.

**Provisioning.** The first service: for a job, either assign it to an
enrolled cluster or create a cloud cluster for it, one-off, within a policy
the user wrote saying what they may create. Thoughts so far:

- The user's creation policy is the site's `policy.json` moved to the cloud
  side: limits written by the owner, enforced by the thing that holds the
  credentials. Cloud credentials stay out of the control plane.
- One selection path: the provisioner appears as a site advertising what it
  could create, with a cost and a start-up time, so it is ranked against real
  clusters. Start-up time is the same quantity as queue wait (section 6).
- How the new cluster joins **[open]**: the provisioner runs the job and
  reports back (simplest for a one-off), or the new cluster enrolls as an
  agent of its own, which needs enrollment tokens minted without a person
  present, and so an answer to who may mint them.
- Who launches a service, and with what authority, when the control plane is
  by principle not trusted with credentials **[open]**. This is the design
  question for the service interface.

### Three service agents, as clarified 2026-12-08 (vsoch) [none built]

1. **Topology agent.** A one-off run: start one instance of a cloud instance
   type, run hwloc on it, return what it found, remove the instance. It gets
   details about an instance type that the provider's catalogue does not
   give (sockets, NUMA, caches, core layout, devices). Its output is a
   description of hardware, which is what a descriptive subsystem is
   (section 5), so it would be the first source of subsystems that nobody
   wrote by hand. Smallest of the three: one instance, one command, one
   result, bounded cost.
2. **Shape provisioning.** Where the provider lets you choose the image and
   the "t-shirt size" of a VM (Oxide on premises; AWS and others), the same
   request can be met by fewer larger instances or more smaller ones. The
   research question is which, for a given job: it trades application
   performance (topology, memory per core, network between instances)
   against cost, time to start, and what is available. Testable on a cloud
   or on the Oxide cluster on premises, which is the more controlled of the
   two. Depends on knowing what each shape really is, which the topology
   agent provides.
3. **Cluster provisioning.** A service that decides a Kubernetes cluster is
   needed and creates it through the cloud's API, for work to be sent to
   (the ephemeral case of the Kubernetes backend, section 8a).

### What already exists outside this repository (vsoch, 2026-12-08)

Read from the public READMEs on 2026-12-08; not run or verified here.

- **converged-computing/cloud-topology.** The topology agent's results:
  a catalogue, quota snapshot and hwloc captures for Google Cloud and AWS
  (143 of 146 series in us-east-1), graphs at three levels, and one graph
  database of both clouds (1,899 Google and 5,716 AWS exact offers). Its
  `ingest` experiment takes a request for nodes of a shape, written as a
  Flux jobspec, matches it against both clouds and ranks the offers: by
  hourly price where known (AWS), otherwise by fit. A Google price feed and
  Spot offers are noted there as missing. So the topology agent is built;
  what is missing is its use from fluxq.
- **converged-computing/jobscript-harvester.** About 783,000 unique Slurm,
  PBS, LSF, Cobalt, OAR and Flux job scripts from 48,600 public
  repositories, with labels parsed from their directives. Its `shapes`
  experiment writes every script as a Flux jobspec resource tree, with keys
  from exact to totals-only, and reads what each script runs (launcher,
  program, modules). Its README notes the jobspecs have not been run through
  Flux.
- **converged-computing/manifest-harvester.** The same for Kubernetes
  workload manifests (Jobs, MPIJobs, MiniClusters, and others).

### Direction agreed 2026-12-08

Cloud *provisioning* is on hold. The aim now is **choosing a shape and a
cost**: given a job, which instance shape (and how many) should it run on,
and what would it cost, without creating anything.

Ideas for how these fit (Claude, 2026-12-08; not yet agreed):

1. *Does the corpus go through our matchers?* Run the harvested shapes
   through fluxq's engines (matchbox, foldmatch, Fluxion). The corpus has
   not met a real matcher; this says how much of real-world demand the
   system can express, and is a result in itself. No cloud, no cost.
2. *Offers as candidates.* Let `fluxq satisfy` rank cloud shapes beside
   enrolled sites: a site has a wait, an offer has a price and a start-up
   time. Selection only; nothing is dispatched to an offer. The catalogue
   and the matching exist in cloud-topology; fluxq would call it, as it
   calls a scheduler.
3. *Shape choice over the corpus.* For each harvested shape: which offers
   can hold it as written, what is cheapest, and what changes if the same
   totals are repacked onto fewer larger or more smaller instances. Whether
   repacking is allowed depends on the job (one coupled program versus
   independent tasks); the launcher each script uses is a proxy. No cloud
   cost.
4. *Oxide inverts the question.* On a cloud the sizes are given. On an
   Oxide rack we choose them: which few t-shirt sizes waste the least over
   the corpus's demand? Then run a small set of real applications on the
   rack to check that the predicted best shape is the one that runs best.

### The earlier paper, and what it leaves for this one (read 2026-12-08)

"One Size Fits Most: Matching a Million HPC and Kubernetes Requests"
(Sochat; ISC submission) is the paper this one follows. It already did, with
matchbox and foldmatch as software units outside any scheduler:

- 784,203 jobscript requests reduced to 35,160 shapes; 238 shapes cover 91%
  of batch and 97% of Kubernetes requests.
- Every shape matched and priced against 1,847 AWS and Google instance
  types (matchbox, 50 microseconds for a new request); the saving from
  dropping one constraint at a time.
- foldmatch against Fluxion on graphs up to 566,404 vertices: same answers,
  190x to 840x faster.
- Agents reading and placing requests, with their cost.

So "run the corpus through the matchers" and "price every shape" are done.
What that paper names as not done, and this one can take up:

1. *Inside a working scheduler.* Its stated next step is to put both
   matchers behind fluxq and submit real jobs. That is this repository.
2. *Capacity.* Its costs assume the cheapest instance type can be had.
   Quota is not capacity: a request can fail and must fall back.
3. *Unmeasured weights.* Its score takes 0.6 for running on hardware
   threads and 0.5 for multi-node over TCP as estimates, not measurements.
4. *Time.* It prices a request; it does not weigh price against waiting.
5. *Repacking.* It matches a request's per-node tree as written; it does not
   ask whether the same totals on fewer larger or more smaller instances
   would be cheaper or faster.

### Ideas discussed 2026-12-08 (not yet agreed; nothing built)

- **Cloud as a site whose agent holds the user's credentials** (vsoch).
  Register on-demand cloud capacity the way a cluster is registered: an
  agent on a machine the user controls, with the user's own cloud
  credentials, pulling from the control plane. Credentials stay in user
  space and never reach the scheduler, which is the existing trust model
  unchanged. The backend interface fits: resources are the offers it could
  create, submit creates instances and runs the work, cancel deletes them.
  `policy.json` would gain what a cloud needs bounded: price per hour,
  total spend, instance families.
- **An on-demand resource that can fail to arrive** (vsoch). Ask for
  instances; they come after a delay, or not at all within some time; the
  work must then return to the scheduler and go to its next choice. Too
  expensive to study for real, so simulate. The return path exists already
  (a site declines, the control plane re-offers).
- **Simulation.** Run the real control plane (queue, matchers, scorer,
  agent protocol) in virtual time against simulated sites: HPC queues with
  a wait, and on-demand offers with a price, a start-up delay and a
  probability of no capacity. Caveat to state in the paper: the corpus gives
  shapes and requested walltimes, not arrival times or real run times, so
  those must come from a model or from a trace such as the Parallel
  Workloads Archive.
- **Decision curves** (vsoch). How a job's placement changes as policy or
  waiting time changes. One knob makes this a curve: what an hour of
  waiting is worth. For each shape there is a queue wait above which paying
  for cloud wins; sweep it over the corpus.
- **A real packing study** (vsoch), on the Oxide rack or a cloud: the same
  application at the same total cores on different instance shapes,
  measuring cost and performance. It would also measure the two weights the
  earlier paper estimated. vsoch has not programmed Oxide before.

## 8b. Work that comes back, and the simulator [built 2026-12-08]

### "Not now" and handing work back [built, tested on real Flux]

Two things a site can say that are not a verdict on the job:

- *Not now*, when it is offered work: its queue is too deep
  (`decline_over_wait`), it is at its job limit (`over_limit`).
- *Returned*, after it took the work: the job never started. Either the
  agent's own limit passed (`return_after`: the agent cancels the job in the
  site's queue, and reports it returned only once the scheduler confirms it
  gone, so a job that started in the meantime is left to run), or the backend
  says so itself (an on-demand backend whose instances never came).

Protocol: update state `returned`, reason code `returned`, and
`protocol.NotNow(code)` naming the codes that mean "for the time being"
(declined, returned, over_limit, wait_too_long). Everything else (policy,
untrusted, unsupported) is a refusal and the site is struck off for that job
as before.

Control plane: a job keeps `NotBefore[cluster]` (when that cluster may be
offered it again; the site's suggestion, else 5 minutes, at most 24 hours)
and a count `Deferrals`. A deferred job goes to the next best site; when
every site that could run it has said not now, it waits and the first of
them is asked again when its time is up. Details that matter:

- Deferrals do not count against the three reschedules a job is allowed
  (those are for faults), but are bounded on their own (64) so two sites
  cannot pass a job between them for ever.
- Each offer is a new attempt (number = reschedules + deferrals + 1). An
  attempt a site *returned* was submitted there, so it spends one of the
  signature's attempts at that site (default 4); a *decline* does not.
- A job waiting on a not-now does not block the queue behind it, even under
  strict first come, first served. Otherwise one site saying "not now" to
  one job could stall every other job.
- Tested with a real Flux instance whose queue is stopped: the agent takes
  the job, removes it after its limit, Flux shows it cancelled, the control
  plane waits out the site's time and offers it again, and it runs.

### The simulator [built; first numbers run]

`fluxq simulate --scenario FILE` (`pkg/simulate`, `docs/simulate.md`). Real:
manager, queue, match engine, scorer, agent link, protocol messages, and
one real site agent per site (enrolled with a token, own key, own
`policy.json`, signature and policy checks, wait estimator, options). Made
up: the sites behind the agents, the work, and time.

- **Queue site.** One partition, whole nodes, first come first served with
  EASY backfill (or plain FCFS), other users' jobs arriving as a Poisson
  stream. Jobs end at their run time, not their limit.
- **On-demand site.** Per-job instance requests up to a quota; start-up
  delay (0.75 to 1.5 times the stated one); price per node-hour charged from
  instances up to job end; probability `capacity` that a request is met,
  and outage windows when none is; after `give_up_after` the job is returned.
- **Work.** Poisson arrivals, exponential run times, limit = run time x a
  factor; or a Standard Workload Format trace (real arrivals, run times and
  limits). The run time rides in the jobspec (`attributes.user.sim_runtime_s`).
- **Clock.** One heartbeat per step; jumps ahead when none of our jobs is
  anywhere. Agents and link exchange batches by function call (HTTPS and
  request signatures are not exercised; enrollment does use the API).
- **Repeatable.** Same scenario and seed give byte-identical output, across
  processes. Getting there found two real ordering bugs (jobs submitted at
  the same instant came back in map order; a ranking's recorded shuffle
  seed did not replay because the starting order was not fixed).
- Speed: 253 jobs, 13.6 simulated hours, two sites: 2.5 s.

State clearly in the paper: the simulator shows how fluxq behaves given
sites that behave as stated. It measures nothing about real performance,
real queues or real clouds, and the control plane is not told the price.

### First numbers from it [run 2026-12-08; simulation]

`examples/simulate/hpc-and-cloud.yaml` without its outage: a 64-node
cluster with other users' jobs, a cloud with a quota of 128 at 1.50 a
node-hour and 90 s start-up, about 253 of our jobs over 12 hours. Cloud
capacity swept, three seeds each (the range over seeds is given):

| chance a request is met | mean wait | median wait | handed back | ran on cloud | cost |
|---|---|---|---|---|---|
| 1.00 | 2.2 to 2.3 min | 2.3 to 2.4 min | 0 | 211 to 235 | 377 to 485 |
| 0.75 | 8 to 12 min | 2.5 to 2.6 min | 50 to 60 | 175 to 182 | 295 to 390 |
| 0.50 | 18 to 30 min | 3 to 12 min | 104 to 130 | 115 to 121 | 201 to 212 |
| 0.25 | 42 to 52 min | 19 to 25 min | 171 to 185 | 54 to 60 | 114 to 158 |
| 0.00 | 74 to 110 min | 43 to 72 min | 225 to 245 | 0 | 0 |

Every job completed in every run. Two things these show:

1. **The control plane does not learn across jobs.** With no capacity at
   all, 225 to 245 of about 253 jobs were still each sent to the cloud
   first, and each lost the ten minutes the site waits before giving up.
   "Not now" is remembered per job; the next job knows nothing of it. The
   site's reported wait stays near zero because the estimate is built from
   jobs that started, and a returned job never started. **[open]** The site
   should say something about itself, not only about the job. Candidates:
   count recent returns in its wait estimate; decline offers for a while
   after returns (a decider that backs off); or pause itself. All three are
   the site's decision and fit the existing functions.
2. **Without a price the choice is by wait alone**, so the cloud takes
   nearly everything whenever the cluster has any queue at all. With equal
   waits the default score's fit term picks whichever site has fewer spare
   nodes, which between a cluster and a cloud quota is arbitrary. This is
   the case for step 4 below.

### Price against waiting [built 2026-12-08; first curve run in simulation]

- A site may state what one of its nodes costs the user for an hour
  (`price_per_node_hour` in `agent.yaml`, `agent run --price`). It rides on
  the heartbeat like the wait estimate, is bounded by the link, and is
  shown by `fluxq satisfy`. Absent means "not said"; 0 is a price (time
  already granted). An allocation the agent holds counts as paid for.
- `fluxq serve --scorer cost --wait-value V` chooses by it. For each site
  that could run the job: price x nodes x the hours the job asks for, plus
  the site's estimated wait in hours x V. Least sum wins. V is the one
  knob: what an hour of starting sooner is worth, in the unit sites price
  in. A site that states no price is taken to cost nothing.
- The default scorer is unchanged and ignores price.

First decision curve **[run; simulation]**: the example scenario, cloud
capacity 1, no outage; the cluster free, the cloud at 1.50 a node-hour;
about 253 jobs; three seeds each.

| an hour of waiting is worth | ran on the cloud | mean wait | cost |
|---|---|---|---|
| 0 | 0% | 67 to 84 min | 0 |
| 0.5 | 62 to 64% | 21 to 35 min | 95 to 127 |
| 1 | 74 to 77% | 13 to 18 min | 167 to 203 |
| 2 | 82 to 86% | 7 to 9 min | 241 to 310 |
| 3 | 83 to 90% | 4.6 to 5.0 min | 260 to 365 |
| 5 | 87 to 92% | 3.3 to 3.7 min | 315 to 391 |
| 8 | 85 to 93% | 2.5 to 2.8 min | 346 to 441 |
| 20 | 84 to 92% | 2.2 to 2.4 min | 363 to 473 |
| 200 | 84 to 93% | 2.2 to 2.3 min | 377 to 485 |

The curve has a knee: between 0 and about 3 the mean wait falls from over
an hour to five minutes; past about 8 nothing changes, because every job
that would wait at all is already on the cloud (the rest start at once on
the cluster for nothing). Caveats to carry into the paper:

- The choice is made on the site's *estimate* of the wait, which for a
  queue site is first come first served on time limits and here over-states
  the wait (limits are three times run times, and the scheduler backfills).
  So at 0.5 more work goes to the cloud than a perfect estimate would send.
  Running the same sweep with `wait: windowed` on the cluster would show
  how much of the curve is the estimate's error. **[answered another way in
  8c: the control plane's own correction to the estimate moves the low end
  of the curve.]**
- One value for every job. Real jobs differ in what their time is worth.
- The job is costed at the hours it *asks for*, not what it will use.

### Plan agreed 2026-12-08 (vsoch: "I agree with your steps and order")

**Updated later the same day (vsoch):** real cloud runs are welcome "if you
write up the experiment carefully and do cost estimates"; and for scaling,
"we can bring up kubernetes with the flux operator and a minicluster to
make it easy". So step 5 is planned as managed Kubernetes plus the Flux
Operator on both clouds: `docs/experiments/packing.md` has the design, the
shapes (AWS c7i at 64 vCPUs, Google e2-standard at 32), what is measured,
and the cost (about $26 on AWS and $6.50 on Google at third-party prices
read that day, to be checked), and `hack/packing-trial.sh` runs one trial
**[written, not run]**. Step 3 changes with it: the first real cloud site
is a MiniCluster with the agent's tested Flux backend in its lead broker;
an agent that creates a MiniCluster per job and hands the job back when
nodes do not come is the later, new backend **[not built]**.

1. Merge the wait-aware PR. **[done]**
2. Simulator with on-demand sites and capacity failure, plus hand-back and
   retry. **[built, this section]**
3. A cloud-as-site backend: the agent on the user's machine with the user's
   credentials; resources are the offers it could create, submit creates
   instances and runs the work, cancel deletes them; `policy.json` bounds
   price, spend and instance families. Developed against the simulator.
4. Price reported by the site and a "value of an hour of waiting" knob in
   the scorer **[built, above; done before step 3, which waits on how a
   job is to be run on cloud instances]**; sweep it over the job-shape
   corpus for decision curves **[open: needs the corpus as a workload]**.
5. A real packing study: the same application at the same total cores on
   different instance shapes, measuring provisioning time, cost and a small
   performance signal. **Changed 2026-12-08 (vsoch):** on AWS, which is
   easier for vsoch than the Oxide rack, with a small Google Cloud arm
   (less funding there; e2 instance types suggested). Jobs kept short so
   that what is measured is mostly provisioning, and how one small
   performance measure moves with instance size. Having both clouds makes
   the study stronger.

## 8c. Trust: what a site did, against what it said [built 2026-12-08]

Asked for by vsoch, 2026-12-08: "we need to do an assessment of agent trust.
Does the agent correctly report what is true? Given that a cluster we think
can do work returns it, we should have some kind of moving window trust
score that will decrease, with an intelligent algorithm behind it." It is
also the answer to the open question in 8b (a cloud with no capacity was
still sent every job, because "not now" was remembered per job).

### What is kept [pkg/agentlink/trust.go]

Per site, the last 12 jobs it took (`--trust-window`), each with: started
or not (not = handed back, offer never answered, or lost with the agent);
for one not started, how long it was there; for one started, the wait the
site had estimated when it was offered and the wait it had. All times are
the control plane's clock. Declines are not counted (the job lost nothing),
nor are jobs that ran and failed. It is stored with the agent's record, so
it survives a restart with the SQLite store.

### How it is read

The question is the chance p that a job sent now starts. Model: a site is
delivering or it is not; while delivering it starts a share q of what it
takes.

- q: kept over kept-plus-broken in the window, leaving out the run of
  failures the window ends with, each outcome fading with a half-life
  (`--trust-half-life`, 30 min), starting from one kept promise.
- d, the chance the run of k failures at the end is an outage and not luck:
  prior 0.01 against (1-q)^k, with (1-q) never taken below 0.05. So at a
  site that otherwise delivers, one failure is probably luck (d = 0.17),
  two are probably not (0.80), three are an outage (0.99); at a site that
  fails half the time, six in a row are still mostly luck.
- An outage that has lasted T is expected to last about as long again (a
  heavy tail, the "Lindy" assumption): the chance it is over, a time D
  after it was last seen, is D / (T + D + half-life).
- p = q (1 - d (1 - chance it is over)).

Used two ways. The time a job should expect to lose there is L(1-p)/p,
where L is the mean time a broken job spent at the site: sending a job to a
site first is worth it only if its wait plus that is less than the wait
elsewhere (the job pays L once per failure before the success). And the
site's wait estimate is multiplied by a correction: the ratio of wait-had
to wait-said that three in four of its started jobs did not exceed. The sum
is the *expected wait*, and both scorers use it in place of the site's
estimate. `fluxq satisfy` shows WAIT (said), EXPECT and TRUST side by side.

Probing needs no mechanism of its own: p rises with time until one job is
worth risking; sending it restarts the clock, so one job at a time finds
out; a failure lengthens T and so the time to the next try; a success ends
the outage and drops its failures from the window (they said the site was
away, not what it is like when there).

### What did not work on the way (worth a paragraph in the paper)

1. *Sums that fade, no window.* A site with fifty recent successes needed
   hundreds of failures before the answer changed. Old good behaviour must
   not outvote new bad behaviour: hence a window counted in jobs.
2. *Making the memory longer with each failure in a row.* Cut hand-backs at
   zero capacity to 13 to 29, but after a two-hour outage the cloud stayed
   shut out for hours (mean wait 48 min in one seed against 6 to 9 with no
   record at all). A failure must lengthen the time to the next try in
   proportion to how long the outage has lasted, not without bound.
3. *Letting the successes before a run of failures fade during it.* The
   site came to look as if it had never failed, so every run was read as an
   outage. What the site was like is judged as of when the run began.
4. *One failure at a site with a clean record read as an outage for
   certain*, then dropped when the next job started: failures never
   accumulated, and a site failing half the time read as perfect between
   them. Hence the floor on how rarely any site is taken to fail.
5. *The mean ratio as the correction to wait estimates.* Small jobs
   backfill and wait a tenth of what was said; large jobs do not. The mean
   promised large jobs the small jobs' luck (expected 23 min, had 50 to
   75). Hence the three-in-four ratio, which errs towards the site's word.

Each was found by looking at single decisions in the simulator's per-job
output (`weighed`: what each site said, what was expected, its trust).

### Numbers [simulation, 2026-12-08; three seeds; ranges are min to max]

The scenario of 8b: a 64-node cluster shared with other users, a cloud at
1.50 per node-hour that gives up on a request after 10 minutes, about 253
jobs. The cluster alone cannot carry the load, so waits there are long.

Cloud capacity fixed for the whole run, default scorer:

| chance a request is met | handed back, no record | with record | mean wait, no record | with record |
|---|---|---|---|---|
| 1.00 | 0 | 0 | 2.2 to 2.3 min | 2.2 to 2.3 min |
| 0.75 | 50 to 60 | 50 to 60 | 8 to 12 min | 9 to 12 min |
| 0.50 | 104 to 130 | 101 to 130 | 18 to 30 min | 16 to 31 min |
| 0.25 | 171 to 185 | 83 to 94 | 42 to 52 min | 49 to 77 min |
| 0.00 | 225 to 245 | 24 to 28 | 74 to 110 min | 64 to 78 min |

Cloud at full capacity with a two-hour outage in the middle:

| | handed back | mean wait | 95% of jobs wait under |
|---|---|---|---|
| no record | 37 to 41 | 6.1 to 9.2 min | 31 to 64 min |
| record, window 12, half-life 30 min (the defaults) | 8 to 9 | 5.6 to 9.8 min | 35 to 54 min |
| window 4, half-life 30 min | 8 to 12 | 5.3 to 7.8 min | 28 to 50 min |
| window 12, half-life 10 min | 13 to 14 | 5.7 to 8.3 min | 26 to 44 min |
| window 4, half-life 2 h | 6 to 8 | 6.2 to 10.0 min | 47 to 56 min |

Reading:

- Where the record should matter it does: an outage costs 8 or 9 jobs ten
  minutes each instead of about 40, and a cloud that never delivers costs
  about 26 instead of nearly every job, with waits no worse.
- Where failures are random and the site is still the better choice (0.75,
  0.50), the record changes nothing, which is correct: a job that starts
  half the time and otherwise loses ten minutes still beats an hour's
  queue.
- At 0.25 the record halves the hand-backs and the mean wait is *worse*
  (49 to 77 min against 42 to 52). Sending work past the cloud lengthens
  the cluster's queue for everyone, and the rule decides for one job at a
  time. It is a real cost of a greedy rule on an overloaded system and
  should be reported as one.
- Settings matter little in the outage case. A shorter half-life tries
  again sooner and loses more jobs to it.
- The cluster's estimates in these runs: said 1.6 to 9.7 hours on average
  for the jobs that ran there, had 11 to 98 minutes. The simulator now
  prints this per site (SAID / WAS).

The price-against-waiting curve of 8b again (cloud at full capacity, so
only the correction to wait estimates is at work):

| an hour of waiting is worth | on the cloud, no record | with record | mean wait, no record | with record | cost, no record | with record |
|---|---|---|---|---|---|---|
| 0 | 0% | 0% | 67 to 84 min | 67 to 84 min | 0 | 0 |
| 0.5 | 62 to 64% | 38 to 41% | 21 to 35 min | 40 to 58 min | 95 to 127 | 37 to 46 |
| 1 | 74 to 76% | 62 to 69% | 13 to 18 min | 16 to 32 min | 167 to 203 | 97 to 152 |
| 3 | 83 to 89% | 83 to 89% | 4.6 to 5.0 min | 4.6 to 5.0 min | 259 to 365 | 259 to 365 |
| 8 and up | unchanged | | | | | |

This answers the caveat left open in 8b. The cluster's estimate over-states
its wait several times over, so at low values of waiting the uncorrected
rule paid for the cloud to avoid a wait that was not there. Corrected, less
work goes to the cloud, the bill falls by half or more, and the mean wait
rises. Judged by what the rule is trying to minimise (what was paid, plus
the waiting at its stated worth), the corrected runs come out roughly 10 to
15% lower at 0.5 and at 1, taking the midpoints of the ranges above; that
is an estimate from the table, not a per-job calculation. **[open: compute
it per job and report it properly.]** From 3 upward the cloud wins either
way and nothing changes.

### Held sites, and failing before the site says so [built 2026-12-09]

vsoch, on the first two limits as first written (a broken promise is known
only when the site gives up; a failed site is tried more often the worse
the alternative): "we should not be happy with those limits. a failing
cluster should not be sent those jobs in the first place." Both are now
handled in the control plane, and the tables above (three seeds, before
this change) are superseded by the one below.

- **Held.** If the chance a job starts, taking the run of failures at face
  value, is under `--trust-floor` (0.25), the site is not placeable: it is
  sent nothing, whatever there is to gain. One job at a time is tried, at
  a gap of half the time the site has been failing, never under 15 minutes
  or over an hour at the defaults. This replaces "tried more often when
  the alternative is worse" with a bound that does not depend on the
  alternative. A site that otherwise delivers is held after two failures
  running.
- **Overdue.** The link keeps, in memory, the jobs each site has taken and
  not started. One that has been there more than twice the longest start
  in the site's record (or twice the wait the site itself estimated for
  it, if longer), plus two heartbeats, counts as a failure at the end of
  the record while it stays unstarted. A site with a queue that said "an
  hour" is not late at ten minutes; a cloud that starts in two minutes is
  late at about five, half the time it takes to give up. Without the
  "or what it said" clause the queue site was held for waits it had
  itself announced, and every job went to the cloud (caught by the
  price-against-waiting test).

Ten seeds each, medians (min to max), default scorer:

| case | handed back, no record | with record | mean wait, no record | with record |
|---|---|---|---|---|
| two-hour outage | 36 (2 to 42) | 5 (2 to 8) | 5.9 min (1.7 to 9.3) | 6.4 min (1.7 to 10.8) |
| capacity 0 | 228 (154 to 245) | 14 (11 to 18) | 56 min (17 to 110) | 46 min (12 to 92) |
| capacity 0.25 | 171 (110 to 185) | 24 (11 to 39) | 33 min (10 to 52) | 47 min (12 to 69) |
| capacity 0.50 | 107 (62 to 130) | 41 (18 to 82) | 16 min (5 to 30) | 31 min (6 to 60) |
| capacity 0.75 | 47 (24 to 60) | 41 (23 to 49) | 6.2 min (2.8 to 12) | 7.8 min (3.7 to 24) |

Reading: a site that has stopped is now cut off after about five jobs
instead of every job (outage) and tried about once an hour while it stays
down (capacity 0: 14 jobs in 13 hours). The price is in the middle rows. A
cloud that starts half of what it takes is, in this scenario, still faster
on average than the overloaded cluster, and keeping work away from it
doubles the mean wait while removing two thirds of the hand-backs. That is
a choice about what "failing" means, and `--trust-floor` is where it is
made: at 0 no site is held and the middle rows go back towards the "no
record" column. Seed-to-seed spread is wide in this overloaded scenario;
three seeds were not enough to see any of this, which is why the earlier
table is not to be quoted.

### Inside the allocation: flux-secretary [not integrated; noted 2026-12-09]

vsoch: converged-computing/flux-secretary launches the job inside the
allocation and responds to failures; "we should not launch a job and have
it fail and that's it." From its README (read 2026-12-09, not run): a
Python tool, the workload's entrypoint; it asks Flux what it was given,
assembles the submit, monitors it, and retries the launch (4 attempts by
default) with a reason logged for each; exits with the job's return code;
runs under the Flux Operator with `launcher: true`; deterministic by
default with optional model backends.

Where it sits relative to what is built: fluxq decides *which site*, and
its record of a site is about whether work *starts* there. The secretary
is about whether a job that has its nodes *launches correctly* on them.
Today a job that starts and fails is reported failed and that is the end
(deliberately not held against the site). Three ways to join them, none
built:

1. The job's command is the secretary (`flux-secretary run -- app ...`).
   Works today with no change: the user signs that command. Right for the
   packing study.
2. The site's agent wraps every job in it: a site option, since it changes
   what runs at the site and the site must have it installed.
3. The control plane retries a failed job elsewhere when the failure was
   the site's and not the job's. That needs the secretary's reason to come
   back in the agent's report (the protocol's update carries only an exit
   code and a line of detail today), and a rule for which reasons count
   against a site's record.

### A failed job: the site says what next [built 2026-12-09, tested on real Flux]

vsoch: "a failed job to a dispatched cluster should have the local agent
decide to report to the control plane what to do next." Built as the third
of the three ways listed above, in its simplest form.

- The agent's failure report carries advice (`Update.Next`): `stop` (the
  job's own failure), `here` (the site's, and passing: run it here again)
  or `elsewhere` (the site's: take it away). `Agent.OnFailure` decides;
  the default reads the cause from the scheduler. With Flux the cause is
  the type of the exception that ended the job: none means the program
  exited, `exec` means something was lost under it, `alloc` that its
  resources could not be kept. One `exec` failure advises `here`; a second
  for the same signature, or `alloc`, advises `elsewhere`.
- The control plane treats `here` as a "not now" that expires at once (the
  job is offered again, the site included) and `elsewhere` as a refusal
  (the site is struck off for this job). Both are bounded by what already
  bounds replays: four starts per signature per site, and the limits on
  placing a job again.
- Test: a real Flux job ended with `flux job raise --type=exec` twice. The
  first time it runs at the site again; the second it is taken away. A
  job whose program exits 1 is failed and stays failed.
- Not built: an option in `agent.yaml` to choose the rule; a cause from
  Slurm or Kubernetes; flux-secretary's reason as the cause (it would be
  the better source, since it has already retried the launch inside the
  allocation); counting a site-caused failure in the site's record (today
  the job counted as kept when it started, and stays so).

**Changed the same day** (vsoch: "would we just retry locally? Do we really
need to send back to the control plane? The agentic thinking is going to
tend to be on clusters"): `here` no longer goes through the control plane.
The agent keeps the job it rendered while the work is live, and after a
failure that is the site's own it submits it again itself, as a new job in
the same attempt, spending one of the signature's starts at this site, and
reports a restart (`Update.Restart`, with the cause and the new job id).
The link lets that one report take the attempt from running back to
pending. Only when it cannot (the starts are used up) does the site advise
`elsewhere`. Every failure report now carries a structured cause. The rule
is: a remedy that is local is applied locally and reported; the control
plane is asked only when the answer is another site.

Open, and vsoch's to decide:

- *Running again with a longer time limit after a timeout.* The duration is
  part of what the user signed, and on a priced site it is money. Proposed:
  the user's signature may say how far the limit may be raised
  (for example `--extend-to 2h` at submit); within that, and within the
  site's own policy, the agent raises it and restarts locally; without it,
  a timeout stays `stop`, and the report carries the suggestion. Not built.
- *The agent wrapping the job in flux-secretary, installing it if absent.*
  Proposed as a site option (`launcher: flux-secretary`): the agent renders
  `flux-secretary run -- <the signed command>`, so what the user signed is
  still exactly what runs, and the secretary's reason becomes the cause.
  Installing software at a site is the site's decision, so installing is a
  second, explicit option, with a pinned version, default off. Not built.

Clarified the same day (vsoch): there is no reason to "try" a site that is
not there. That was never done: a site with no heartbeat is not placeable
and is sent nothing. What the record handles is the site that is there,
takes work, and does not get the capacity for it; "tried again" above
means exactly the back-off vsoch describes, which eases with time until
one job is sent to see whether capacity has come back.

And on the study (vsoch): one trial by hand is fine, but "for the real
study, the provision and then the study should be run automated with/by
using the control plane." So the study proper waits on a backend whose
agent provisions for a job it takes (scale the pool, start the MiniCluster,
run through flux-secretary, report the times of each phase, tear down, and
hand the job back if the nodes do not come), with each shape a site and
each trial a job submitted to fluxq. **[not built; to be written against
the real output of the hand-run trial]**

### Limits

- **A slow site and a stopped one look alike for a while.** An overdue job
  counts as a failure until it starts; a site that was merely slow is held
  until it does.
- **Holding is by one number.** The floor does not know what the
  alternative costs; in the overloaded scenario above, holding a
  half-working cloud is the wrong call for mean wait.
- **What is out at each site is not stored.** After a restart nothing is
  overdue until new work is sent.
- **One correction for every job size.** A correction per size class needs
  a longer record than twelve jobs.
- **It measures two promises only.** It does not check the resources a
  site reports, or its price. A site cannot raise its standing by what it
  says, but it can avoid lowering it by declining, which is not counted;
  a site that declines everything is already handled per job, not here.
- **One scenario family.** The constants (prior 0.01, floor
  0.05, three in four) were chosen by reasoning and looking at decisions,
  not fitted.
- Not built: a lower confidence bound or sampling in place of the point
  estimate; a per-user or per-queue record.

## 8d. The packing study: decisions before the first run [2026-12-09]

Plan and steps: `docs/experiments/packing.md`. Nothing has completed yet
(the one attempt was refused because the cluster did not exist).

- **Resolve, do not list** (vsoch): the plan carries no checklist for the
  person running it. Prices were checked against AWS's and Google's own
  published prices; all matched.
- **Problem size.** The Flux Operator example's 2 x 2 x 2 is a smoke test
  (2,432 atoms). The earlier performance study ran 64 x 64 x 32 on 3,072
  cores; the same load per rank on 32 ranks is about 16 x 8 x 8 to
  16 x 16 x 8. The first trial times 8, 16 and 32 in x and fixes one.
- **Images** (vsoch asked for newer ones): `lammps-reax:ubuntu2204` (TCP)
  and `lammps-reax:ubuntu2204-efa`, a matched pair from 2025, same LAMMPS
  commit, Flux in the image.
- **EFA is only sold in one size. Worth a paragraph.** None of the c7i
  shapes has EFA (only 48xlarge does). In the families that have it at
  several sizes, every size is the same price: hpc7a $7.20 an hour from 24
  to 192 cores, hpc7g $1.6832 from 16 to 64. So "the same cores on more,
  smaller instances at the same hourly price", which is the whole premise
  of packing on general-purpose instances, does not exist once the job
  needs the fast network: there, spreading out multiplies the price. A
  scheduler choosing shapes has two different problems depending on
  whether the job needs that network.
- **Design agreed with vsoch:** test on TCP first (most common, and
  comparable with Google). For the real experiment, the TCP packing ladder
  plus one EFA pair: same instances and node count, EFA image against TCP
  image. Candidate hpc6a.48xlarge ($2.88, us-east-2). vsoch's worry is
  capacity on these families; a trial whose nodes do not come is recorded
  as a result, with the cloud's reason where it gives one.
- **First completed trial** (c7i.16xlarge x 1, us-east-1, 2026-12-09;
  one sample): node Ready 44 s after the request, Flux answering at 97 s,
  node gone 130 s after scale-down. LAMMPS ReaxFF HNS on 32 ranks: 38 s,
  70 s, 135 s loop time at 8/16/32 x 8 x 8; the study uses 16 x 8 x 8.
  Billed time for a one-instance trial is about 7.5 minutes, not the 20
  assumed.
- **First multi-node trial** (c7i.xlarge x 16, one sample): nodes Ready
  at 80 s against 44 s for one instance, Flux at 179 s against 97 s; loop
  time 81 s against 70 s (+15%). All sixteen arrived within 34 s of each
  other: the cost of sixteen is not sixteen waits. **But the group spread
  over two zones (8 and 8)**, which a managed node group does unless told
  otherwise, so that +15% is not yet a packing number. Groups are now
  pinned to one zone. Worth saying in the paper: the default behaviour of
  the cloud changed the experiment without any error or notice, and only
  the node records kept by the script showed it.
- **AWS arm run, 25 trials, all completed** (c7i, 64 vCPUs as 1/2/4/8/16
  instances, one zone, five each). Median seconds to Flux answering: 104,
  106, 111, 117, 126; the sixteen-instance shape has a tail (one at 168).
  LAMMPS loop time medians 71.5, 71.8, 69.3, 71.5, 73.0 s: **no slowdown
  from spreading out**, against my expectation. Communication rises from
  5% to 6-8% but the pair computation gets faster on smaller instances
  (47 s to 41 s), which cancels it. Capacity never short; flux-secretary
  one attempt in all 75 runs. Billed time 466 s to 521 s: the whole price
  of sixteen small instances over one large one was 12% more billed time,
  all of it start-up. Cost $9.55. For the simulator: start-up of an
  on-demand site is about 105 s plus about 1.4 s per extra instance with a
  tail at many instances, capacity 1, and about 130 s of paid time after
  the job to let the nodes go, which the simulator does not charge today.
  The one two-zone trial (80-81 s) was slower than any one-zone trial of
  the same shape (72-77 s): placement mattered more than instance count.
- **Same ladder at half the problem size** (155,648 atoms, 25 trials, all
  completed, $7.73): loop time medians 37.4, 38.2, 39.4, 43.5, 44.5 s for
  1/2/4/8/16 instances: +19% at sixteen. The cost is in charge
  equilibration (`fix qeq/reax`, an iterative solver that communicates
  every iteration; LAMMPS reports it under Modify, not Comm): 9.9 s to
  18.1 s. At the larger size it also grew (19.8 to 26.2 s) but a faster
  pair computation on smaller instances hid it. So whether packing costs
  run time depends on atoms per rank, and a scheduler that knows only
  "LAMMPS, 32 ranks" cannot tell which case it has. Figure:
  `docs/experiments/packing-aws.png` (`hack/packing-plot.py`). Start-up
  over all 50 trials: 107, 106, 111, 116, 134 s.
- **flux-secretary works with no token** against Flux 0.61.2: mode
  `deterministic`, it read the resources from Flux, chose
  `flux submit -N 1 -n 32` ("one rank per core"), one attempt each. Its
  last line is the whole transcript as JSON (status, rc, attempts, reason),
  which is what a site agent would read to decide what happens next. Its
  retry has not been seen yet, because nothing failed.
- **Two failures before that were ours, and both cost money for nothing**:
  no operator installed; a script asking Flux from outside the instance and
  waiting 15 minutes. The fix in both cases was to check before paying
  (a server-side dry run) and to give up sooner with the evidence kept.
  The same holds for the provisioning backend: check what can be checked
  before asking the cloud for anything.

## 10. Limitations, as of now

- Three backends (Flux, Kubernetes for single-pod jobs, Slurm not yet run on a
  real cluster). One user (the owner key) per control plane.
- The control plane's record of a site (section 8c) learns of a broken
  promise only when the site gives up, covers two promises (a job taken
  starts; the wait is as said), and decides for one job at a time.
- Agent clusters carry containment only; no software or other descriptive
  subsystems.
- The wait estimate is per site, not per queue, and as stale as the last pull.
- A lost control-plane database loses the queue.
- The base image follows a rolling flux-core tag (`bookworm`); flux-sched is
  pinned.
- Moving the control plane's address is manual at each site.

## Decision log

| date | decision | why |
|---|---|---|
| 2026-12 | Sites pull; the control plane never connects in | sites allow outbound only, and will not have credentials held for them |
| 2026-12 | Jobs are signed by the user and checked at the site | the control plane need not be trusted with the site |
| 2026-12 | Shared sites are satisfy-only; allocations are reserved | we cannot see other users' work in a shared queue |
| 2026-12 | Trust by key pin, not address or CA | restart and move without re-enrolling |
| 2026-12 | Tests use real Flux instances, never a stand-in | a fake scheduler tests the fake |
| 2026-12-08 | Pause is the site's decision, made at the site | the site owns its state |
| 2026-12-08 | Do not control a site's queue; choose where to submit by reported wait | we cannot hold a place in a queue we do not run |
| 2026-12-08 | The site computes its own wait estimate; first come first served on time limits | only the site sees every user's jobs; a conservative, scheduler-independent estimate before a clever one |
| 2026-12-08 | Backends drive the scheduler's executable as a subprocess; no SDKs for now | one static binary on any login node |
| 2026-12-08 | A site agent that reasons calls functions we provide; service agents are a separate thing | keep the site's decisions and the control plane's services apart |
| 2026-12-08 | Policy is the first thing an offer meets; a decider comes after and can only say "not now" | reject cheaply; reasoning may narrow what a site does, never widen it |
| 2026-12-08 | Slurm backend is built against canned output until a real cluster is available | no Slurm in development or CI yet; marked untested in the code |
| 2026-12-08 | A Kubernetes site refuses a job of several nodes or tasks | on HPC that is one parallel program; as pods it would silently become independent copies |
| 2026-12-08 | How an agent runs is an options file beside its key, separate from policy | choices are written down at the site; options can never widen policy |
| 2026-12-08 | Descriptive subsystems will be reported by the site's agent | same authority as its resources; deferred until after hardening |
| 2026-12-08 | The control plane should rebuild job state from what sites report | sites already hold signed work; same idea as re-reporting resources |
| 2026-12-08 | "Not now" from a site is retried after the time it gives; only a refusal strikes the site off | a full queue or a cloud without capacity says nothing against the job |
| 2026-12-08 | A site may hand back work it took that has not started (`return_after`, or the backend itself) | capacity that never arrives must not hold a job for ever; the work returns to the scheduler |
| 2026-12-08 | A job waiting on a not-now does not block the queue behind it | one site's "not now" to one job must not stall every other |
| 2026-12-08 | Experiments at scale run in a simulator that uses the real control plane and agents; it is never used as a test | repeatable and free, without testing against a stand-in |
| 2026-12-08 | The packing study runs on AWS with a small Google Cloud arm, not Oxide first | vsoch's access and funding; two clouds strengthen it |
| 2026-12-08 | Price is the site's statement, like its wait; one number weighs it against waiting | the site knows what it charges; the owner knows what their time is worth |
| 2026-12-08 | The control plane keeps its own record of each site and ranks on that, not on the site's word | a site can be wrong without lying; only outcomes we see ourselves cannot be talked up |
| 2026-12-08 | The record is a short window of jobs, and a run of failures is read as one outage whose expected length grows with its age | old good behaviour must not outvote new bad; tries at a failed site thin out without it ever being shut out for good |
| 2026-12-08 | A decline is not held against a site; a job that ran and failed is not either | declining loses the job no time; a failing job is the job's business |
| 2026-12-08 | Wait estimates are corrected by the ratio three jobs in four did not exceed, not the mean | one number serves every job size, and small jobs' luck must not be promised to large ones |
| 2026-12-08 | The packing study runs as managed Kubernetes with the Flux Operator, pools scaled from zero per trial | vsoch's suggestion; one tested path (a MiniCluster is a Flux instance) on both clouds |
| 2026-12-09 | A site whose chance of starting a job is under a floor is held, and tried one job at a time at bounded gaps | vsoch: a failing cluster should not be sent work in the first place; the bound must not depend on how bad the alternative is |
| 2026-12-09 | A job a site has not started for twice its usual start, or twice its own estimate, counts as a failure while unstarted | a site must not have to admit to failing to be seen to |
| 2026-12-09 | When a job fails the site advises stop, here or elsewhere, and the control plane acts on it within its existing limits | only the site can tell a bad program from a node lost under it |
| 2026-12-09 | The packing study proper is driven through the control plane: each shape a site, each trial a job, the agent provisioning | vsoch; a study of the control plane should not be run around it |
| 2026-12-09 | A remedy that is local is applied at the site and reported; the control plane is asked only when the answer is another site | vsoch: the reasoning is at the cluster; a round trip to re-place a job on the same site adds nothing |
