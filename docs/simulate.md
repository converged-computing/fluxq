# Simulating a fleet

`fluxq simulate` runs the real control plane and real site agents against
sites that are made up, on a clock that is moved by hand. A day of work
through several sites takes a few seconds, costs nothing, and comes out the
same every time for the same seed. It is for experiments that are too slow,
too expensive or too hard to repeat on real machines: what happens to jobs
when a cloud has no capacity, how placement changes with a site's queue, how
long work waits under one policy or another.

It needs no server, no scheduler and no network:

```console
$ fluxq simulate --scenario examples/simulate/hpc-and-cloud.yaml
SIMULATION (seed 1): real control plane and agents, made-up sites and work

253 jobs over 13h5m0s of simulated time: 253 completed, 0 failed, 0 unfinished
wait (arrival to start):   mean 16m40s   median 2m49s   95% under 1h16m51s   longest 2h43m45s
turnaround (to finish):    mean 35m33s   median 24m42s   95% under 1h43m33s
a site said "not now" 57 times; 57 of those were work handed back unstarted
cost of our work: 317.93

SITE   KIND       TOOK  RAN  HANDED BACK  MEDIAN WAIT  SAID / WAS        NODE-HOURS  COST    OTHERS' JOBS
hpc    queue      112   112  0            22m30s       4h2m25s / 28m12s  117.3       0.00    149
cloud  on-demand  198   141  57           2m29s        1m55s / 1m43s     212.0       317.93  0
SAID / WAS: the mean wait the site estimated for the jobs that ran there, and the mean they had
```

## What is real and what is not

Real, and the same code that runs in production:

- the manager and its queue, the match engine (`--matcher` and
  `--feasibility`, as for `fluxq serve`) and the scorer;
- the agent link and every message of the protocol between it and the sites;
- one site agent per site, enrolled with a single-use token, with its own
  key, its own `policy.json`, its signature and policy checks on every offer,
  its wait estimator and its options (`wait`, `decline_over_wait`,
  `return_after`);
- the control plane's record of each site (its trust, and its correction to
  the site's wait estimates), made from what the agents report;
- every job: it is a Flux jobspec, signed, submitted, matched, offered,
  checked by the site, accepted, reported on and finished.

Made up:

- **the sites behind the agents.** Each is a backend like the ones for Flux,
  Slurm and Kubernetes, and the agent cannot tell the difference; but how
  long a job waits and runs there is computed, not run.
- **the work.** When jobs arrive, how big they are and how long they take
  is drawn at random, or read from a trace.
- **time.** The clock moves one heartbeat at a time, and jumps over
  stretches where none of our jobs is anywhere.

Not exercised: the HTTPS transport and its request signatures. In a
simulation an agent and the control plane exchange their batches by function
call. (Enrollment does go over the API, on the loopback, once per site.)

A simulation is an instrument for experiments. It is not a test of fluxq
against a scheduler, and nothing in it is used that way: the test suites run
real Flux instances and a real Kubernetes cluster.

## The two kinds of site

**`queue`** is a cluster with a batch queue that other people use too. Their
jobs arrive on their own (`background`), and ours wait behind and among
them. The scheduler is first come, first served with EASY backfill: a later
job may start early when that does not delay the job at the head of the
queue, judged by time limits. (`scheduler: fcfs` turns backfill off.) Jobs
end when they are done, not at their limit, which is why a queue moves
faster than its limits suggest and why the agent's plain estimate of the
wait is pessimistic.

**`on-demand`** is capacity that does not exist until a job asks for it: a
cloud. Nobody else's jobs are in the way. A job's instances are requested
when it is submitted, or when the account's quota (`nodes`) has room; they
come up together after about `startup`, and are charged from then until the
job ends. Or they do not come. With probability `1 - capacity`, and always
during an `outage`, a request is never met; the site waits `give_up_after`,
cleans up, and hands the job back to the control plane, having cost nothing.
The control plane then places the job again: at the next best site, or back
here once the time the site asked for (`retry_after`) is up.

## A scenario file

Every key is shown. A key the simulator does not know is an error.

```yaml
seed: 1            # the same seed gives the same result, to the byte
duration: 12h      # work arrives for this long ...
drain: 168h        # ... and the run may go on this much longer to finish it (default 7 days)
tick: 30s          # the agents' heartbeat interval, and the step of the clock (default 30s)
scorer: default    # how sites are chosen, as `fluxq serve --scorer`: default | cost
wait_value_per_hour: 0   # with scorer: cost, what an hour of starting sooner is worth (its --wait-value)
trust: on          # the control plane keeps a record of what each site did and ranks on it (default on)
trust_half_life: 30m     # how fast an outcome in that record stops counting (--trust-half-life)
trust_window: 12         # how many of a site's last jobs the record holds (--trust-window)
trust_floor: 0.25        # a site less likely than this to start a job is held (--trust-floor); -1 never holds

sites:
  - name: hpc
    kind: queue
    nodes: 64
    cores_per_node: 32
    price_per_node_hour: 0     # what our work is charged here; above 0, the agent tells the control plane
    scheduler: easy            # easy (default) | fcfs
    background:                # other users' jobs; leave out for an empty cluster
      every: 5m                # mean time between arrivals
      nodes: [1, 2, 4, 8, 16]  # node counts, picked evenly
      runtime: 45m             # mean run time
      limit_factor: 3          # time limit asked = run time x this (default 2)
    # The agent's options, as in its agent.yaml (docs/agent.md):
    wait: fcfs                 # fcfs (default) | windowed
    decline_over_wait: 0s
    return_after: 0s

  - name: cloud
    kind: on-demand
    nodes: 128                 # the quota
    cores_per_node: 32
    price_per_node_hour: 1.50
    startup: 90s               # how long instances usually take to come up
    capacity: 0.75             # chance a request for instances is met (default 1)
    give_up_after: 10m         # how long the site waits for them (default 10m)
    retry_after: 0s            # what the site suggests before it is asked again (default: 5m, the control plane's own)
    outages:                   # stretches of the run when no request is met
      - {from: 5h, to: 7h}
    wait: windowed

workload:
  every: 3m                    # our jobs: drawn like a site's background
  nodes: [1, 2, 4, 8]
  runtime: 20m
  limit_factor: 2
  cores_per_node: 32           # what each job asks for on each node (default 1)
  count: 0                     # stop after this many jobs (0: all that arrive in duration)
  max_attempts: 0              # times one signature may start a job at one site (0: fluxq's default, 4)
```

Arrivals are a Poisson process, run times are exponential around the mean
(between half a minute and ten times the mean), and the limit a job asks for
is its run time multiplied by `limit_factor` and rounded up to a minute.

### Work from a trace

Instead of drawing the work at random it can be read from a trace in the
Standard Workload Format of the
[Parallel Workloads Archive](https://www.cs.huji.ac.il/labs/parallel/workload/),
which records when real jobs arrived, how long they ran and what limit they
asked for:

```yaml
workload:
  swf: traces/site.swf         # relative to the scenario file
  swf_cores_per_node: 32       # the trace counts processors; this many make a node (default 1)
  cores_per_node: 32
  count: 5000
```

Jobs that never ran in the trace are left out, and arrival times are taken
from the first job kept.

## What comes out

The summary is printed. `--out DIR` also writes:

- `summary.json`: the same numbers, and one entry per site. A site's entry
  has `said_wait_s` and `held_s` (the mean wait the site estimated for the
  jobs that ran there, and the mean they had; SAID / WAS in the table) and
  its `standing`, the control plane's record of it when the run ended.
- `jobs.jsonl`: one line per job, with when it arrived, what it asked for,
  where it ran, how long it waited from arrival to start, what it cost, how
  many times a site said "not now", and every time a site took it (`tried`)
  with how that ended: `ran`, `returned`, `cancelled`. `weighed` is how the
  sites stood when the job was last placed, best first: what each said its
  wait was, what the control plane expected instead, and its trust.

`--json` prints all of it to standard output instead. Times are seconds from
the start of the run. `--seed N` overrides the scenario's seed, to repeat a
scenario over several:

```sh
for seed in 1 2 3 4 5; do
  fluxq simulate --scenario s.yaml --seed $seed --out results/seed-$seed
done
```

## What it cannot tell you

- **How long a real job runs.** A simulated job runs for as long as the
  workload says (it is carried in the jobspec as `attributes.user.sim_runtime_s`,
  where only a simulated site looks). Nothing here measures performance: the
  same job takes the same time on every site.
- **What a real site's queue does.** The queue model is one scheduler with
  one partition and whole nodes. Priorities, fair share, reservations and
  partitions are not modelled.
- **What a real cloud does.** Capacity is a probability and a list of
  outages that the scenario states. It is not a model of any provider.
- **What a job is worth.** With `scorer: cost` a site's price is weighed
  against its wait by one number, what an hour of starting sooner is worth,
  the same for every job. Real work has deadlines and budgets that differ
  from job to job.

What it does tell you is how fluxq itself behaves, given sites and work that
behave as the scenario says.
