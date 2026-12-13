# The packing study: one job, the same cores, different instance sizes

**Status: the AWS arm has been run twice (2026-12-09), at two problem
sizes: 50 trials, all completed. The Google arm has been run once
on e2-standard (2026-12-10, one size, 25 trials) and twice on c2d-standard
(2026-12-10, two sizes, 50 trials); all completed.** Results are under
"AWS results", "Google results" and "Google c2d results", and the three
are compared under "The three families together". The EFA arm ("AWS with
EFA") is written but not yet run.

## What is here

Everything for this experiment is in this directory, and every command
below is run from it (`cd experiments/packing`).

| file | what |
|---|---|
| `README.md` | this: design, how to run, results as they came in |
| `summary.md` | the one-page account |
| `study.sh` | every shape, several times; calls `trial.sh` |
| `trial.sh` | one trial, one JSON file |
| `gke.sh` | the Google cluster, up and down |
| `run-google.sh` | the c2d passes and the cluster's deletion, in one go |
| `eks-packing.yaml` | the AWS cluster |
| `minicluster-c7i-16xlarge.yaml` | the MiniCluster the others are made from |
| `summary.py`, `plot.py`, `plot-gcp.py`, `compare.py` | the tables and the figures |
| `hpc7a.sh`, `eks-hpc7a.yaml`, `minicluster-hpc7a.yaml` | the EFA arm on AWS hpc7a: cluster and MiniCluster |
| `trust-replay/` | the hpc7a attempts replayed through the trust record of `pkg/agentlink` |
| `run-hpc7a-both.sh`, `hpc7a-summary.py`, `plot-hpc7a.py` | the EFA arm on two images: one pass over the trials still owed, its tables, its figure |
| `docker/Dockerfile.efa` | a new EFA image (Ubuntu 24.04, flux-core 0.92.0, the current EFA installer and its Open MPI 4), pushed as `lammps-reax:ubuntu2404-efa` |
| `results/` | one directory per run, per shape: each trial's JSON and logs |

## The question

A job that needs 64 cores can be given one 64-core instance or sixteen
4-core ones. Within one instance family the hourly price is the same either
way. What differs is everything the price list does not say:

1. **How long until the job can start.** Sixteen instances have to arrive,
   not one, and the job waits for the last of them.
2. **How often it cannot start at all.** A request for many small instances
   and a request for one large one fail differently.
3. **How fast the job runs.** More instances means more of the job's
   communication crosses the network instead of staying in one machine.
4. **What it costs in the end.** The same price per hour for a different
   number of hours, including the hours spent waiting for nodes.

fluxq's simulator needs these as numbers (an on-demand site's `startup`,
`capacity` and `price_per_node_hour`), and today they are invented. This
study measures them, small, on two clouds.

## Design

One application, one problem size, the same number of MPI ranks on every
shape. A shape is an instance size and the number of instances that adds up
to the same total.

**AWS, c7i family, us-east-1, 64 vCPUs (32 physical cores) per shape**

| shape | instances | vCPUs each | ranks per node | price per instance-hour | price per hour for the shape |
|---|---|---|---|---|---|
| c7i.16xlarge | 1 | 64 | 32 | $2.8560 | $2.856 |
| c7i.8xlarge | 2 | 32 | 16 | $1.4280 | $2.856 |
| c7i.4xlarge | 4 | 16 | 8 | $0.7140 | $2.856 |
| c7i.2xlarge | 8 | 8 | 4 | $0.3570 | $2.856 |
| c7i.xlarge | 16 | 4 | 2 | $0.1785 | $2.856 |

**Google Cloud, e2-standard, us-central1, 32 vCPUs (16 physical cores) per shape**

| shape | instances | vCPUs each | ranks per node | price per instance-hour | price per hour for the shape |
|---|---|---|---|---|---|
| e2-standard-32 | 1 | 32 | 16 | $1.0722 | $1.072 |
| e2-standard-16 | 2 | 16 | 8 | $0.5361 | $1.072 |
| e2-standard-8 | 4 | 8 | 4 | $0.2680 | $1.072 |
| e2-standard-4 | 8 | 4 | 2 | $0.1340 | $1.072 |
| e2-standard-2 | 16 | 2 | 1 | $0.0670 | $1.072 |

Choices, and why:

- **Ranks are physical cores, not vCPUs.** A vCPU on both families is a
  hyperthread. One rank per physical core is how the application would be
  run on purpose, and it leaves half of each node's vCPUs unrequested, so
  what Kubernetes reserves for itself on a small node (a larger share than
  on a big one) never changes the rank count. Each pod asks for half its
  node's vCPUs.
- **There is no EFA, on any shape.** In the c7i family only `c7i.48xlarge`
  and `c7i.metal-48xl` support it (AWS's EFA instance list, read
  2026-12-09), and the cluster file does not ask for it or for a placement
  group. MPI between nodes goes over TCP on the ordinary interface. So the
  run-time column measures what packing costs on general-purpose
  instances, not what it costs on a network built for MPI; the provisioning
  columns do not depend on it.
- **The first runs are TCP only.** It is what most cloud users have, and
  it is the only thing that can be compared with Google's e2.
- **For the real experiment, an EFA arm beside it, and it cannot be a
  constant-price ladder.** AWS's own prices (2026-12-09): `hpc7a` is $7.20
  an hour at every size from 12xlarge (24 cores) to 96xlarge (192 cores),
  and `hpc7g` is $1.6832 at every size from 4xlarge to 16xlarge. A smaller
  size is the same machine with cores switched off at the same price, so
  with EFA the same cores on more instances cost in proportion to the
  number of instances. That is a finding for the paper before anything is
  run. The arm is planned under "AWS with EFA".
- **Capacity is the worry on the HPC families**, more than on c7i. A trial
  whose nodes do not come is a result, recorded as `no_capacity` with how
  many came and, where the cloud says, why (the `WHY` setting of the
  script).
- **The Google arm is half the size** because e2 stops at 32 vCPUs. The two
  arms are not compared with each other: different processors, and e2 is
  whatever processor Google has free that day. Each arm is a trend across
  its own shapes. Whether the two trends agree is the finding.
- **e2 does not promise a processor.** The script records what each node
  actually was (`lscpu`, and the node's labels). If the same shape gives
  different processors on different days, that is itself a result: it is
  the cloud's version of a site whose word is not quite what happens.
- **Jobs are short** (a minute or two), so a trial is mostly provisioning,
  and money goes to repetitions, not run time.
- **Repetitions:** five per shape on AWS, three on Google. Shapes are run
  in a shuffled order within each repetition, so that time of day is not
  confounded with shape.

### How a trial runs

Both clouds as managed Kubernetes (EKS, GKE) with the Flux Operator, as you
suggested. One cluster per cloud, created once, with one node pool per shape
at size zero and one small node for the operator. A trial then is:

1. Scale one pool from 0 to its node count. **Clock starts.**
2. Wait until every node is Ready. *(nodes ready)*
3. Apply a MiniCluster of that many pods, one per node. Wait until every pod
   is Ready *(pods ready)* and every broker is up *(Flux ready)*.
4. Run the application three times. *(run times)* The command is run
   through flux-secretary (`flux-secretary run -- <application>`), so that a
   launch that fails is retried inside the allocation and the reason is in
   the log, instead of the trial simply failing. Its attempts and reasons
   are kept with the run's output; a shape that needs more attempts is a
   result.
5. Delete the MiniCluster and scale the pool to 0. Wait until the nodes are
   gone. **Billing stops.**

If the nodes have not all arrived in 15 minutes the trial is recorded as
`no_capacity`, with how many did arrive, and torn down. That is the real
version of what the simulator calls a hand-back.

`trial.sh` does one trial and writes one JSON file. It takes
the two cloud commands (scale up, scale down) as settings, so the same
script serves both clouds, and it scales down on every exit path.

Scaling a pool that already exists, instead of creating one per trial,
keeps the time the cloud spends setting up a node group out of the
measurement. Container image pull is in it (each trial's nodes are new);
the image is the same for every shape, so it shifts every shape equally.

### What is measured

| measure | from | answers |
|---|---|---|
| nodes ready | scale request to last node Ready | question 1 |
| per-node arrival | each node's creation and Ready times | is it the last node that costs, or all of them |
| pods ready, Flux ready | the same clock | what the MiniCluster adds on top |
| outcome | completed, or no capacity and how many nodes came | question 2 |
| run time, three runs | wall time of `flux run`; the application's own timing from its output | question 3 |
| billed time | scale request to nodes gone | question 4 |
| what the nodes were | instance type, zone, processor | whether we got what we asked for |

### The application

LAMMPS with the ReaxFF HNS input, in the images converged-computing built
for its cloud performance study (read from the registry on 2026-12-09):

| | image | built | MPI |
|---|---|---|---|
| TCP | `ghcr.io/converged-computing/lammps-reax:ubuntu2204` | 2025-05-05 | Open MPI 4.1.2 |
| EFA | `ghcr.io/converged-computing/lammps-reax:ubuntu2204-efa` | 2025-06-06 | the EFA installer's Open MPI |

Both are amd64, the same LAMMPS commit, Flux 0.61.2 in the image, and the
working directory `/opt/lammps/examples/reaxff/HNS`. The command is
`lmp -v x X -v y Y -v z Z -in in.reaxff.hns -nocite`. The only ARM build I
found there is `metric-lammps-cpu:hpc7g`, from 2024-07.

That study ran 64 x 64 x 32 on 3,072 cores, about 43 cells per rank. The
same load on 32 ranks is about 1,400 cells, between 16 x 8 x 8 and
16 x 16 x 8.

The Flux Operator example's size, 2 x 2 x 2, is a smoke test and is not used: the input
has 304 atoms per cell and runs 100 steps, so that is 2,432 atoms, 76 per
rank on 32 ranks, and it ends in about a second. The aim is a run of one to
two minutes on 32 cores with enough atoms per rank that the network between
nodes matters. My estimate is that this is between 8 x 8 x 8 (155,648
atoms) and 32 x 8 x 8 (622,592 atoms), but it is an estimate: I have no
LAMMPS here to time. The first trial therefore runs 8, 16 and 32 in x once
each, and the size that lands in one to two minutes is fixed for every
shape.

flux-secretary is not in these images. The MiniCluster installs it from PyPI
when each pod starts (`flux python -m pip install --user flux-secretary`),
which is inside the measured pods-ready time and the same for every shape.

## First trial: c7i.16xlarge, one instance, 2026-12-09

Three attempts. The first two found faults in the setup, not in the cloud:
the Flux Operator was not installed (the script now checks before it
scales anything), and the script asked Flux from a shell that was not
pointed at the broker (it now finds the socket). The third completed.

| measure | seconds from the request |
|---|---|
| node Ready | 44.4 (49.8 and 50.0 on the two earlier attempts) |
| pod Ready, image pulled, flux-secretary installed | 94.1 |
| Flux answering | 97.0 |
| scale-down asked, after the runs | 356.9 |
| node gone | 486.1 |

So a node costs about 45 seconds to get, the MiniCluster 50 more, and
letting go about 130. The processor was an Intel Xeon Platinum 8488C, 64
vCPUs, 2 threads per core, in us-east-1a.

The application, 32 ranks, through flux-secretary (which needed no token:
it ran in its `deterministic` mode, chose `flux submit -N 1 -n 32` from
what Flux reported, and succeeded on the first attempt each time):

| size | atoms | LAMMPS loop time | job run time |
|---|---|---|---|
| 8 x 8 x 8 | 155,648 | 38.3 s | 41.1 s |
| 16 x 8 x 8 | 311,296 | 70.4 s | 73.8 s |
| 32 x 8 x 8 | 622,592 | 135.1 s | 139.8 s |

**The size for the study is 16 x 8 x 8**: 70 seconds on one node, 9,728
atoms per rank, 519 MB per rank (16.6 GB in all, against 8 GB on each
c7i.xlarge with 2 ranks: it fits). On one node communication is 5% of the
loop; that share is the number to watch as the shapes get smaller.

Cost of the three attempts: about $1.40, of which $0.90 was the second
attempt waiting 15 minutes for brokers (that wait is now 3 minutes).

## Second trial: c7i.xlarge, sixteen instances, 2026-12-09

Completed at the first attempt; the first time anything here ran on more
than one node. One sample of each shape, so differences are indications.

| measure | 1 x c7i.16xlarge | 16 x c7i.xlarge |
|---|---|---|
| nodes Ready | 44 s | 80 s |
| pods Ready | 94 s | 176 s |
| Flux answering | 97 s | 179 s |
| LAMMPS loop time, 16 x 8 x 8, 32 ranks | 70.4 s | 80.5, 81.4, 81.4 s |
| communication share of the loop | 5.0% | 6.0% |
| node gone after scale-down | 129 s | 138 s |

All sixteen instances were created within 9 seconds of each other and
became Ready within 34 seconds of each other; one pod landed on each.
flux-secretary chose `flux submit -N 16 -n 32` and succeeded first time on
all three runs. The three runs agree to about 1%.

**The instances came up in two zones, 8 in us-east-1a and 8 in
us-east-1d.** A one-instance shape cannot cross zones, so as it stands the
run-time difference mixes "more nodes" with "two zones". The cluster file
now keeps every shape in us-east-1a; the node groups have to be made again
for that (below), and this trial is kept as the two-zone sample.

## AWS results: five shapes, five repetitions, 2026-12-09

25 trials over 3.2 hours, one at a time, shapes in a new random order each
repetition, every node in us-east-1a, every lead node an Intel Xeon
Platinum 8488C. All 25 completed. No request was short of capacity, and
flux-secretary succeeded at its first attempt in all 75 runs. Trials cost
$9.55. `python3 summary.py results/aws` prints all of this.

Seconds from the request, median of five trials [lowest to highest]:

| shape | instances | nodes Ready | Flux answering | let go (scale-down to gone) | billed |
|---|---|---|---|---|---|
| c7i.16xlarge | 1 | 50 [47-56] | 104 [102-112] | 129 [124-136] | 466 [444-481] |
| c7i.8xlarge | 2 | 50 [46-52] | 106 [103-108] | 135 [129-141] | 475 [452-481] |
| c7i.4xlarge | 4 | 53 [48-58] | 111 [106-116] | 136 [130-137] | 473 [459-475] |
| c7i.2xlarge | 8 | 53 [48-60] | 117 [112-125] | 130 [124-131] | 485 [473-490] |
| c7i.xlarge | 16 | 61 [52-87] | 126 [120-168] | 137 [130-162] | 521 [494-532] |

LAMMPS, 16 x 8 x 8, 32 ranks, 15 runs per shape:

| shape | instances | loop time, median [range] | communication share |
|---|---|---|---|
| c7i.16xlarge | 1 | 71.5 s [66.8-72.0] | 5.0% |
| c7i.8xlarge | 2 | 71.8 s [64.2-74.3] | 5.2% |
| c7i.4xlarge | 4 | 69.3 s [67.3-72.0] | 8.3% |
| c7i.2xlarge | 8 | 71.5 s [70.8-85.8] | 7.0% |
| c7i.xlarge | 16 | 73.0 s [71.6-76.8] | 6.4% |

What it says, against what I expected:

- **Getting sixteen instances costs about 20 seconds more than getting
  one**, at the median, and has a tail: one sixteen-instance trial took
  168 seconds to Flux where the others took 120 to 130. One to eight
  instances are within a few seconds of each other. Expected ("grows
  slowly"), and it is slower still than I guessed.
- **Capacity was never short.** Expected for on-demand at 64 vCPUs. This
  study gives the simulator a start-up distribution and a capacity of 1;
  it does not say anything about scarce shapes.
- **The application does not slow down as it is spread out.** I expected
  it to, most at sixteen nodes. The medians are within 4 seconds of each
  other, in no order; sixteen nodes is 2% slower than one. Communication
  goes from 5% to 6-8% of the loop, and the pair computation gets
  *faster* on smaller instances (47 s on one node, 41 s on sixteen), which
  about cancels it: fewer ranks share each machine's memory. At this size,
  on TCP in one zone, packing is free in run time.
- **Two zones cost more than sixteen nodes.** The one two-zone trial ran
  80-81 s; the five one-zone trials of the same shape ran 72-77 s.
- **So the price of spreading out is start-up and nothing else**: a
  sixteen-instance trial is billed 12% longer than a one-instance one
  (521 s against 466 s) for the same work, $0.41 against $0.37.

Limits: one evening, one zone, one region, one application at one size
that is dominated by computation, five trials a shape. The processor was
read on the lead node only. A larger share of communication (a different
application, or more ranks) is where TCP should start to show.

## AWS results at half the problem size, 2026-12-09

The same ladder at 8 x 8 x 8 (155,648 atoms, 4,864 per rank), on a new
cluster in the same zone. 25 trials in 2.6 hours, all completed, $7.73.

| shape | instances | Flux answering | loop time, median [range] | pair | charge equilibration |
|---|---|---|---|---|---|
| c7i.16xlarge | 1 | 108 [97-125] | 37.4 s [36.3-40.3] | 24.8 s | 9.9 s |
| c7i.8xlarge | 2 | 106 [100-119] | 38.2 s [37.7-38.9] | 22.4 s | 11.8 s |
| c7i.4xlarge | 4 | 111 [109-115] | 39.4 s [37.9-41.2] | 22.3 s | 13.2 s |
| c7i.2xlarge | 8 | 114 [110-126] | 43.5 s [38.4-45.4] | 21.8 s | 17.6 s |
| c7i.xlarge | 16 | 135 [118-158] | 44.5 s [42.7-48.2] | 22.2 s | 18.1 s |

Here spreading out does cost run time: 19% at sixteen instances, 16% at
eight, 5% at four. The cost is in the charge equilibration (LAMMPS's
"Modify" time, `fix qeq/reax`), an iterative solver that exchanges data
between ranks at every iteration: it nearly doubles from one instance to
sixteen. LAMMPS's own "Comm" line does not show it (6% to 8% throughout).
The pair computation is again faster on smaller instances.

The larger problem has the same pattern underneath: equilibration goes
from 19.8 s to 26.2 s, and the pair computation from 47.3 s to 41.2 s,
which hides it.

## Both runs together

![Figure 1](packing-aws.png)

**Figure 1.** Time to ready and LAMMPS wall time for 64 vCPUs of AWS c7i
bought as 1 to 16 instances, each relative to its median on one instance
(given in the legend). Boxes span the quartiles, with a line at the median;
whiskers reach the lowest and highest value. Time to ready, 10 trials per
shape; wall time, 15 runs per shape. A one-page account is in
`summary.md`.

1. **Start-up.** One to eight instances are ready in 106 to 116 s. Sixteen
   take 134 s and vary more (118 to 168 s). No request was refused or
   left short in 50 trials.
2. **Run time depends on the problem.** At 9,728 atoms per rank the
   five shapes run within 5% of each other. At 4,864 atoms per rank,
   sixteen instances are 19% slower than one.
3. **Cost.** Every shape costs $2.856 an hour. A sixteen-instance trial
   was billed 12% longer than a one-instance trial at the larger size and
   17% longer at the smaller, for the same work.
4. **Zones.** The one trial that spread over two zones ran about 11% slower than
   the same shape in one zone.

## Cost

The estimate below assumes 20 minutes billed per trial. The first trial
says that is about twice too much for the one-instance shape: 100 seconds
to Flux, three runs of 74 seconds, 130 seconds to let go is about 7.5
minutes. Shapes with more instances will take longer to arrive and
perhaps to run, which is the thing being measured, so the tables keep 20
minutes as the ceiling; the AWS trials are more likely $10 to $15 than
$24.

**AWS**

| item | how much | cost |
|---|---|---|
| trials | 5 shapes x 5 repetitions x 20 min x $2.856/h | $23.80 |
| EKS control plane | about 10 h x $0.10 | $1.00 |
| one c7i.large for the operator | about 10 h x $0.0892 | $0.89 |
| **total** | | **about $26** |

**Google Cloud**

| item | how much | cost |
|---|---|---|
| trials | 5 shapes x 3 repetitions x 20 min x $1.072/h | $5.36 |
| GKE management fee | about 6 h x $0.10; one zonal cluster is covered by Google's monthly free-tier credit ($74.40), so this is $0 if the account has no other cluster | $0.60 |
| one e2-standard-2 for the operator | about 6 h x $0.067 | $0.40 |
| **total** | | **about $6.50** |

**Both: about $32.**

Not in those figures, and small:

- **Root disks.** One small volume per node for 20 minutes; cents in total.
- **Data transfer** for image pulls: the same for every shape.

There is no NAT gateway to pay for: the cluster file turns it off
(`vpc.nat.gateway: Disable`). The nodes are in public subnets and reach the
image registry directly.

The largest risk to the estimate is not a price but a leftover: a node pool
that did not scale down. The script scales down on every exit, and waits
until the nodes are gone; check the console after the first trial anyway,
and delete both clusters when the study is done.

Cheaper variants: three repetitions on AWS instead of five is about $16
there. Dropping the two smallest shapes on each cloud (sixteen and eight
instances) would save nothing: every shape costs the same per hour.

### What you need in the accounts

- AWS: on-demand quota for 66 standard vCPUs in us-east-1 (64 for a shape,
  2 for the operator's node).
- Google: quota for 34 E2 CPUs and 17 in-use addresses in us-central1.
- Wall time: about 8.5 hours of trials on AWS and 5 on Google, one trial at
  a time. They need not be one sitting: with every pool at zero the cluster
  costs its $0.10 an hour and one small node.

## What I expect, so that it can be wrong

- Nodes-ready time grows with the number of instances, but slowly: the
  time is set by the slowest of N, not the sum.
- `no_capacity` is rare for these sizes on demand, on both clouds. If so,
  the study gives the simulator a start-up distribution per shape and a
  capacity close to 1, and capacity failure has to be studied with larger
  or scarcer shapes (GPUs, spot), which this budget does not cover.
- The application slows as the instances get smaller, most at sixteen
  nodes, more on Google (no placement control on e2) than on AWS.
- So for the same hourly price the large shape is both sooner and faster,
  and the interesting question becomes when a large instance is *not* to be
  had and a pile of small ones is.

## How this connects to fluxq

1. **Parameters for the simulator.** Each shape becomes an on-demand site
   with a measured start-up time and price, and the decision curves in
   `../../docs/paper.md` can be rerun with real numbers in place of invented ones.
2. **A fleet of real sites.** A MiniCluster is a Flux instance, and the
   Flux backend of the site agent is the one that is tested. Running
   `fluxq agent` in the lead broker makes each shape a site the control
   plane can place work on, with a price. That needs the `fluxq` binary in
   the image and is a second step, after the measurements.
3. **Not yet: a site that provisions for each job.** The agent creating a
   MiniCluster when it takes a job, and handing the job back if the nodes
   do not come, is the real counterpart of the simulator's on-demand site.
   It is a new backend and is not built.

## First session: one trial on AWS

The aim is not data. It is to find out what is wrong with the script and
with the 20-minute assumption, for a dollar or two. The commands are
written from memory of the tools and have not been run; correct them as
you go and keep what you ran.

1. Create the cluster. This is the step that starts costing money, and
   the trial script does not do it:

   ```sh
   eksctl create cluster -f eks-packing.yaml
   ```

   If it finishes without writing the kubeconfig, write it yourself and
   check that the system node is there:

   ```sh
   aws eks update-kubeconfig --region us-east-1 --name packing
   kubectl get nodes
   ```

   It makes a cluster named `packing` in us-east-1 with one c7i.large for
   the operator and one node group per shape at zero instances. Each
   group's nodes carry a `packing=<group>` label for the MiniCluster's node
   selector. Without the cluster the trial ends at once with
   `"outcome": "request_refused"`, and `0.logs/scale-up.log` says why.
2. Install the Flux Operator:

   ```sh
   kubectl apply -f https://raw.githubusercontent.com/flux-framework/flux-operator/main/examples/dist/flux-operator.yaml
   ```

3. Run one trial. The MiniCluster is
   `minicluster-c7i-16xlarge.yaml`: one pod on that group,
   32 CPUs, interactive, so the script runs the application itself.

   ```sh
   NODES=1 SELECTOR=eks.amazonaws.com/nodegroup=c7i-16xlarge \
   SCALE_UP="eksctl scale nodegroup --cluster packing --name c7i-16xlarge --nodes 1" \
   SCALE_DOWN="eksctl scale nodegroup --cluster packing --name c7i-16xlarge --nodes 0" \
   MINICLUSTER=minicluster-c7i-16xlarge.yaml NAME=packing \
   REPEATS=1 \
   APP='for x in 8 16 32; do flux python -m fluxsecretary.cli run -- lmp -v x $x -v y 8 -v z 8 -in in.reaxff.hns -nocite; done' \
   bash trial.sh results/aws/c7i.16xlarge/0.json
   ```

4. Confirm in the console that the group is back at 0 instances.
   This first trial runs the application at three sizes, once each, to
   choose the size; LAMMPS prints each run's `Loop time` in
   `0.logs/run-1.out`.
5. Keep `results/aws/c7i.16xlarge/0.json` and the `0.logs` directory beside
   it. From those the script is fixed, the per-trial time and cost are
   corrected, and the loop over shapes and repetitions is written.

Then delete the cluster if you are stopping for the day
(`eksctl delete cluster -f eks-packing.yaml --wait`), the
same once on Google with `e2-standard-32`, and only then the full runs.

## The AWS runs

`study.sh` runs every shape through the trial script, in a
new random order each repetition, at the size the first trial fixed
(16 x 8 x 8, three runs per trial). It skips trials that already have a
result, stops if a trial leaves instances behind, and has not been run on
a shape with more than one instance.

One trial of the hardest shape first, sixteen instances. This is where MPI
between nodes, one pod per node, and brokers finding each other are tried
for the first time (about $0.50):

```sh
REPS=1 bash study.sh c7i-xlarge
```

Before the full runs, make the shape groups again in one zone (the
cluster itself stays; a few minutes, and nothing is running in them):

```sh
eksctl delete nodegroup -f eks-packing.yaml --include 'c7i-*' --approve --wait
eksctl create nodegroup -f eks-packing.yaml --include 'c7i-*'
mv results/aws/c7i-xlarge results/aws/two-zones-c7i-xlarge
```

Then everything, five repetitions of five shapes (it will skip the one
above):

```sh
bash study.sh
```

Results are in `results/aws/<shape>/<repetition>.json`, with each trial's
logs beside it.

## The Google runs

`gke.sh up` makes a zonal GKE cluster named
`packing` in us-central1-a with one e2-standard-2 for the operator, one
pool per shape at zero, and the Flux Operator. It uses whatever project
gcloud is set to. The project needs quota for 34 E2 CPUs and 17 in-use
addresses in us-central1.

```sh
bash gke.sh up
REPS=1 CLOUD=gcp bash study.sh e2-standard-2    # sixteen instances, once
CLOUD=gcp bash study.sh                         # five repetitions of five shapes
SIZE="4 8 8" OUT=results/gcp-small CLOUD=gcp bash study.sh
bash gke.sh down
```

The shapes are 32 vCPUs (16 ranks) as 1 to 16 instances, $1.072 an hour
each. The default size is 8 x 8 x 8, which gives each rank the 9,728 atoms
it had in the larger AWS run; 4 x 8 x 8 gives the 4,864 of the smaller
one. Each full pass should cost about $4. Idle, the cluster costs about
$0.07 an hour.

### First Google trial: sixteen e2-standard-2, 2026-12-10

Completed at the first attempt, so the GKE script and the Google path of
the loop work. One trial:

| measure | value |
|---|---|
| nodes Ready | 77 s (all sixteen within 24 s of each other, one zone) |
| pods Ready | 259 s |
| Flux answering | 264 s |
| LAMMPS loop time, x=8, y=8, z=8, 16 ranks | 154, 154, 173 s |
| node pool back to zero | 101 s |
| billed | 868 s, about $0.26 |

One pod per node, sixteen nodes, as intended. Three things differ from
AWS already:

- **The processor is old and slow.** The lead node was an "Intel Xeon CPU
  @ 2.20GHz" with a 55 MiB L3 cache, which is a Broadwell part from 2016.
  The same atoms per rank took 71 s on c7i and 154 s here.
- **Pods take three minutes to start** after the nodes are Ready, against
  one minute on AWS: pulling and unpacking the images on a 2-vCPU node.
- **The ranks did not get a whole processor.** LAMMPS reports 79% to 83%
  CPU use (99.7% on AWS), and the pair time differs between ranks from 74
  to 100 s. Either the nodes are not all the same, or the node's own
  daemons are competing for its single core. The script now records the
  processor of every node (`lscpu-all.txt`) to tell these apart.

At about 14 minutes a trial, a full pass is five to six hours and about $5.

## Google results: five shapes, five repetitions, 2026-12-10

25 trials over 4.7 hours, one at a time, shapes in a new random order each
repetition, every node in us-central1-a. All 25 completed. No request was
short of capacity, and flux-secretary succeeded at its first attempt in
all 75 runs. Trials cost $5.06. The first trial above is repetition 1 of
e2-standard-2.

```sh
SHAPES="e2-standard-32 e2-standard-16 e2-standard-8 e2-standard-4 e2-standard-2" \
  PRICE=1.072 python3 summary.py results/gcp
```

Seconds from the request, median of five trials [lowest to highest]:

| shape | instances | nodes Ready | Flux answering | let go (scale-down to gone) | billed |
|---|---|---|---|---|---|
| e2-standard-32 | 1 | 42 [39-63] | 151 [133-180] | 96 [90-100] | 559 [515-632] |
| e2-standard-16 | 2 | 42 [39-46] | 150 [132-161] | 96 [90-102] | 544 [511-706] |
| e2-standard-8 | 4 | 61 [46-70] | 181 [168-197] | 101 [96-106] | 656 [583-682] |
| e2-standard-4 | 8 | 60 [51-75] | 232 [213-259] | 106 [101-106] | 797 [774-821] |
| e2-standard-2 | 16 | 62 [56-77] | 254 [212-277] | 111 [101-111] | 815 [745-895] |

LAMMPS, 8 x 8 x 8, 16 ranks (9,728 atoms per rank), 15 runs per shape:

| shape | instances | loop time, median [range] | job wall time | CPU use | nodes that were the Intel processor |
|---|---|---|---|---|---|
| e2-standard-32 | 1 | 98.6 s [87.8-115.8] | 102.4 s | 98% | 0 of 5 |
| e2-standard-16 | 2 | 97.1 s [87.1-147.3] | 100.8 s | 87% | 1 of 10 |
| e2-standard-8 | 4 | 121.7 s [91.2-127.0] | 125.8 s | 82% | 4 of 20 |
| e2-standard-4 | 8 | 144.9 s [140.1-151.6] | 149.7 s | 86% | 39 of 40 |
| e2-standard-2 | 16 | 147.5 s [135.0-181.9] | 151.9 s | 84% | 62 of 64 |

(The last column for e2-standard-2 is four trials; the first trial
recorded the lead node only, and it was the Intel one.)

![Figure 2](packing-gcp.svg)

**Figure 2.** Time to ready and LAMMPS wall time for 32 vCPUs of Google
bought as 1 to 16 instances, each relative to its median on one instance:
e2-standard above, and below it the c2d-standard ladder that was run
afterwards ("Google c2d results"), on the same scale. In the upper panel
time to ready is a box as in Figure 1. Wall time is one
point per run, coloured by the processors of that trial's nodes: green
where every node was the AMD EPYC 7B12, yellow where one or two nodes of
an otherwise AMD job were the older Intel Xeon, red where all or nearly
all were Intel. The rise in wall time follows the colour, not the number
of instances (below).

What it says:

- **Google supplied two processors, and which one depended on the shape.**
  Every node was either an AMD EPYC 7B12 (2019) or the "Intel Xeon CPU @
  2.20GHz" of the first trial (2016). The three larger sizes were mostly
  the AMD (30 of 35 nodes); the two smaller were almost all the Intel (101
  of 104). The price is the same for both.
- **Run time follows the slowest processor in the job, not the number of
  instances.** The trials fall into three groups by what the nodes were,
  each trial's median loop time:

  | nodes | trials | instances | loop time |
  |---|---|---|---|
  | all AMD | 11 | 1, 2 and 4 | 88 to 110 s |
  | one or two Intel among AMD | 4 | 2 and 4 | 122 to 145 s |
  | all or nearly all Intel | 10 | 8 and 16 | 137 to 165 s |

  In the mixed trials the ranks on the AMD nodes finish their pair
  computation in 48 to 50 s and the ranks on the Intel node take 83 to
  100 s; every rank waits for those. One Intel node in four made the whole
  job 30% slower.
- **With the processor held the same, packing cost nothing in run time.**
  All-AMD trials: 98.6 s on one instance (5 trials), 92.4 s on two (4),
  91 and 94 s on four (2). Nearly-all-Intel trials: 145 s on eight
  instances, 142 s on sixteen. This is the same answer AWS gave at 9,728
  atoms per rank. There is no all-AMD trial at eight or sixteen instances
  and no all-Intel trial at one to four, so the study cannot say what
  eight or sixteen instances cost on Google with the processor held
  fixed.
- **Start-up grows much more than on AWS.** Flux answers in 151 s on one
  instance and 254 s on sixteen: 68% longer, against 25% on AWS. Only 20 s
  of that is nodes arriving (42 s to 62 s). The rest is pods starting on
  small nodes: 108 s after the nodes are Ready on one instance, 187 s on
  sixteen.
- **CPU use falls as soon as there is a second node, on both clouds.**
  LAMMPS reports 98% CPU use on one e2-standard-32 and 75% to 90% on every
  other shape. AWS is the same: 99.7% on one instance, then 91%, 88%, 86%
  and 83% on two to sixteen (87% to 76% at the smaller size). The missing
  share is ranks blocked on a TCP socket, which does not use the
  processor: on Google it tracks the communication share of the loop run
  by run (90% CPU use where communication is 5% of the loop, 75% where it
  is 21%). It is time waiting on the network or on a slower rank at the
  other end, not the node taking the core away, which is what the first
  Google trial guessed.
- **Cost.** A sixteen-instance trial was billed 46% longer than a
  one-instance trial (815 s against 559 s), $0.24 against $0.17, for the
  same work. Of the 256 s difference about 100 s is start-up and 150 s is
  three slower runs.
- **Capacity was never short**, as on AWS.

Against what I expected: the application does slow down on smaller
instances on Google, and by more than I guessed, but not for the reason I
gave (no placement control). It is because a smaller e2 instance is a
different, older machine. The design said that e2 "does not promise a
processor" and that a difference between days would be a result; the
difference turned out to be between sizes, within one evening.

For fluxq this is a site whose description is incomplete in a way that
matters: "32 vCPUs of e2-standard at $1.072 an hour" ran the same job in
90 s or in 165 s. A site's speed has to be measured per shape, and a
scheduler that can ask for a processor should. (From memory, not checked:
e2 does not accept a minimum CPU platform, and n2 or c3 name theirs.)

Limits: one evening, one zone, one size, five trials a shape. Shape and
processor are confounded at eight and sixteen instances. The smaller
problem (4 x 8 x 8, `OUT=results/gcp-small`) has not been run. A ladder on
a family with a fixed processor (n2-standard or c3) would separate packing
from processor on Google.

## Google again: the same ladder on c2d-standard

C2D is sold as one processor (AMD EPYC Milan; Google's
compute-optimized machines page, read 2026-12-10) in 2, 4, 8, 16 and 32
vCPUs, so it is the e2 ladder with the processor held fixed. The scripts
take the family as a setting. The project needs quota for 32 C2D CPUs in
us-central1; the operator's node stays an e2-standard-2.

```sh
FAMILY=c2d-standard bash gke.sh up       # or "pools" if the cluster is still up
REPS=1 CLOUD=gcp FAMILY=c2d-standard bash study.sh c2d-standard-2   # sixteen instances, once
CLOUD=gcp FAMILY=c2d-standard bash study.sh                         # 9,728 atoms per rank
SIZE="4 8 8" OUT=results/gcp-c2d-small CLOUD=gcp FAMILY=c2d-standard bash study.sh   # 4,864
bash gke.sh down
```

Results go to `results/gcp-c2d` and `results/gcp-c2d-small`. No compact
placement policy on the first pass, so that it matches the e2 and AWS
runs. To summarize and draw:

```sh
S="c2d-standard-32 c2d-standard-16 c2d-standard-8 c2d-standard-4 c2d-standard-2"
SHAPES="$S" PRICE=<dollars an hour for 32 vCPUs> python3 summary.py results/gcp-c2d
python3 plot-gcp.py packing-gcp.svg     # both Google families, one figure
```

## Google c2d results: five shapes, five repetitions, two sizes, 2026-12-10

50 trials in 5.9 hours, one at a time, every node in us-central1-a. All 50
completed, no request was short of capacity, and flux-secretary succeeded
at its first attempt in all 150 runs. **Every one of the 310 nodes was an
AMD EPYC 7B13**, so this ladder has what e2 did not: one processor. At
$1.4528 an hour for 32 vCPUs (third-party price lists, 2026-12-10; Google's
own page would not load) the trials cost about $8.70.

Seconds, median [lowest to highest]; 10 trials per shape for Flux
answering, 15 runs per shape and size for the rest:

| instances | Flux answering | wall time, 9,728 atoms per rank | wall time, 4,864 | CPU use (larger, smaller) |
|---|---|---|---|---|
| 1 | 108 [102-166] | 79.8 | 44.5 | 99.7%, 99.5% |
| 2 | 110 [103-119] | 81.3 | 46.3 | 92%, 90% |
| 4 | 119 [113-194] | 82.2 | 47.2 | 91%, 88% |
| 8 | 124 [116-218] | 84.3 | 49.1 | 89%, 84% |
| 16 | 137 [131-168] | 86.4 | 50.8 | 87%, 82% |

LAMMPS's own breakdown, one instance to sixteen:

| | pair | charge equilibration | loop |
|---|---|---|---|
| 9,728 atoms per rank | 47.1 s to 46.5 s | 24.8 s to 30.6 s | 76.5 s to 83.3 s |
| 4,864 atoms per rank | 25.8 s to 25.2 s | 13.3 s to 18.3 s | 42.0 s to 48.3 s |

The lower panel of Figure 2 draws this ladder, as Figure 1 does for AWS
and on the same scale as the e2 panel above it.

- **With one processor, packing has a small, steady cost in run time.**
  Wall time rises with every doubling: 8% at sixteen instances for the
  larger problem and 14% for the smaller. The runs are very repeatable
  (one instance: 76.0 to 77.4 s over 15 runs), so a 2% step is visible.
- **All of it is charge equilibration.** The pair computation does not
  change with the number of instances; `fix qeq/reax` grows by 5 to 6 s at
  either size, which is a larger share of the smaller problem.
- **Start-up: 27% longer at sixteen instances**, 108 s to 137 s, about
  what AWS showed. One trial each at one, four and eight instances took
  166 to 218 s, with a node Ready late (up to 119 s) or its pods slow to
  start.
- **Billed time:** a sixteen-instance trial was billed 12% longer than a
  one-instance trial at the larger size (504 s against 450 s) and 20% at
  the smaller (413 s against 343 s).

## The three families together

![Figure 3](packing-compare.svg)

**Figure 3.** Every run of the three families as distributions: one column
a family, one row a measure (time to ready, then wall time at 9,728 and at
4,864 atoms per rank), each value relative to the same family's median on
one instance. A row shares its scale. Boxes span the quartiles with a line
at the median and whiskers to the lowest and highest value. e2's wall time
is one point per run, coloured by the processors of that trial's nodes as
in Figure 2; it was not run at the smaller size.

Sixteen instances against one:

| | AWS c7i | Google c2d | Google e2 |
|---|---|---|---|
| processor | one (Intel 8488C) | one (AMD 7B13) | two, by size |
| time to ready | +25% | +27% | +68% |
| wall time, 9,728 atoms per rank | +1% | +8% | +48% |
| wall time, 4,864 atoms per rank | +17% | +14% | not run |
| billed, larger problem | +12% | +12% | +46% |

- **The two clouds agree once the processor is fixed.** Start-up costs
  about a quarter more at sixteen instances on both, and the smaller
  problem slows by about 15% on both. The e2 figures were the processor:
  the same ladder on c2d slows by 8%, not 48%.
- **The mechanism is the same on both.** Charge equilibration grows with
  the number of instances (AWS: 19.8 s to 26.2 s and 9.9 s to 18.1 s; c2d:
  24.8 s to 30.6 s and 13.3 s to 18.3 s).
- **They differ in the pair computation.** On c7i it got faster on
  smaller instances (47.3 s to 41.2 s at the larger size), which cancelled
  the equilibration cost and made the larger problem look free. On c2d it
  stays the same, so the cost shows. "Packing is free when each rank has
  enough work" was a property of c7i, not a general one.
- **e2 is not the cheap option it looks.** A sixteen-instance trial was
  billed 815 s at $1.072 an hour on e2 ($0.24) and 504 s at $1.4528 on c2d
  ($0.20). On one instance e2 was cheaper ($0.17 against $0.18).

Limits: one application, one zone a cloud, one day a run, five trials a
shape and size. The c2d and AWS ladders differ in total size (16 ranks and
32). Nothing here uses a placement policy or a network built for MPI.

## AWS with EFA: hpc7a, 2026-12-10 to 2026-12-12

The question the TCP runs leave: the cost of packing was all in charge
equilibration, which communicates at every solver iteration. Does a
network built for MPI remove it?

192 cores of `hpc7a` in us-east-2, one zone, each node group in a placement
group, every instance with an EFA (AWS's EFA instance list, read
2026-12-10: hpc7a is the only x86 family with EFA at four sizes).

| instances | type | cores each | dollars an hour, total |
|---|---|---|---|
| 1 | hpc7a.96xlarge | 192 | 7.20 |
| 2 | hpc7a.48xlarge | 96 | 14.40 |
| 4 | hpc7a.24xlarge | 48 | 28.80 |
| 8 | hpc7a.12xlarge | 24 | 57.60 |

- **One instance runs on shared memory only** (`shm-large`, `shm-small`,
  the TCP setting, which inside a node is Open MPI's shared memory): it has
  no network between its ranks, and 192 ranks cannot open one EFA device
  (libfabric's `fi_domain` fails with "Cannot allocate memory"; 96 ranks on
  a device work; diagnostic run of 2026-12-10, `results/aws-hpc7a-debug`).
- **Both networks in every trial**, on the same nodes and the same image
  (`lammps-reax:ubuntu2204-efa`): each of three repetitions runs the larger
  problem over EFA, then over TCP, then the smaller over EFA, then over
  TCP. Only Open MPI's transport changes: `OMPI_MCA_pml=cm OMPI_MCA_mtl=ofi
  FI_PROVIDER=efa`, which fails if there is no working EFA and cannot fall
  back, against `OMPI_MCA_pml=ob1 OMPI_MCA_btl=^ofi,openib`, Open MPI's own
  TCP as on c7i.
- **Sizes**: 32 x 16 x 12 (1,867,776 atoms, 9,728 a rank on 192 ranks) and
  16 x 16 x 12 (4,864 a rank).
- **Every core is a rank.** hpc7a has no hyperthreads. The pod requests
  all but two of its node's cores, which keeps it to one pod a node, and
  has no cpu limit.
- **A smaller size has more memory bandwidth per core** (the same machine,
  fewer cores on), so the pair time may fall with the instance count as it
  did on c7i. LAMMPS's breakdown separates that from the network.
- **Billed time is not comparable** with the other runs: a trial here runs
  twelve jobs, not three.

```sh
bash hpc7a.sh check      # HPC vCPU quota (192 needed) and the zones that sell hpc7a
bash hpc7a.sh up         # the cluster of eks-hpc7a.yaml and the Flux Operator
bash hpc7a.sh operator   # only if `up` stopped after the cluster: kubeconfig and operator
REPS=1 CLOUD=aws-efa bash study.sh hpc7a-48xlarge    # one trial first, about $4
CLOUD=aws-efa bash study.sh                          # 20 trials, about $150
bash hpc7a.sh down
```

Results go to `results/aws-hpc7a/<shape>/<repetition>.json`, with each run
as `run-<efa|tcp>-<large|small>-<i>.out` and `probe.txt` (what libfabric
and the nodes say about EFA). The cluster file follows converged-computing's
performance study on hpc6a. The first attempts (2026-12-10) found three things. In public subnets the instances launched and were billed but
never joined the cluster (`results/aws-hpc7a-not-joined`; the groups are now
in private subnets behind a NAT gateway, and a 96xlarge then joined in
about 160 s). Capacity for four and eight instances was short in
us-east-2b. And the one-instance limit above.

A fourth, and the cause of every "hang": **both pods of a two-instance
shape were on one node.** The MiniCluster relied on the pod's one EFA to
keep it to a pod a node, but an hpc7a.48xlarge offers two
(`vpc.amazonaws.com/efa: 2`), so 192 ranks ran on 96 cores, each spinning
while it waited, and no job finished inside its limit, over TCP or EFA, in
the 2025 image or the 2024 one (`pods.json` of each run in
`results/aws-hpc7a-hang` and `results/aws-hpc7a-debug*`: one host address
for both pods). `fi_pingpong` "between nodes" was between two devices of
one instance. The pod now requests all but two of its node's cores, which
a second pod cannot fit beside, and a trial whose pods share a node stops
as `pods_share_nodes`. Neither image failed once that was fixed.
`IMAGE=<image>` in front of the study command picks another image.

### Results: two images, and the shapes AWS would supply

The study was run on two images, a repetition of each in turn
(`run-hpc7a-both.sh`): the old one, `lammps-reax:ubuntu2204-efa` (Flux
0.61.2, Amazon Open MPI 4.1.7), and a new one built for this,
`lammps-reax:ubuntu2404-efa` from `docker/Dockerfile.efa` (Ubuntu 24.04,
flux-core 0.92.0, flux-sched 0.58.0, the EFA installer's libfabric 2.7.0
and Open MPI 4.1.8). A trial AWS did not supply the instances for
(`no_capacity`, after 15 minutes) was kept under `<shape>/no-capacity/` and
asked for again on later passes, from the evening of 2026-12-10 to the
morning of 2026-12-12 (Pacific). The last night asked only for two and four
instances.

![Figure 4](packing-hpc7a.svg)

**Figure 4.** LAMMPS wall time on 192 cores of hpc7a, by instance count,
network and image, at both problem sizes; the number above a box is its
median. Under each shape: how many of its five trials completed, and how
many attempts AWS refused. `python3 plot-hpc7a.py packing-hpc7a.svg`; the
tables below are `python3 hpc7a-summary.py`.

#### Trials and capacity

| Image | Instances | Completed | Attempts without capacity | Instances supplied in those (of the number asked) | Time to ready, median (s) |
|---|---|---|---|---|---|
| new (ubuntu2404-efa) | 1 | 5 | 0 |  | 124 |
| new (ubuntu2404-efa) | 2 | 5 | 6 | 0: 1×, 1: 5× | 133 |
| new (ubuntu2404-efa) | 4 | 1 | 25 | 0: 1×, 1: 18×, 2: 4×, 3: 2× | 816 |
| new (ubuntu2404-efa) | 8 | 0 | 19 | 1: 12×, 2: 6×, 7: 1× |  |
| old (ubuntu2204-efa) | 1 | 5 | 0 |  | 148 |
| old (ubuntu2204-efa) | 2 | 3 | 9 | 0: 2×, 1: 7× | 269 |
| old (ubuntu2204-efa) | 4 | 2 | 18 | 0: 1×, 1: 14×, 2: 2×, 3: 1× | 239 |
| old (ubuntu2204-efa) | 8 | 0 | 15 | 1: 11×, 2: 1×, 3: 2×, 4: 1× |  |

#### 9,728 atoms per rank: medians over all runs

| Image | Instances | Network | Runs | Wall time (s) | Loop (s) | Charge equilibration (s) | CPU use (%) |
|---|---|---|---|---|---|---|---|
| new (ubuntu2404-efa) | 1 | shared memory | 15 | 104.9 | 90.4 | 30.7 | 99 |
| new (ubuntu2404-efa) | 2 | EFA | 15 | 85.0 | 76.9 | 26.2 | 99 |
| new (ubuntu2404-efa) | 2 | TCP | 15 | 84.3 | 78.7 | 28.0 | 88 |
| new (ubuntu2404-efa) | 4 | EFA | 3 | 79.2 | 73.8 | 26.9 | 99 |
| new (ubuntu2404-efa) | 4 | TCP | 3 | 80.8 | 77.1 | 29.3 | 86 |
| old (ubuntu2204-efa) | 1 | shared memory | 15 | 103.9 | 90.7 | 30.4 | 99 |
| old (ubuntu2204-efa) | 2 | EFA | 9 | 85.3 | 77.6 | 26.5 | 99 |
| old (ubuntu2204-efa) | 2 | TCP | 9 | 84.7 | 79.2 | 27.8 | 89 |
| old (ubuntu2204-efa) | 4 | EFA | 6 | 80.0 | 75.1 | 26.8 | 99 |
| old (ubuntu2204-efa) | 4 | TCP | 6 | 81.2 | 77.6 | 29.1 | 87 |

#### 4,864 atoms per rank: medians over all runs

| Image | Instances | Network | Runs | Wall time (s) | Loop (s) | Charge equilibration (s) | CPU use (%) |
|---|---|---|---|---|---|---|---|
| new (ubuntu2404-efa) | 1 | shared memory | 15 | 62.5 | 50.3 | 16.3 | 99 |
| new (ubuntu2404-efa) | 2 | EFA | 15 | 49.5 | 42.5 | 14.2 | 99 |
| new (ubuntu2404-efa) | 2 | TCP | 15 | 48.7 | 44.1 | 15.6 | 86 |
| new (ubuntu2404-efa) | 4 | EFA | 3 | 45.4 | 41.0 | 14.6 | 99 |
| new (ubuntu2404-efa) | 4 | TCP | 3 | 46.7 | 43.8 | 16.7 | 83 |
| old (ubuntu2204-efa) | 1 | shared memory | 15 | 61.8 | 50.6 | 15.9 | 99 |
| old (ubuntu2204-efa) | 2 | EFA | 9 | 49.8 | 43.3 | 14.4 | 99 |
| old (ubuntu2204-efa) | 2 | TCP | 9 | 49.1 | 44.7 | 15.6 | 86 |
| old (ubuntu2204-efa) | 4 | EFA | 6 | 46.3 | 41.9 | 14.5 | 99 |
| old (ubuntu2204-efa) | 4 | TCP | 6 | 46.6 | 43.8 | 16.2 | 84 |

What this shows:

- **Capacity decided the study.** One instance was supplied every time, two
  in 8 of 23 attempts, four in 3 of 46, eight in none of 34 (once 7 of 8
  arrived). Every size of hpc7a has 768 GiB, which suggests each is a whole
  host with fewer cores on, so eight small instances need eight free hosts
  in one placement group; that is my reading, not AWS's statement. A refused
  attempt still billed the instances that did arrive for about 17 minutes.
- **The images perform the same**: every pair of medians is within about
  1%.
- **EFA and TCP give the same wall time**, within 1 to 3%. EFA's loop is 2
  to 6% shorter and charge equilibration 5 to 9% faster; TCP starts faster.
  CPU use is 99% over EFA and 83 to 89% over TCP. TCP also has the outliers
  (one run of 58.6 s against 46 s).
- **One instance is the slowest shape**: 105 s against 85 s on two and 80 s
  on four at the larger size (63, 50 and 46 s at the smaller), the opposite
  of c7i and Google. Why was not established; 192 ranks sharing one host's
  memory is the guess, as the design note above expected. With the price
  rising with the count (table above), one instance is still the cheapest
  per job.
- **Time to ready grew with the count** when capacity came at all (medians
  of 124 to 148 s for one instance, 133 to 269 s for two, 239 and 816 s for
  four), because the instances arrived over minutes.

Limits: four instances rest on three trials, one on the new image and two
on the old; eight were never run; one zone. One two-instance trial on the
old image lost its connection to the cluster from the machine driving it
after six of twelve jobs and is set aside
(`results/aws-hpc7a-old-image-exec-timeout`). `summary.py`, `plot.py` and
`compare.py` do not read these labelled runs; `hpc7a-summary.py` and
`plot-hpc7a.py` do.

### Attempts and what they cost

Every request for instances in the study proper, both images together
(`python3 hpc7a-summary.py`; one row per attempt, with its time, in
`results/aws-hpc7a-attempts.csv`):

| Instances asked for | Attempts | Completed | Refused (no capacity) | Share supplied | Spent on completed ($) | Spent on refused ($) | Dollars per completed trial, refusals included |
|---|---|---|---|---|---|---|---|
| 1 × 96xlarge | 10 | 10 | 0 | 100% | 16 | 0 | 2 |
| 2 × 48xlarge | 23 | 8 | 15 | 35% | 40 | 25 | 8 |
| 4 × 24xlarge | 46 | 3 | 43 | 7% | 33 | 111 | 48 |
| 8 × 12xlarge | 34 | 0 | 34 | 0% | 0 | 113 | none completed |
| all four | 113 | 21 | 92 | 19% | 89 | 249 | 16 |

Before and beside the study (set-up, diagnostics, two trials set aside): 15 attempts, $20. All 128 attempts: $358 of instance time, from 2026-12-10T18:46:02Z to 2026-12-12T13:10:48Z. Each is a row of results/aws-hpc7a-attempts.csv.

The dollars are an estimate from the trial records, not the bill: an
instance of any hpc7a size is $7.20 an hour; a completed trial had all its
instances for its billed time; a refused attempt is charged the instances
present when it gave up (15 minutes after the request) for its whole billed
time. The first nine set-up attempts, whose instances never joined the
cluster, recorded no instance count and are under-counted here. The idle
cluster (control plane, one c7i.large, a NAT gateway) was about $0.25 an
hour on top, about $11 over the 43 hours.

Three things in it:

- **Nearly three quarters of the instance money ($249 of $338) bought no
  measurement.** AWS accepted every request; the refusal came afterwards,
  as `InsufficientInstanceCapacity` on some of the instances, while the
  ones that did launch were billed.
- **The price of a result rose far faster than the price of the shape.**
  Four instances cost four times one by the hour, and 30 times one per
  completed trial ($48 against $1.60).
- **Refusal was partial and by shape, not by site**: the same account,
  zone and hour supplied one instance every time and eight never. A
  record of the site alone would have averaged these.

**The same attempts put to the control plane's trust record**
(`go run ./experiments/packing/trust-replay
experiments/packing/results/aws-hpc7a-attempts.csv`, from the repository's
root; method, tables and what follows from it are in `docs/paper.md`, 8d):
kept per site as built, it would have made 47 of the 113 requests and got
13 of the 21 trials for $145, withholding four one-instance requests that
would all have been supplied; kept per site and shape, 73 requests, 20 of
21 trials, $218 against $338.

Another region is possible and was not tried: hpc7a is sold in one zone of
a region, and AWS lists Ohio, Ireland, Stockholm and GovCloud (US-West).
`AWS_REGION_EFA=<region> bash hpc7a.sh check`, then `ZONE=<zone>` with `up`
(see `hpc7a.sh`), keeps such results apart in
`results/aws-hpc7a-<region>*`.

## The whole study

![Figure 5](packing-aws-efa.svg)

**Figure 5.** hpc7a with EFA, drawn as Figures 1 and 2 are: wall time at
each problem size relative to one instance, the two images pooled (EFA
runs; shared memory on one instance), and under each shape how often AWS
supplied it. Time to ready is left out: here it measured capacity, not
start-up. The command is at the top of `plot.py`. Figures 1, 2 and 5
together are the study, one family a figure:

| | AWS c7i | Google c2d | Google e2 | AWS hpc7a with EFA |
|---|---|---|---|---|
| cores or vCPUs, shapes | 64 vCPUs, 1 to 16 | 32 vCPUs, 1 to 16 | 32 vCPUs, 1 to 16 | 192 cores, 1 to 8 |
| price as instances are added | constant | constant | constant | rises with the count |
| attempts supplied in full | 50 of 50 | 50 of 50 | 25 of 25 | 10 of 10, 8 of 23, 3 of 46, 0 of 34 |
| time to ready, most instances run against one | +25% | +27% | +68% | 2.6 times (four) |
| wall time, 9,728 atoms per rank, the same | +1% | +8% | +48% | -23% (four) |
| wall time, 4,864 atoms per rank, the same | +17% | +14% | not run | -26% (four) |

What the study says, across the four:

1. **On general-purpose instances at a constant price, splitting the same
   cores across more instances was always available and cost little**:
   start-up a quarter longer at sixteen, run time 1 to 17% longer depending
   on the atoms per rank (c7i, c2d).
2. **Where the provider may substitute the processor, that outweighed
   everything else**: e2's +48% is the processor of the small sizes, not
   the packing.
3. **On the HPC family the order reverses, and capacity decides.** More,
   smaller hpc7a instances ran the job about a quarter faster, with EFA or
   with TCP, but cost proportionally more by the hour and mostly could not
   be had: the shape a scheduler would pick on performance is the one the
   cloud did not supply.
4. **So a choice of shape needs three things a price list does not give**:
   what the job is sensitive to (atoms per rank here), what hardware the
   name will actually deliver, and the chance of getting it at all, by
   shape and at that moment.

## Every run and figure, in one place

Each needs its cluster up first (`eksctl create cluster -f
eks-packing.yaml` and the Flux Operator, or
`bash gke.sh up`) and taken down after.

| data | run on | command |
|---|---|---|
| `results/aws` | 2026-12-09 | `bash study.sh` |
| `results/aws-small` | 2026-12-09 | `SIZE="8 8 8" OUT=results/aws-small bash study.sh` |
| `results/gcp` | 2026-12-10 | `CLOUD=gcp bash study.sh` |
| `results/gcp-c2d` | 2026-12-10 | `CLOUD=gcp FAMILY=c2d-standard bash study.sh` |
| `results/gcp-c2d-small` | 2026-12-10 | `SIZE="4 8 8" OUT=results/gcp-c2d-small CLOUD=gcp FAMILY=c2d-standard bash study.sh` |

Each trial's directory keeps what it ran with: the MiniCluster it applied
(`minicluster.yaml`), the nodes and pods as Kubernetes reported them, every
node's `lscpu`, and each run's full output. The Flux Operator was
installed from its `main` branch on the day, and the images are named
under "The application"; neither is pinned to a digest.

Tables and figures:

```sh
python3 summary.py results/aws
python3 summary.py results/aws-small
python3 plot.py packing-aws.svg results/aws results/aws-small

S="e2-standard-32 e2-standard-16 e2-standard-8 e2-standard-4 e2-standard-2"
SHAPES="$S" PRICE=1.072 python3 summary.py results/gcp

S="c2d-standard-32 c2d-standard-16 c2d-standard-8 c2d-standard-4 c2d-standard-2"
SHAPES="$S" PRICE=1.4528 python3 summary.py results/gcp-c2d
SHAPES="$S" PRICE=1.4528 python3 summary.py results/gcp-c2d-small

python3 plot-gcp.py packing-gcp.svg         # e2 and c2d, one figure

python3 compare.py packing-compare.svg     # the three families together
```

### First c2d trial: sixteen c2d-standard-2, 2026-12-10

Completed at the first attempt. All sixteen nodes were an AMD EPYC 7B13
(Milan), in us-central1-a, one pod on each. Nodes Ready in 65 s, Flux
answering in 168 s (254 s on e2-standard-2), loop times 82.3, 83.4 and
82.5 s (137 to 165 s on e2-standard-2), CPU use 87%, pool back to zero in
111 s, 543 s billed.
