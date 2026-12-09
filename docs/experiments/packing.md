# The packing study: one job, the same cores, different instance sizes

**Status: the AWS arm has been run twice (2026-12-09), at two problem
sizes: 50 trials, all completed.** Results and the figure are under "AWS
results". Nothing has been run on Google, and the EFA pair is not set up.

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
  packing ladder.** AWS's own prices (2026-12-09): `hpc7a` is $7.20 an hour
  at every size from 12xlarge (24 cores) to 96xlarge (192 cores), and
  `hpc7g` is $1.6832 at every size from 4xlarge to 16xlarge. A smaller size
  is the same machine with cores switched off at the same price, so with
  EFA the same cores on more instances cost in proportion to the number of
  instances. That is a finding for the paper before anything is run: the
  network built for MPI is only sold in one size. The EFA arm is therefore
  one pair: the same instances, the same node count, once with the EFA
  image and once with the TCP image, so that the only difference is the
  network. The candidate is `hpc6a.48xlarge` (96 cores, $2.88 an hour, EFA,
  amd64 so both images run on it) in us-east-2, where it is sold; c7i costs
  the same there, so the whole AWS arm can move to that region and one
  cluster. Not yet in the cluster file.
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

`hack/packing-trial.sh` does one trial and writes one JSON file. It takes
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
$9.55. `python3 hack/packing-summary.py results/aws` prints all of this.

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
`packing-summary.md`.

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
   `docs/paper.md` can be rerun with real numbers in place of invented ones.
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
   eksctl create cluster -f docs/experiments/eks-packing.yaml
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
   `docs/experiments/minicluster-c7i-16xlarge.yaml`: one pod on that group,
   32 CPUs, interactive, so the script runs the application itself.

   ```sh
   NODES=1 SELECTOR=eks.amazonaws.com/nodegroup=c7i-16xlarge \
   SCALE_UP="eksctl scale nodegroup --cluster packing --name c7i-16xlarge --nodes 1" \
   SCALE_DOWN="eksctl scale nodegroup --cluster packing --name c7i-16xlarge --nodes 0" \
   MINICLUSTER=docs/experiments/minicluster-c7i-16xlarge.yaml NAME=packing \
   REPEATS=1 \
   APP='for x in 8 16 32; do flux python -m fluxsecretary.cli run -- lmp -v x $x -v y 8 -v z 8 -in in.reaxff.hns -nocite; done' \
   bash hack/packing-trial.sh results/aws/c7i.16xlarge/0.json
   ```

4. Confirm in the console that the group is back at 0 instances.
   This first trial runs the application at three sizes, once each, to
   choose the size; LAMMPS prints each run's `Loop time` in
   `0.logs/run-1.out`.
5. Keep `results/aws/c7i.16xlarge/0.json` and the `0.logs` directory beside
   it. From those the script is fixed, the per-trial time and cost are
   corrected, and the loop over shapes and repetitions is written.

Then delete the cluster if you are stopping for the day
(`eksctl delete cluster -f docs/experiments/eks-packing.yaml --wait`), the
same once on Google with `e2-standard-32`, and only then the full runs.

## The AWS runs

`hack/packing-study.sh` runs every shape through the trial script, in a
new random order each repetition, at the size the first trial fixed
(16 x 8 x 8, three runs per trial). It skips trials that already have a
result, stops if a trial leaves instances behind, and has not been run on
a shape with more than one instance.

One trial of the hardest shape first, sixteen instances. This is where MPI
between nodes, one pod per node, and brokers finding each other are tried
for the first time (about $0.50):

```sh
REPS=1 bash hack/packing-study.sh c7i-xlarge
```

Before the full runs, make the shape groups again in one zone (the
cluster itself stays; a few minutes, and nothing is running in them):

```sh
eksctl delete nodegroup -f docs/experiments/eks-packing.yaml --include 'c7i-*' --approve --wait
eksctl create nodegroup -f docs/experiments/eks-packing.yaml --include 'c7i-*'
mv results/aws/c7i-xlarge results/aws/two-zones-c7i-xlarge
```

Then everything, five repetitions of five shapes (it will skip the one
above):

```sh
bash hack/packing-study.sh
```

Results are in `results/aws/<shape>/<repetition>.json`, with each trial's
logs beside it.

## The Google runs

Not yet run. `hack/packing-gke.sh up` makes a zonal GKE cluster named
`packing` in us-central1-a with one e2-standard-2 for the operator, one
pool per shape at zero, and the Flux Operator. It uses whatever project
gcloud is set to. The project needs quota for 34 E2 CPUs and 17 in-use
addresses in us-central1.

```sh
bash hack/packing-gke.sh up
REPS=1 CLOUD=gcp bash hack/packing-study.sh e2-standard-2    # sixteen instances, once
CLOUD=gcp bash hack/packing-study.sh                         # five repetitions of five shapes
SIZE="4 8 8" OUT=results/gcp-small CLOUD=gcp bash hack/packing-study.sh
bash hack/packing-gke.sh down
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
