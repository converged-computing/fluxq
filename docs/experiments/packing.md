# The packing study: one job, the same cores, different instance sizes

**Status: a plan. Nothing here has been run.** The prices are from
third-party price trackers read on 2026-12-08 and must be checked against
the providers' own pages before anything is started. The script
(`hack/packing-trial.sh`) was written without access to a cluster.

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

One you already run under the Flux Operator, so that the image is known
good: LAMMPS with the ReaxFF HNS input is the obvious one, at a size that
runs for one to two minutes on 32 cores. **The image and the exact command
are yours to name**; I have not picked one because I cannot check from here
which images are current.

## Cost

Per trial I assume 20 minutes billed: 5 for nodes, 3 for the MiniCluster and
image pull, 5 for three runs, 5 to drain, 2 spare. The real figure is one of
the things being measured; the first trial of each cloud will say whether 20
is right.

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
| GKE management fee | about 6 h x $0.10 (one zonal cluster is reported to be covered by the free tier credit) | $0.60 |
| one e2-standard-2 for the operator | about 6 h x $0.067 | $0.40 |
| **total** | | **about $6.50** |

**Both: about $32.** I would set budget alerts at $60 on AWS and $15 on
Google, and stop if either is reached.

Not in those figures, because I have not verified the prices:

- **Root disks.** One small volume per node for 20 minutes; cents in total.
- **A NAT gateway on AWS.** `eksctl` creates one by default and it is
  charged by the hour whether or not anything runs. Either create the
  cluster with public subnets only, or add its hourly price times the life
  of the cluster.
- **Data transfer** for image pulls: small, and the same for every shape.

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

## Before running

- [ ] Check every price above on the providers' pricing pages.
- [ ] Name the application image and command.
- [ ] Decide on the NAT gateway.
- [ ] Set the two budget alerts.
- [ ] Run one trial of the largest shape on each cloud by hand, read its
      JSON, and correct the 20-minute assumption and the script.

## First session: one trial on AWS

The aim is not data. It is to find out what is wrong with the script and
with the 20-minute assumption, for a dollar or two. The commands are
written from memory of the tools and have not been run; correct them as
you go and keep what you ran.

1. Check the c7i prices and the EKS fee on AWS's own pages. Set a budget
   alert.
2. Create the cluster: EKS in us-east-1 with one managed node group of one
   c7i.large for the operator, and one managed node group per shape
   (`c7i-16xlarge`, `c7i-8xlarge`, `c7i-4xlarge`, `c7i-2xlarge`,
   `c7i-xlarge`) with minimum 0, desired 0, and maximum 1, 2, 4, 8 and 16.
   Give the shape groups a taint or the MiniCluster a node selector, so its
   pods cannot land on the operator's node.
3. Install the Flux Operator as you normally do.
4. Write `minicluster-c7i-16xlarge.yaml`: size 1, your LAMMPS image,
   interactive (so the script can run the application itself), node
   selector for that group, each pod asking for half the node's vCPUs, and
   flux-secretary installed.
5. Run one trial:

   ```sh
   NODES=1 SELECTOR=eks.amazonaws.com/nodegroup=c7i-16xlarge \
   SCALE_UP="eksctl scale nodegroup --cluster packing --name c7i-16xlarge --nodes 1" \
   SCALE_DOWN="eksctl scale nodegroup --cluster packing --name c7i-16xlarge --nodes 0" \
   MINICLUSTER=minicluster-c7i-16xlarge.yaml NAME=packing \
   APP="flux-secretary run -- lmp -in in.reaxff.hns -v x 2 -v y 2 -v z 2" \
   bash hack/packing-trial.sh results/aws/c7i.16xlarge/0.json
   ```

6. Confirm in the console that the group is back at 0 instances.
7. Keep `results/aws/c7i.16xlarge/0.json` and the `0.logs` directory beside
   it. From those the script is fixed, the per-trial time and cost are
   corrected, and the loop over shapes and repetitions is written.

Then the same once on Google with `e2-standard-32`, and only then the full
runs.
