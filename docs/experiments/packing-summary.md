# Instance packing on AWS: provisioning and run time at constant price

**Question.** Within an instance family the price per vCPU is constant, so
a fixed number of cores can be bought as one large instance or many small
ones for the same hourly rate. We measured what the choice costs in
start-up time and in application wall time.

**Method.** We provisioned 64 vCPUs (32 physical cores) of AWS c7i
(Intel Xeon Platinum 8488C, on demand, us-east-1a) as 1, 2, 4, 8 and 16
instances, each at $2.856 per hour in total. Each trial scaled an EKS node
group from zero, started a Flux MiniCluster with the Flux Operator, ran
LAMMPS (ReaxFF, HNS) three times on 32 MPI ranks over TCP, and released
the nodes. We ran five trials per shape, in random order, at each of two
problem sizes. The two differ only in how many times the 304-atom HNS
unit cell is replicated: 16 x 8 x 8 (311,296 atoms, 9,728 per rank) and
8 x 8 x 8 (155,648 atoms, 4,864 per rank). Ranks, time steps and inputs
are otherwise the same, so the smaller problem does half the computation
per rank between the same number of exchanges. c7i was chosen because it offers five sizes at a constant price
per vCPU; the instance families with EFA do not (every size of hpc7a and
hpc7g has the same price), so the comparison is over TCP. All nodes were
held to one availability zone.

**Results.** All 50 trials completed; no request was refused or partially
filled (Figure 1).

![Figure 1](packing-aws.png)

**Figure 1.** Time to ready and LAMMPS wall time for 64 vCPUs of AWS c7i
bought as 1 to 16 instances, each relative to its median on one instance
(given in the legend). Boxes span the quartiles, with a line at the median;
whiskers reach the lowest and highest value. Time to ready, 10 trials per
shape; wall time, 15 runs per shape.

| Instances | Time to ready (s) | Wall time, 311,296 atoms (s) | Wall time, 155,648 atoms (s) |
|---|---|---|---|
| 1 | 107 | 75.0 | 40.0 |
| 2 | 106 | 74.9 | 40.6 |
| 4 | 111 | 72.1 | 41.7 |
| 8 | 116 | 74.5 | 45.9 |
| 16 | 134 | 76.0 | 46.9 |

Medians. Time to ready is from the scaling request until Flux accepts
jobs; wall time is that of the Flux job (launch, set-up and the LAMMPS
loop). The LAMMPS loop time alone is 2.4 to 3.5 s less on every shape.

1. *Start-up.* Up to eight instances were ready within 10 s of a single
   instance. Sixteen instances took 25% longer and varied more (118 to
   168 s).
2. *Wall time.* At the larger problem size, wall time was independent of
   the number of instances (within 4% of one instance). At the smaller
   size it rose by 15% at eight instances and 17% at sixteen.
3. *Source of the slowdown.* The increase is in charge equilibration
   (`fix qeq/reax`), which communicates at every solver iteration: 9.9 s
   on one instance and 18.1 s on sixteen at the smaller size. It also
   increased at the larger size (19.8 s to 26.2 s), where it was offset by
   a faster pair computation on smaller instances (47.3 s to 41.2 s).
4. *Cost.* For the same work, a trial on sixteen instances was billed 12%
   (larger size) and 17% (smaller size) longer than a trial on one.

**Conclusion.** For this application over TCP, splitting a fixed
allocation across more instances costs little at start-up and nothing in
run time when each rank has enough work, and up to 17% in wall time when
it does not. The price list is the same in both cases; the outcome depends
on the work per rank.

**Limitations.** One application at two sizes, one region and zone, two
days, five trials per shape and size. One earlier trial whose nodes
spanned two zones ran about 11% slower than the same shape in one zone.
EFA and Google Cloud have not been measured.

Data: `results/aws`, `results/aws-small`. Details: `packing.md`.
