# Instance packing on AWS and Google Cloud: provisioning and run time at constant price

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
EFA has not been measured.

## Google Cloud

We repeated the larger problem at half the scale on Google: 32 vCPUs (16
physical cores, 16 ranks, 8 x 8 x 8, the same 9,728 atoms per rank) of
e2-standard in us-central1-a as 1, 2, 4, 8 and 16 instances, each at
$1.072 per hour in total, five trials per shape in random order. All 25
trials completed.

![Figure 2](packing-gcp.svg)

**Figure 2.** Time to ready (boxes, as in Figure 1) and wall time for 32
vCPUs of Google, relative to one instance, on one scale: e2-standard
above, c2d-standard ("With one processor", drawn as Figure 1) below. In
the upper panel wall time is one
point per run, coloured by the processors of that trial's nodes: all AMD
EPYC 7B12 (green), AMD with one or two nodes of the older Intel Xeon
(yellow), all or nearly all Intel (red). The rise in wall time follows
the processor, not the number of instances.

| Instances | Time to ready (s) | Wall time (s) | Nodes with the older processor |
|---|---|---|---|
| 1 | 151 | 102.4 | 0 of 5 |
| 2 | 150 | 100.8 | 1 of 10 |
| 4 | 181 | 125.8 | 4 of 20 |
| 8 | 232 | 149.7 | 39 of 40 |
| 16 | 254 | 151.9 | 62 of 64 |

1. *Processor.* At one price, Google supplied an AMD EPYC 7B12 for most
   nodes of the three larger sizes and an older Intel Xeon (2.20 GHz) for
   nearly all nodes of the two smaller.
2. *Wall time.* Run time followed the slowest processor in the job. LAMMPS
   loop times were 88 to 110 s on trials whose nodes were all AMD (1, 2
   and 4 instances), 122 to 145 s when one or two nodes of an otherwise AMD
   job were Intel, and 137 to 165 s on Intel (8 and 16 instances). With the
   processor the same, the number of instances made no difference, as on
   AWS at this work per rank.
3. *Start-up.* Sixteen instances took 68% longer to be ready than one
   (25% on AWS), nearly all of it in starting pods on small nodes, not in
   obtaining them.
4. *Cost.* A trial on sixteen instances was billed 46% longer than a
   trial on one.

On e2 the instance size selects the processor, so the price list hides a
difference of up to 1.8 times in run time, and the effect of packing
alone could not be measured.

**With one processor.** We therefore repeated the ladder on c2d-standard
(32 vCPUs, $1.4528 per hour), at both problem sizes, 50 trials. All
completed, and all 310 nodes were an AMD EPYC 7B13.

The lower panel of Figure 2 shows it.

| Instances | Time to ready (s) | Wall time, 9,728 atoms per rank (s) | Wall time, 4,864 atoms per rank (s) |
|---|---|---|---|
| 1 | 108 | 79.8 | 44.5 |
| 2 | 110 | 81.3 | 46.3 |
| 4 | 119 | 82.2 | 47.2 |
| 8 | 124 | 84.3 | 49.1 |
| 16 | 137 | 86.4 | 50.8 |

Sixteen instances took 27% longer to be ready than one, and ran 8%
(larger problem) and 14% (smaller) longer. The increase is again entirely
in charge equilibration; the pair computation did not change.

## Across the three families

![Figure 3](packing-compare.svg)

**Figure 3.** All runs as distributions, one column per family and one row
per measure, relative to one instance of the same family; a row shares its
scale. e2 wall time is one point per run, coloured by processor as in
Figure 2.

| Sixteen instances against one | AWS c7i | Google c2d | Google e2 |
|---|---|---|---|
| Time to ready | +25% | +27% | +68% |
| Wall time, 9,728 atoms per rank | +1% | +8% | +48% |
| Wall time, 4,864 atoms per rank | +17% | +14% | not run |

With the processor fixed, the two clouds agree: splitting an allocation
across sixteen instances costs about a quarter more start-up time and 8%
to 17% more run time, the latter depending on the work per rank. On c7i a
faster pair computation on smaller instances cancelled that cost at the
larger size; on c2d it did not. Where the provider does not fix the
processor (e2), the instance size changed the run time far more than
packing did.

Data: `results/aws`, `results/aws-small`, `results/gcp`, `results/gcp-c2d`,
`results/gcp-c2d-small`. Details: `README.md`.
