# First sites: a Flux cluster and a Slurm cluster on the control plane

> **The experiments moved (2026-12-30).** They are no longer in this repository
> under `experiments/`; they are in `heuretes-experiments`, by category. Where
> the notes below name a path, read it as:
>
> | here | in heuretes-experiments |
> |---|---|
> | `experiments/packing`, `experiments/provisioner`, `experiments/repack` | `provisioning/packing`, `provisioning/provisioner`, `provisioning/repack` |
> | `experiments/potpourri` (the mixed-fleet study, `cluster.sh`, `gke.sh`, `control-plane.sh`, `replay/`) | `provisioning/potpourri` |
> | `experiments/potpourri/warm*` | `provisioning/warm` |
> | `experiments/potpourri/multi.sh`, `wait-experiment.sh`, `wait-replay/`, `plot-wait*.py`, `results/multi`; `prepared/` | `scheduling/multi-site` |
> | `experiments/potpourri/peers`, `experiments/potpourri/auction` | `scheduling/peers`, `scheduling/auction` |
> | `experiments/potpourri/oxide*`, `plot-oxide*.py`, `results/oxide*` | `topology/oxide` |
> | `experiments/potpourri/plot-paper.py` | `paper/plot-paper.py` |
> | `experiments/throughput`, `experiments/oxide-sched` | `scheduling/throughput`, `scheduling/oxide-sched` |

Six steps, in order. Each ends with a check; do not go on until it passes.

1. The control plane VM, restarted on the current build.
2. A Flux cluster: a job through its queue, then an allocation and a job in it.
3. A Slurm cluster: the same.
4. Both at once: the control plane chooses between them.
5. A cloud: a provisioner on your machine, for AWS and for Google.
6. Choosing between sites: the policies, and what a site's wait is taken to be.

Nothing listens at a site. The agent on the login node only makes outbound
HTTPS requests to the control plane.

What has and has not been run:

| Part | Status |
|---|---|
| Flux site, queue and allocation | run against real Flux in CI |
| Slurm site, queue and allocation | run against Slurm 22.05 on one node, in a container |
| The agent finding the scheduler itself | run end to end on that Slurm |
| A site asking to join and being let in | run end to end on that Slurm; not yet against the real VM |
| Any of it at a production site | not yet: this is that run |
| The `gcloud` commands in step 1 | from `docs/google-cloud.md`; the update of an existing VM is new |

Where this stands (2026-12-18): the Flux site has joined, reports its
resources, and has accepted jobs into its queue (2.1 to 2.5 are done; the
jobs of 2.6 were accepted and were waiting in the site's queue). Since then
the wait and the ETA changed: both now come only from the site's scheduler.
Neither the VM nor the site has that build yet. To pick up:

1. 1.1 (build) and 1.2 (the VM's binary).
2. Copy the binary to the login node again (2.1), stop the agent there
   (`pkill -u $USER -f '[f]luxq agent run'`) and start it again (2.5). Do
   not run `agent init` again: the agent's directory holds its key and the
   jobs it is watching, and it picks those up.
3. Go on from 2.6.

Commands are for three places, named in each heading: **your machine** (the
checkout that holds `env.sh`), **the VM**, and **the login node**.

---

## 1. The control plane

### 1.1 Build (your machine)

A static binary: it runs on the VM and on a login node with nothing installed.

```bash
cd /home/vanessa/Desktop/Code/fluxq
make        # bin/fluxq (your own client) and bin/fluxq-linux (the VM and login nodes)
```

### 1.2 Start the VM and replace its binary (your machine, then the VM)

```bash
gcloud compute instances start fluxq --zone us-central1-a
gcloud compute scp bin/fluxq-linux fluxq:/tmp/fluxq --zone us-central1-a
gcloud compute ssh fluxq --zone us-central1-a
```

On the VM:

```bash
sudo systemctl stop fluxq
sudo cp /usr/local/bin/fluxq /usr/local/bin/fluxq.before     # to go back, if needed
sudo install -m 0755 /tmp/fluxq /usr/local/bin/fluxq
sudo systemctl start fluxq
sudo systemctl is-active fluxq                               # active
sudo journalctl -u fluxq -n 20 --no-pager
systemctl cat fluxq | grep -- '--public-url'                 # the URL and port, for 1.3
```

The log should end with these lines:

```
hold: backfill
tls: serving with key pin sha256:...
auth: HARDENED — owner k_...
API listening on :8443 (https)
```

The pin must be the one in your `env.sh`. It is kept on the VM's disk, so it
does not change with the binary.

If the service is not active, the new build could not read the old database.
Send me the `journalctl` output. To get going meanwhile, `sudo cp
/usr/local/bin/fluxq.before /usr/local/bin/fluxq` puts the old one back.

`exit` the VM.

### 1.3 Point your client at it (your machine)

`env.sh` has `IP`, `PUB` and `FLUXQ_PIN`. The client also needs the server
URL and your key. Use the port that `--public-url` showed (8443 below).

```bash
source env.sh
export FLUXQ_SERVER=https://$IP:8443
export FLUXQ_KEY=~/.fluxq/user.key        # wherever the key for $PUB is
./bin/fluxq agents
```

**Check:** `agents` prints a table (it may list sites from earlier, as
offline) and no error.

---

## 2. A Flux cluster

Pick a short name for the site. `flux1` is used below.

### 2.1 Put the binary on the login node

```bash
scp bin/fluxq-linux LOGIN:fluxq          # your usual way of copying a file there
```

On the login node, `uname -m` should say `x86_64`. If it says `aarch64` or
`ppc64le`, build again with `GOARCH=arm64` or `GOARCH=ppc64le` and copy that.

### 2.2 Can the login node reach the control plane? (login node)

```bash
IP=...                           # the address in env.sh on your machine
curl -sk -m 10 -o /dev/null -w '%{http_code}\n' https://$IP:8443/v1/jobs ; echo "exit $?"
```

**Check:** it prints `401` and `exit 0`: the control plane answered and
refused an unsigned request. `000` with `exit 28` is a timeout. Run the same
line on your own machine: a timeout there too means the VM is stopped, the
service is down, or the firewall rule does not admit you; `401` there means
the site drops that outbound port, and the fix is on the control plane's side
(serving on 443). Stop and tell me which.

### 2.3 Start at the site: the agent asks to join (login node)

The agent makes its own key here and asks the control plane to let it in.
Nothing secret is brought to the site. The two values it needs are public:
the control plane's address and TLS pin (`IP` and `FLUXQ_PIN` in `env.sh`).

```bash
chmod +x ~/fluxq
export FLUXQ_SERVER=https://IP:8443     # IP from env.sh
export FLUXQ_PIN='sha256:...'           # FLUXQ_PIN from env.sh
~/fluxq agent init --cluster flux1 --allocations --interactive
```

The agent's directory is named for the site: `~/.fluxq-agent/flux1`. Home
is often the same mount on every cluster of a centre, so each site's agent
gets its own directory under one root (`--dir ROOT` changes the root; the
agent is always in `ROOT/NAME`). Later commands find this cluster's agent
by themselves: with no `--cluster`, it is the one that joined from a
machine named like the one you are on, so `fluxq agent run` is the same
command on every cluster and never starts another cluster's agent. Naming
it (`--cluster flux1`, or `export FLUXQ_CLUSTER=flux1`) always works.

It finishes at once:

```
let in. This agent runs only jobs signed by the owner's key, k_...
enrolled as agt_... for cluster "flux1" at https://...
```

That key is yours: the control plane's owner key. If it prints `waiting for
the owner` instead, the VM is on an older build: do 1.2, and this command
finishes by itself once the VM is back.

If it stops with an error instead:

| Error | Cause and fix |
|---|---|
| `missing $FLUXQ_SERVER` or `$FLUXQ_PIN` | the two `export` lines were not run in this shell |
| `missing --principal (an enrollment token is set ...)` | `FLUXQ_ENROLL_TOKEN` is left over from an earlier try: `unset FLUXQ_ENROLL_TOKEN` |
| `join: 404: 404 page not found` | the control plane is an older build: do 1.2 |
| `join: 409 ...` | the name is taken by an agent that joined earlier: use another name, or remove that one on your machine (`./bin/fluxq agents`, then `./bin/fluxq agent revoke --id agt_...`) |
| `already holds an agent` | `--dir` was used before: pick a new directory, or remove it if that agent is not wanted |
| a TLS or pin error | `FLUXQ_PIN` is not the control plane's: compare with `key pin` in the VM's log (1.2) |
| a timeout | 2.2 did not pass |

### 2.4 Check what joined

On your machine:

```bash
./bin/fluxq agents          # flux1 is listed
```

On the login node:

```bash
grep manager ~/.fluxq-agent/flux1/config.json
```

**Check:** `"manager": "flux"`. If it says `slurm`, the login node has no
Flux instance that answers `flux getattr size`, and this is a Slurm site: use
step 3 for it.

`--interactive` asks for the site policy's limits once the agent has joined
(most nodes per job, longest run, most jobs at once, GPUs, queue, bank, and
whether a finished job's output may leave the site) and writes
`~/.fluxq-agent/flux1/policy.json`. Enter keeps each default: one node, one
hour, four jobs at a time, the scheduler's default queue, and output kept at
the site. For the two-node job below answer 2 to the first question, and
answer `y` to the last if you want `fluxq log` to work from your machine.
Without `--interactive` the defaults are written and the file is yours to
edit; the agent reads it again on every pull.

### 2.5 Run the agent (login node)

It must outlive your ssh session, so start it in `tmux` or `screen`, or:

```bash
mkdir -p ~/fluxq-run && cd ~/fluxq-run
nohup ~/fluxq agent run --cluster flux1 > /dev/null 2>&1 &
~/fluxq agent log --cluster flux1
```

The agent keeps its own log, `~/.fluxq-agent/flux1/agent.log`, however it is
started (it also prints it, if you run it in a terminal instead). `fluxq
agent log --cluster flux1` prints the last 40 lines. The first lines
name the scheduler it drives and the control plane it pulls from. Two lines
beginning `wait estimate:` say where the wait it reports comes from:

```
wait estimate: the scheduler has planned a start for 273 of 8740 waiting jobs; the wait reported for a new job is the median it plans for waiting jobs of that size and queue (...)
wait estimate: one node, default queue "pbatch": 1h8m0s
```

The agent models nothing. On Flux the wait for a new job is the median of
the start times the scheduler has planned for waiting jobs of that size in
that queue; on Slurm it is what `sbatch --test-only` answers. A queue with
no planned starts gets no wait at all. `wait estimate: none` means the
scheduler plans nothing: send me the output of
`flux jobs -A --filter=pending -c 20 -o "{queue} {nnodes} {annotations.sched.t_estimate}"`.

### 2.6 A job through the queue (your machine)

```bash
./bin/fluxq agents                                   # flux1 ... ok
./bin/fluxq satisfy --file examples/job-hostname.json
./bin/fluxq submit  --file examples/job-hostname.json
./bin/fluxq jobs                                     # repeat until COMPLETED
./bin/fluxq submit  --file examples/job-hostname-2.json
./bin/fluxq jobs
```

`satisfy` lists the sites that could run the job. WAIT is what the site's
scheduler plans for jobs like it (2.5), or `-` when it plans nothing for
that queue; FREE-NOW and FREE are `-` for a site that reports its own wait.

`jobs` has an ETA column: `in 40m`, `due 3m ago`, or `-`. It is the start
time the site's scheduler has planned for that one job, and `-` until it
plans one. On a busy site the scheduler plans only the jobs near the front
of the queue, so a new job usually shows `-` for a while. One job in full:

```bash
./bin/fluxq job job-0007        # where it is, its id at the site, the wait at offer, the expected start, what happened
```

On a busy production queue these jobs wait as long as anyone's. To see one
finish sooner, name a debug queue in the jobspec and allow it in
`policy.json` (below), or go on to 2.7 while they wait.

If a job does not complete, the NOTE column of `jobs` says why,
`./bin/fluxq events --job job-N --after 0` lists what happened to it step by
step, and `~/fluxq agent log --cluster flux1` on the login node says
what the site did. `./bin/fluxq log job-N` prints the
end of what a finished job wrote (the site sends it when the job ends).

**Check:** both jobs `COMPLETED` on `flux1`, and on the login node
`flux jobs -a` shows them.

Queue and bank names are the site's, so the jobspec names none and the site
does: the first name in the `queues` and `banks` lists of `policy.json` is
where a job that names none is put, and the WAIT shown for the site is the
wait in that queue. Empty lists leave it to the scheduler's default.

```bash
sed -i 's/"queues": \[\]/"queues": ["pdebug"]/' ~/.fluxq-agent/flux1/policy.json
```

The agent reads `policy.json` on every pull, so no restart is needed; its
log says `a job that names no queue or bank is put in queue "pdebug" ...`.

### 2.7 An allocation, and a job inside it

On the login node (add `--queue NAME --bank NAME` if the site needs them):

```bash
~/fluxq agent alloc --cluster flux1 --name a --nodes 2 --time 30m
~/fluxq agent allocs --cluster flux1            # pending, then: active, 29m left
```

You do nothing more at the site. When the site starts the allocation the
running agent sees it and reports it; how long that takes is the site's queue.

On your machine:

```bash
./bin/fluxq agents          # a row under flux1: flux1.a, owned, "ok, 29m left"
./bin/fluxq submit --file examples/job-hostname-2.json
./bin/fluxq jobs
```

**Check:** the new job is `COMPLETED` with cluster `flux1.a`, not `flux1`.

One thing to watch: the agent reaches the allocation's Flux instance from
the login node, which on most sites goes over ssh to the allocation's first
node. If `agent.log` repeats `cannot reach its scheduler yet`, that path is
closed; send me the line.

Give it back when done (login node):

```bash
~/fluxq agent release --cluster flux1 --name a
```

Leave the agent running for step 4.

---

## 3. A Slurm cluster

The same steps with another name (`slurm1` below) and another agent
directory. Only the differences are written out.

### 3.1 to 3.4

As 2.1 to 2.4 with the other name: copy the binary, run the `curl` check from
this login node, then on the login node

```bash
chmod +x ~/fluxq
export FLUXQ_SERVER=https://IP:8443     # IP from env.sh
export FLUXQ_PIN='sha256:...'           # FLUXQ_PIN from env.sh
~/fluxq agent init --cluster slurm1 --allocations
```

It finishes by itself, as in 2.3.

Back on the login node:

```bash
grep manager ~/.fluxq-agent/slurm1/config.json
sed -i 's/"max_nodes": 1/"max_nodes": 2/' ~/.fluxq-agent/slurm1/policy.json
```

**Check:** `"manager": "slurm"`.

### 3.5 Run the agent (login node)

Start it from a scratch directory. Slurm writes each job's output to
`slurm-<id>.out` in the directory the agent was started from.

```bash
mkdir -p ~/fluxq-run && cd ~/fluxq-run
nohup ~/fluxq agent run --cluster slurm1 > /dev/null 2>&1 &
~/fluxq agent log --cluster slurm1
```

### 3.6 A job through the queue (your machine)

```bash
./bin/fluxq agents
./bin/fluxq submit --site slurm1 --file examples/job-hostname.json
./bin/fluxq submit --site slurm1 --file examples/job-hostname-2.json
./bin/fluxq jobs
```

`--site` keeps these off `flux1`, which is still connected.

**Check:** both `COMPLETED` on `slurm1`; on the login node
`~/fluxq-run/slurm-<id>.out` holds one host name, then two.

Most Slurm sites want an account, and many a partition. Without them
`sbatch` refuses the job and the job's NOTE carries its message. Then:

- in the jobspec: `"attributes": {"system": {"queue": "PARTITION", "bank":
  "ACCOUNT", "duration": 60, ...}}` (queue becomes `--partition`, bank
  becomes `--account`);
- in `~/.fluxq-agent/slurm1/policy.json`: the same names in `"queues"` and
  `"banks"`;
- restart the agent (`pkill -u $USER -f 'fluxq agent run'`, then the `nohup`
  line again).

### 3.7 An allocation, and a job inside it

On the login node:

```bash
~/fluxq agent alloc --cluster slurm1 --name a --nodes 2 --time 30m   # plus --queue PARTITION --bank ACCOUNT if needed
~/fluxq agent allocs --cluster slurm1
squeue --me                       # a job named fluxq-a holding two nodes
```

On your machine, once `./bin/fluxq agents` shows `slurm1.a` as `ok`:

```bash
./bin/fluxq submit --site slurm1.a --file examples/job-hostname-2.json
./bin/fluxq jobs
```

**Check:** `COMPLETED` with cluster `slurm1.a`. On the login node,
`squeue --me` still shows only `fluxq-a` (the job ran as a step of it, not as
a job of its own), and `ls ~/.fluxq/steps/*/*/` has a `.exit` file holding
`0`.

This is the least tested part. What to look for if it fails:

| What you see | What it means |
|---|---|
| `agent alloc` fails mentioning `--exclusive` | the site does not allow whole-node jobs this way; send me the message |
| the job stays `RUNNING` and no `.exit` file appears | the step's `srun` is waiting or was killed; `ps -u $USER \| grep srun` on the login node, and send me `agent.log` |
| the job fails at once with a `srun` error | the options a step needs differ here; the script is `~/.fluxq/steps/*/*/*.sh`, send me it and the error |
| the allocation shows `over` early | the site ended the holding job; `scontrol show job ID` says why |

Give it back when done:

```bash
~/fluxq agent release --cluster slurm1 --name a
```

---

## 4. Both at once

Both agents running, no allocations held. On your machine:

```bash
./bin/fluxq agents                                       # flux1 and slurm1, both ok
./bin/fluxq satisfy --file examples/job-hostname.json    # both listed, each with its wait
for i in 1 2 3 4 5 6; do ./bin/fluxq submit --file examples/job-hostname.json; done
./bin/fluxq jobs
```

Where a site's `policy.json` lists more than one queue, `satisfy` also prints
the site's wait in each, under the table; a job that names no queue goes to
the first one listed. `./bin/fluxq satisfy --json --file ...` prints the same
answer as JSON (each site's `queues` with its `est_wait_s`), for a program
that chooses a site and a queue.

**Check:** every job `COMPLETED`, each on the site `satisfy` showed the
shorter wait for at the time. With both queues empty they may all go to one
site; that is correct. `./bin/fluxq events --job job-N --after 0` shows where a
job was offered and what the site answered.

Then one more, with an allocation on either site (2.7 or 3.7): submit again
and confirm the job goes to the allocation ahead of both shared queues.

---

## 5. A cloud: a provisioner on your machine

A provisioner is an agent that creates the instances a job runs on, and
lets them go when the job is over. It runs where your cloud credentials
are: your machine. It joins the control plane the way a site does, with the
address and the pin.

What stands in the cloud is a Kubernetes cluster with node groups at zero
(`experiments/potpourri/cluster.sh` for AWS, `gke.sh` for Google). The
provisioner scales a group up for a job and to zero after it.

| Part | Status |
|---|---|
| AWS (EKS node groups) through a provisioner | run on AWS, 2026-12-14, with the control plane on the same machine |
| Google (GKE node pools) through a provisioner | **never run on Google**; reviewed against Google's API documentation 2026-12-18 |
| A provisioner joining a control plane elsewhere with the pin | run end to end with a stand-in cloud (`make provisioner-e2e`) |

### 5.1 AWS (your machine)

```bash
cd experiments/potpourri
bash cluster.sh status          # the cluster is up, every study group at 0 (else: bash cluster.sh up)
bash cluster.sh settings        # writes cloud-aws.json: the cluster, its 16-core types, today's prices
cd ../..
source env.sh; export FLUXQ_SERVER=https://$IP:8443
./bin/fluxq agent init --cluster aws --provisioner --cloud experiments/potpourri/cloud-aws.json --interactive
```

`--interactive` asks the limits, and then what this agent may create: which
instance types, how many at once, the most a job's instances may cost an
hour, and the most that may be spent on one job. Enter keeps each default.
Without an answer to those it may create nothing.

```bash
./bin/fluxq agent check --cluster aws     # looks, changes nothing: the groups, their sizes, the prices
nohup ./bin/fluxq agent run --cluster aws > /dev/null 2>&1 &
./bin/fluxq agent log --cluster aws
./bin/fluxq agents                         # aws, manager provisioner, ok
```

**Check:** `agent check` lists every node group with a price and `NODES NOW`
0, and ends with "the cluster serves MiniClusters".

```bash
./bin/fluxq satisfy --file examples/job-hostname.json     # aws is listed, with a PRICE
./bin/fluxq submit --site aws --file examples/job-hostname.json
./bin/fluxq jobs
```

**Check:** the job goes `PENDING` ("asking eks ... for 1 x ..."), then
`COMPLETED`, in three to five minutes. `bash experiments/potpourri/cluster.sh
status` afterwards shows every group back at 0. `~/.fluxq-agent/aws/tries.jsonl`
has one line, `"outcome":"delivered"`, with what it cost.

### 5.2 Google (your machine)

```bash
gcloud auth application-default login     # the provisioner uses these credentials
cd experiments/potpourri
bash gke.sh up                            # the cluster, pools at 0, what a fleet's end needs
bash gke.sh settings                      # writes cloud-google.json (on-demand prices; SPOT="type=price ..." adds Spot pools)
cd ../..
./bin/fluxq agent init --cluster google --provisioner --cloud experiments/potpourri/cloud-google.json --interactive
./bin/fluxq agent check --cluster google
```

**Check, and the first place this can fail:** `agent check` lists the pools
(`c2d-standard-32`, `n2-standard-32`, and their `-spot` twins) with `MOST` 4.
If it lists none, the pools do not carry the `fluxq-max` label or their
instance groups were not found: send me its output.

```bash
nohup ./bin/fluxq agent run --cluster google > /dev/null 2>&1 &
./bin/fluxq submit --site google --file examples/job-hostname.json
./bin/fluxq agent log --cluster google
```

This is the first run on Google. Where to look if it does not complete:

- **The request is refused at once, with a 403 that names a quota project or
  `serviceusage.services.use`.** The Cloud Scheduler call (which sets the
  pool back to zero at the fleet's last minute) was not allowed. No
  instances were asked for. Send me the line.
- **Nodes come and the job never starts.** `kubectl --context
  gke_PROJECT_us-central1-a_potpourri get pods,miniclusters -A`.
- **After the job:** `bash experiments/potpourri/gke.sh status` must show
  every pool's group at `targetSize` 0. If one is not, `bash gke.sh zero`,
  and tell me.
- **Once, by hand,** see that the safety net works: `gcloud scheduler jobs
  run fluxq-fleet-end-POOL --location us-central1`, then look at the job's
  last attempt in the console. It should succeed (and do nothing, the pool
  being at 0).

Prices: `c2d-standard-32` is Google's listed on-demand price for Iowa.
`n2-standard-32` is from two price trackers that agree; Google's own page
could not be read when this was written. Both are in
`experiments/potpourri/prices-google.json`. A job's dollars are worked out
from these, so they are estimates of the bill, not the bill.

The same job runs at an HPC site and in a cloud only if both have its
program. `job-hostname.json` runs anywhere. A job that asks for fewer cores
a node than any instance type has runs on a larger type; one that asks for
exactly a type's cores runs on that type only.

### 5.3 Nodes kept warm, or let go at once

By default a fleet's nodes go the moment its job is over, and every job
waits for its own instances to start. `keep_warm` in the cloud's settings
keeps them for the next job instead, as a cluster autoscaler does:

```bash
WARM=5m bash cluster.sh settings     # or gke.sh; writes "keep_warm": "5m" into node_groups
```

or, for an agent that has already joined, add `"keep_warm": "5m"` to
`node_groups` in `~/.fluxq-agent/NAME/provisioner.json` and restart it.
`agent check` says which it is.

| | Run on AWS and Google 2026-12-20, except the second line, which is new and **not yet run on a cloud** |
|---|---|
| A job asks for the type that is warm, as many nodes or more | it takes them at once, and is billed from then |
| A job asks for fewer | it keeps as many as it asks for and starts on them at once; the rest are closed to work and removed by name (until 2026-12-20 all were let go first, which made the job slower than a cold one) |
| Nobody asks in time | the nodes are scaled to zero when the time is up |
| The agent is gone | the provider takes them back two minutes after their time |
| A fleet of two types, or one that did not come whole | never kept |

Whether or not nodes are kept: when a fleet's nodes are let go they are
first closed to work (cordoned) and removed from their group by name, so the
next job's nodes are asked for at once and no job is put on a node that is
leaving. Until 2026-12-20 the next job waited for the old nodes to be gone,
which about doubled a cold start that followed another job. This needs your
cloud account to be allowed to remove one instance of a group
(`autoscaling:TerminateInstanceInAutoScalingGroup` on AWS;
`compute.instanceGroupManagers.update` on Google) and your Kubernetes user to
change a node, which the claim label already needed.

The minutes nodes stand warm are paid for and are on no job's bill. Each
warm spell is one line of `~/.fluxq-agent/NAME/requests/warm.jsonl`
(seconds, dollars, how it ended). `fluxq agent giveback` lets warm nodes go
too.

**Check on a cloud:** two hostname jobs a minute apart. The first takes
minutes, the second seconds; `warm.jsonl` has a line that ends `"taken by
..."`; five minutes after the second, `cluster.sh status` shows the group
at 0 and `warm.jsonl` a line that ends `"its time was up"`.

### 5.4 The experiment: warm or cold, on both clouds

`experiments/potpourri/warm.sh` runs the same stream of jobs to each cloud
twice, cold and then warm, and prints one table. It uses a control plane of
its own on your machine (the VM's is not touched) and its own agents. Any
number of agents can run on one machine; only a second provisioner for the
*same* cluster is a problem (both would scale its node groups), so stop the
ones you started in 5.1 or 5.2 first.

```bash
cd experiments/potpourri
bash cluster.sh status && bash cluster.sh settings    # AWS: up, groups at 0, cloud-aws.json
bash gke.sh status && bash gke.sh settings            # Google: the same, cloud-google.json
DRY=1 bash warm.sh                                    # a stand-in cloud, four minutes, spends nothing
printf '4 32 16 16 0\n' > /tmp/largest.txt
WORKLOAD=/tmp/largest.txt ARMS=cold bash warm.sh      # the largest job once on each cloud: about 10 minutes
bash warm.sh                                          # the experiment: about an hour and a half
```

The jobs are in `warm-workload.txt`: eight LAMMPS runs (ReaxFF HNS) on 1, 2
and 4 nodes of one type a cloud (`c7a.4xlarge`, `c2d-standard-32`), at
three problem sizes, so that a fleet is up from one to five minutes. Their
order makes the next job ask for as many nodes as are warm, for more, for
fewer, and once come after they have gone. Only the smallest size has been
timed (80 s on AWS); the largest has never run, which is what the second
command is for, and it is also Google's first job.

`WORKLOAD=FILE` is another stream, `JOBS=N` its first N lines, `GAP=S` one
gap for all, `WARM`, `AWS_TYPE` and `GOOGLE_TYPE` the rest. `JOB=hostname`
only checks that a cloud works. Ctrl-C stops the agents and gives back what
they hold. Results are in `results/warm/<time>/`; `bash warm.sh summary DIR`
prints the tables again: one line a job (how long it waited for nodes,
whether they were warm, what it was billed), then a line an arm.
`python3 warm-figure.py results/warm/<time> warm-or-cold-<label>.svg` draws the run:
each job's time cold and warm, split into waiting for nodes, starting and
running, and the time and dollars of all jobs together.

The run of 2026-12-20 (`results/warm/README.md`: run-1) is that. What
comes next uses three other streams, each with `WARM=2m`, in this order:

```bash
WORKLOAD=warm-rehearse.txt WARM=2m bash warm.sh    # 4 jobs an arm: about 25 minutes, $3
bash warm.sh summary results/warm/<time>           # the tables again
WORKLOAD=warm-cases.txt WARM=2m bash warm.sh       # 21 jobs an arm: about 3 hours, $20
WORKLOAD=warm-validate.txt WARM=2m bash warm.sh    # 14 jobs an arm: about 2 hours, $12
```

The rehearsal is the first time the changes of 2026-12-21 (5.3) meet a
cloud. In its tables: in the cold arms, jobs 2 to 4 have a WAIT about
that of job 1 (not twice it); in the warm arms, job 2 says `were warm (2
more let go)` with a WAIT of seconds, job 3 `some warm, some asked for`,
job 4 `were warm`. A job that FAILED with "could not be let go" means the
account may not remove an instance from a group (5.3). Go on to the cases
only when it reads so.

`python3 warm-model.py results/warm/<cases run>` prints what each case
took on each cloud; with `--check results/warm/<validation run>` it
replays that run's jobs from the cases and sets the result against what
happened; with `--curve out.svg` it draws time saved and dollars added
against how far apart jobs come, for nodes kept 2, 5 and 10 minutes.

**Check afterwards:** `bash cluster.sh status` and `bash gke.sh status` show
every group at 0.

---

## 6. Choosing between sites

How the control plane chooses is set when it starts (`fluxq serve`, in the
VM's unit file), and can be changed while it runs, from your machine:

```bash
./bin/fluxq rule                                   # the rule in force
./bin/fluxq rule set --scorer wait                 # change it; what is not named goes to its default
./bin/fluxq rule set --scorer wait --unknown-wait none --forget
```

`--forget` also drops what the control plane learned of every site from the
work it sent there (waits and trust). A change holds until the service
restarts, when it goes back to the unit file's. To change it for good: edit
`/etc/systemd/system/fluxq.service`, `sudo systemctl daemon-reload && sudo
systemctl restart fluxq`. Sites stay joined and jobs are kept either way.

| `--scorer` | A job goes to |
|---|---|
| `default` | the best fit, less a penalty for the wait expected |
| `wait` | the soonest expected start, nothing else |
| `cost --wait-value N` | the least price plus N for each hour of waiting (0: the cheapest) |
| `spread` | the site with the fewest of our jobs not yet started |
| `random` | any site that could run it: the baseline |
| `first` | the first that could run it, in a fixed order |

The wait a site is ranked on, in `satisfy`:

- `WAIT` is what the site's scheduler says. Many say nothing: a cloud does
  not know, and a scheduler plans no start for a job far down its queue.
- `LEARNED` is the control plane's own estimate, from how long the jobs it
  sent there took to start. It is kept for every site, used or not.
- `EXPECT` is what the ranking used, and the line under the table says where
  it came from.
- `OUT` is how many jobs we have sent there that have not started.

| Flag | |
|---|---|
| `--unknown-wait learn` (default) | a site that states no wait is ranked on `LEARNED`; if no job has started there yet, on what was learned at the other sites |
| `--unknown-wait none` | it is ranked as having no wait (how it was before) |
| `--unknown-wait last` | it is ranked after every site with a wait |
| `--unknown-wait 10m` | it is taken to wait that long |
| `--wait-from learned` | `LEARNED` is used for every site, whatever the site says |
| `--explore 1` | a site little is known of is ranked on a wait it may well beat, so that it is tried |

Two things hold under every policy:

- A site where a job of ours has sat for an hour without starting is ranked
  on at least an hour.
- A site that has as many of our jobs as it takes at once (its
  `max_active_jobs`) is not offered another. The job goes elsewhere, or
  waits here until one ends. `fluxq jobs` shows it as `waiting: NAME (full:
  ...)`.

To see a policy at work without a site or a cloud: `make burst-test` sends
twelve jobs at once to two stand-in sites under each policy and prints where
they went.

### 6.1 The experiment: one stream of jobs, every site, a rule at a time

`experiments/potpourri/multi.sh` sends the same stream of LAMMPS jobs
(`multi-workload.txt`, 24 jobs on 1, 2 and 4 nodes) under each rule in turn
and writes down where each job went, how long it waited and ran, and what it
cost. It is only a client: the control plane is running, every site is `ok`
in `fluxq agents`, and each HPC site has `lmp` on its agent's PATH and the
HNS input files in the directory its agent runs from.

```bash
cd experiments/potpourri
# 1. One job of each size, alone, at each site: does it run, and how long.
HPC="corona tioga dane" CLOUDS="aws google" bash multi.sh qualify
# 2. The arms, one after another: a burst of 24 jobs under each rule.
HPC="corona tioga dane" CLOUDS="aws google" bash multi.sh run
```

`JOB=hostname JOBS=4` checks the sites and the script without LAMMPS.
`ARMS` chooses the arms (`home cost wait default spread`, and `wait-none`),
`PATTERN=trickle GAP=90` sends a job every 90 s instead of all at once,
`REPS=3 SHUFFLE=1` runs each arm three times in a random order, `LIMIT` is
the seconds a run may take (3600), after which what is not over is cancelled
and counted as not done. Before each arm the script sets the rule with
`--forget`, and refuses to start while any job of yours is still under way.
`home` lets only the HPC sites take a job. Results are in
`results/multi/<time>/`; `bash multi.sh summary DIR` prints the tables again.
Ctrl-C cancels what the run submitted.

---

## When you are done

```bash
# each login node
~/fluxq agent allocs --cluster NAME       # nothing left active
pkill -u $USER -f 'fluxq agent run'             # the agent, or end the tmux session

# your machine
gcloud compute instances stop fluxq --zone us-central1-a
gcloud compute instances describe fluxq --zone us-central1-a --format='value(status)'   # TERMINATED
```

A stopped VM costs only its disk. Enrolled sites and jobs are kept on that
disk.

Nothing is enrolled twice. Next time: start the VM, start each agent with
the same `nohup` line, and submit.

## What I need back

For anything that did not match a **Check**:

- the command and what it printed;
- the job's row in `./bin/fluxq jobs` and `./bin/fluxq events --job job-N --after 0`;
- `~/fluxq agent log --cluster NAME` from that site.

And for step 4, the `satisfy` output and `./bin/fluxq jobs` after the six
jobs. Those are the first real numbers for the paper's demonstration.
