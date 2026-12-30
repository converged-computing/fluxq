# fluxq (Python client)

The Python client for fluxq, shipped in the fluxq repo and versioned with it.
A subcommand dispatcher — room to grow (submit, clusters, …) — with `select`
as the first subcommand.

- `python -m fluxq select …`  (or the `fluxq-select` entrypoint)
- `python -m fluxq prepare …`: carry out an instruction at each site of a fleet (below)

`select` reads the manifest tree (raw container facts) + a cluster snapshot, lets
an agent choose the best container per application (clusters in mind), and writes
one jobspec per app — containment resources + `requires` (software/network)
derived deterministically from the chosen container's linked libraries. It
chooses a container, not a cluster, and does not submit.

```bash
pip install ./client/py[aws]

# offline snapshot:
curl -s http://localhost:8080/v1/clusters > clusters.json
fluxq-select --backend aws --model us.anthropic.claude-sonnet-5 \
  --manifests-dir manifests --clusters clusters.json \
  --goal "run LAMMPS efficiently, GPU where available" --out-dir jobspecs

# or live:
fluxq-select --clusters http://localhost:8080 --manifests-dir manifests
```

GPUs are requested as countable containment; interchangeable interconnects use a
`requires` `anyof`, matched per-subsystem by fluxq.

## prepare

`prepare` has an agent, on your machine, carry out one instruction at each
site: build a program, fetch a dataset, set up an environment. For each site
the agent can read two things, which are apart:

- **the site's state**: what it has, as the graphs it reports (subsystems;
  the agent decides which bear on the instruction, and one may be the site's
  software);
- **your preferences for the site**: how to submit and run work there, in
  your words, written at the site in `~/.fluxq-agent/SITE/preferences.md`
  (where to write and where not to, which queue). See docs/agent.md.

It then writes a shell script, and the script goes as an ordinary signed
job, pinned to that site. What the job wrote comes back with its result. The
agent checks whether it worked, with another job if it must, and reports
what it found. No model runs at a site, and nothing runs there but the jobs.

```bash
pip install ./client/py[claude]          # or [aws] / [gemini]
export FLUXQ_SERVER=https://control.example.org:8443 FLUXQ_KEY=~/.fluxq/user.key FLUXQ_PIN=sha256:...

python -m fluxq prepare \
  --instruction-file prepare-lammps.txt \
  --sites hazel,birch \
  --root /usr/workspace/you/fluxq \
  --cores 16 --duration 3600 --jobs 5 --out prepared
```

The instruction is words (`--instruction "..."` or a file): what to do, and
how to tell that it worked. Nothing about any one kind of work is in the
code; `prepare-lammps.txt` is the build of LAMMPS for the multi-site
experiment. The plan is shown before anything is sent, and each script
again before its job is submitted (`--yes` asks neither).

The client adds two facts to every job and no judgment:

- **The job is at its site**: the site's agent sets `FLUXQ_CLUSTER` in every
  job, and a job that finds another name does nothing.
- **With `--root`, where it runs**: `ROOT/SITE` (also `$FLUXQ_PREFIX`). A
  filesystem is often shared between the clusters of a centre, and what is
  made for one is not for another.

What else holds at a site is yours to say, at the site, in its
`preferences.md`: that nothing is to be written in the home directory, for
one. The agent reads each site's before it writes for that site, and is
told they hold for that site alone. Nothing in the job enforces them, and
with no `--root` a job starts wherever the site starts jobs (on Slurm, where
the site's agent was started), so say where to work.

Whether it worked is what the agent reports. It is told that a job that
ended well has only run, and to check what later jobs will use in a job of
its own, which starts as they will. Every script and what came back is kept,
so what it reports can be read against them.

Left behind, here: `prepared/prepare.json` (each site: worked or not as the
agent reported it and why, its directory, each job and how it ended) and
`prepared/SITE/job-N.sh` and `.log`. The experiment driver
(`scheduling/multi-site/multi.sh` in heuretes-experiments, `PREPARED=prepared/prepare.json`) reads
where each site's build is from the record and writes that into the job,
which finds its own site's by `$FLUXQ_CLUSTER`.

What a site must have for this:

- its agent's policy lets output leave (`"send_output": true` in
  `policy.json`), or the agent cannot see what its scripts print there, only
  how each job ended;
- a job of `--cores` cores and `--duration` seconds within the policy's
  limits (the default policy allows one node for one hour);
- for the agent to read what the site has before it writes, the site's
  subsystems in its agent's directory (its software: `resource-secretary
  inventory software --jgf ~/.fluxq-agent/SITE/subsystems`, see
  docs/agent.md). Without them a script can still look for itself (`module
  avail`) and the agent reads what comes back.
