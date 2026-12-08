# A control plane on Google Cloud

One small VM running `fluxq serve` in hardened mode, reachable by your site
agents and by you. Everything the control plane must remember (the queue, the
enrolled agents, its TLS key) lives on the VM's disk, so the VM can be stopped
and started again without re-enrolling anything.

> These steps have not yet been run end to end on Google Cloud. The fluxq
> commands are the ones `make agent-e2e` checks on every pull request; the
> `gcloud` commands are the part to watch.

You need the `gcloud` CLI logged in (`gcloud auth login`) and a project with
billing and the Compute Engine API enabled.

```bash
export PROJECT=my-project        # yours
export ZONE=us-central1-a
export REGION=us-central1
export PORT=8443
gcloud config set project "$PROJECT"
```

## 1. Your key (on your machine)

```bash
# A static client: no Fluxion, no shared libraries, runs anywhere. (A binary
# built with `make fluxion` or `make all` in the devcontainer links
# libreapi_cli.so and will not start outside it.)
CGO_ENABLED=0 go build -o bin/fluxq ./cmd/fluxq
./bin/fluxq key generate --out ~/.fluxq/user.key
export FLUXQ_KEY=~/.fluxq/user.key
# note the public key it prints: ed25519:...
export PUB='ed25519:...'
```

## 2. A fixed address, a firewall rule, a VM

Reserve the address first. The control plane's URL is written into every
enrollment token and every agent's configuration, and requests are signed for
it, so an address that changes on every restart is a chore (see "Moving to a
new address" below; a DNS name in `--public-url` avoids the question).

```bash
gcloud compute addresses create fluxq-ip --region "$REGION"
export IP=$(gcloud compute addresses describe fluxq-ip --region "$REGION" --format='value(address)')

gcloud compute firewall-rules create fluxq-allow \
    --allow "tcp:$PORT" --target-tags fluxq \
    --source-ranges 0.0.0.0/0        # or the address ranges of your sites and yourself

gcloud compute instances create fluxq \
    --zone "$ZONE" --machine-type e2-small \
    --image-family debian-12 --image-project debian-cloud \
    --address "$IP" --tags fluxq
```

## 3. Install and start the control plane

A static binary needs nothing on the VM. It uses the built-in `sim` matcher;
a site agent's cluster is scheduled by the site's own Flux, so that is enough
for this walkthrough.

```bash
# The static binary from step 1 is the server too, if your machine is
# linux/amd64 like the VM. Otherwise build one for it:
#   CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o bin/fluxq-linux ./cmd/fluxq
gcloud compute scp bin/fluxq fluxq:/tmp/fluxq --zone "$ZONE"
```

On the VM (`gcloud compute ssh fluxq --zone "$ZONE"`), with `PUB`, `IP` and
`PORT` set as above:

```bash
# These are written into the unit file below; a new ssh session has none of
# them, and an empty one leaves a service that cannot start.
export PUB='ed25519:...' IP=... PORT=8443
: "${PUB:?} ${IP:?} ${PORT:?}"

sudo install -m 0755 /tmp/fluxq /usr/local/bin/fluxq
sudo useradd --system --home /var/lib/fluxq --create-home --shell /usr/sbin/nologin fluxq

sudo tee /etc/systemd/system/fluxq.service >/dev/null <<EOF
[Unit]
Description=fluxq control plane
After=network-online.target
Wants=network-online.target

[Service]
User=fluxq
ExecStart=/usr/local/bin/fluxq serve \\
    --owner-key $PUB \\
    --tls-auto /var/lib/fluxq/tls \\
    --public-url https://$IP:$PORT \\
    --addr :$PORT \\
    --queue sqlite --dsn file:/var/lib/fluxq/q.db?_txlock=immediate \\
    --matcher sim
Restart=on-failure

[Install]
WantedBy=multi-user.target
EOF

sudo systemctl daemon-reload
sudo systemctl enable --now fluxq
sudo systemctl is-active fluxq                 # active
sudo journalctl -u fluxq | grep 'key pin'      # the TLS pin: sha256:...
```

If it is not active, `sudo journalctl -u fluxq -n 30` says why, and
`systemctl cat fluxq` shows the command line it was given.

The service is enabled, so it starts again whenever the VM boots.

## 4. Point your client at it (on your machine)

Three settings make a terminal a client of this control plane. Write them to
a file once, and `source` it in any terminal you want to work from:

```bash
mkdir -p ~/.fluxq
cat > ~/.fluxq/client.env <<EOF
export FLUXQ_KEY=$HOME/.fluxq/user.key
export FLUXQ_SERVER=https://$IP:$PORT            # exactly the --public-url
export FLUXQ_PIN='sha256:...'                    # from the log line above
EOF

source ~/.fluxq/client.env
./bin/fluxq agents                             # an empty list: it answers, and only to you
```

Every client command below assumes that file has been sourced in the terminal
it is typed in. (`--server URL` on a command does the same as `FLUXQ_SERVER`.)

## 5. Enroll a site and submit work

This is the README's "Site agents" walkthrough from step 3 on.

```bash
./bin/fluxq enroll --cluster hazel --manager flux --allocations
# prints a single-use token (fqe1....), good for 15 minutes
```

On the site's login node, inside or beside a Flux instance:

```bash
export FLUXQ_ENROLL_TOKEN='fqe1....'
fluxq agent init --dir ~/.fluxq-agent --cluster hazel --principal 'ed25519:...'
unset FLUXQ_ENROLL_TOKEN
$EDITOR ~/.fluxq-agent/policy.json             # the site's limits; review them
$EDITOR ~/.fluxq-agent/agent.yaml              # how the agent runs; every option is there, commented out
fluxq agent run --dir ~/.fluxq-agent           # leave it running
```

Back on your machine:

```bash
./bin/fluxq agents                          # hazel, status ok
./bin/fluxq satisfy --file examples/job-hostname.json
./bin/fluxq submit  --file examples/job-hostname.json
./bin/fluxq jobs                            # ... COMPLETED
```

## A site on your own machine

You do not need an HPC centre to try this: a Flux test instance on your laptop
is a real site as far as the control plane can tell, and the agent only makes
outbound requests, so nothing has to reach your machine. The agent drives Flux
and nothing else today, so the machine needs `flux` (the devcontainer has it).

On your machine, invite a second site:

```bash
./bin/fluxq enroll --cluster laptop --manager flux --allocations   # fqe1....
```

This takes two terminals: one is the site, the other is you.

**Terminal 1, the site.** In the devcontainer, in the repository (the static
`bin/fluxq` from step 1 runs there too):

```bash
flux start --test-size=4          # a shell inside a four-node instance; run the rest there
flux resource list                # what the agent is about to report
echo "$FLUX_URI"                  # where this instance is, for a second terminal

export FLUXQ_ENROLL_TOKEN='fqe1....'
./bin/fluxq agent init --dir /tmp/laptop-agent --cluster laptop --principal 'ed25519:...'
unset FLUXQ_ENROLL_TOKEN
./bin/fluxq agent run --dir /tmp/laptop-agent      # stays in the foreground; Ctrl-C stops it
```

How the agent runs is set in `/tmp/laptop-agent/agent.yaml`, which `agent init`
wrote with every option commented out; see [agent.md](agent.md).

The token carries the control plane's URL and TLS pin, so the agent needs
neither `FLUXQ_SERVER` nor `FLUXQ_PIN`.

**Terminal 2, you.** Any terminal on the machine that holds your key:

```bash
source ~/.fluxq/client.env
./bin/fluxq agents                                 # laptop, status ok
./bin/fluxq satisfy --file examples/job-hostname.json
./bin/fluxq submit  --file examples/job-hostname.json
./bin/fluxq jobs                                   # ... COMPLETED, cluster laptop
```

To see the job in Flux itself while the agent holds terminal 1, open another
devcontainer terminal and point `flux` at the instance, with the URI that
terminal 1 printed:

```bash
FLUX_URI='local:///tmp/flux-.../local-0' flux jobs -a
```

Ctrl-C in terminal 1 stops the agent, and `exit` there ends the Flux instance;
the control plane then shows `laptop` as offline. To carry on later, `flux
start --test-size=4` and `agent run` again: no new token, no `agent init`.

### Submitting again, any time later

Nothing is set up twice. With the control plane up and the site's agent
running, this is the whole of it, from a new terminal on your machine in the
repository:

```bash
source ~/.fluxq/client.env                         # key, server, pin
./bin/fluxq agents                                 # is the site there? laptop ... ok
./bin/fluxq submit --file examples/job-hostname.json    # prints the job id: job-0002
./bin/fluxq jobs                                   # every job and its state
./bin/fluxq job job-0002                           # one job in full
./bin/fluxq log job-0002                           # what happened to it, step by step
```

If `agents` shows the site as offline, start it again first. In the
devcontainer:

```bash
flux start --test-size=4
./bin/fluxq agent run --dir /tmp/laptop-agent      # no token, no `agent init`
```

A job submitted while the site is paused is not lost: it waits and runs when
the site is resumed. (`/tmp` does not survive a rebuild of the devcontainer;
if `/tmp/laptop-agent` is gone, enroll the site again under a new token.)

### Where the resources come from

Nobody writes them down. Each time it pulls, the agent asks its Flux instance
what it has (`flux resource R`) and sends that to the control plane, which
plans against it: four nodes with your machine's cores for the instance above,
the real machine at a real site. Change the instance (`--test-size=8`) and the
next pull reports the change.

What you do write is the upper limit on a job, in the agent's `policy.json`
at the site: `max_nodes`, `max_walltime_s`, `max_active_jobs`,
`max_cores_per_node`, `max_gpus_per_node`, and the queues and banks a job may
name. `agent init` writes a cautious one (one node, one hour, four jobs at a
time), and the agent refuses a job over those limits however large the site
is. Raise `max_nodes` there to run a multi-node job.

## Stopping it and starting it again

```bash
gcloud compute instances stop  fluxq --zone "$ZONE"
gcloud compute instances start fluxq --zone "$ZONE"
```

What makes this safe:

- **The disk is kept** while the VM is stopped, and with it `/var/lib/fluxq`:
  the sqlite database (jobs and enrolled agents) and the TLS key. The pin does
  not change, so neither your `FLUXQ_PIN` nor any agent's needs touching.
- **The address is reserved**, so the URL agents were enrolled with still
  works. Without `--address` the VM would come back on a new address, and you
  would follow "Moving to a new address" below.
- **systemd starts `fluxq serve` at boot.**
- **Agents wait.** While the control plane is down an agent keeps retrying,
  and carries on when it answers again; jobs already running at a site keep
  running there. `make agent-e2e` restarts the control plane mid-run and
  checks exactly this.

What to expect while it is stopped: nothing new is scheduled, and work that
was offered but not yet collected may expire and be planned again once it is
back. A stopped VM costs nothing for CPU, but the disk and the reserved
address are still billed (a reserved address costs more while unattached to a
running VM).

Do not delete the VM's disk, or `/var/lib/fluxq`, unless you mean to start
over: a new TLS key is a new pin, and every agent would have to be enrolled
again.

## Moving to a new address

The address is not part of anyone's identity. Agents and your client trust the
control plane by its TLS key pin, and it trusts agents by their keys; both
survive a change of address as long as `/var/lib/fluxq` is kept. Nothing is
re-enrolled:

1. On the VM, change `--public-url` in `/etc/systemd/system/fluxq.service` to
   the new address, then `sudo systemctl daemon-reload && sudo systemctl
   restart fluxq`. The control plane only accepts requests signed for that
   host, so this comes first.
2. At each site, change `"url"` in `~/.fluxq-agent/config.json` and restart
   `fluxq agent run`. The pin in that file stays as it is.
3. On your machine, use the new address in `--server`.

Until step 2 is done at a site its agent keeps retrying the old address and
its cluster shows as offline; nothing is lost. With a DNS name in
`--public-url`, a new address is one DNS record and none of these steps.

## Pausing a site

At the site, `fluxq agent pause --dir ~/.fluxq-agent` stops the running agent
taking new work from its next pull on, without stopping it: jobs already there
keep running and are still reported, and `fluxq agents` shows the site as
paused. `fluxq agent resume --dir ~/.fluxq-agent` carries on.

## Tearing it down

```bash
gcloud compute instances delete fluxq --zone "$ZONE"
gcloud compute firewall-rules delete fluxq-allow
gcloud compute addresses delete fluxq-ip --region "$REGION"
```
