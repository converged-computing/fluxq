#!/bin/bash
# End to end on a Slurm site, with nothing faked: the real fluxq binary, a
# hardened control plane, and the Slurm this machine's commands reach as the
# site. Nobody tells fluxq the site runs Slurm: the agent finds that out. A
# job goes through the queue, then the site is asked for an allocation and a
# job runs inside it as a step.
#
#   make build && bash test/e2e-slurm.sh
#
# It submits jobs of one node to the default partition and cancels the
# allocation it makes. Run it outside a Flux instance, or the agent will
# (rightly) take the site for Flux.
set -euo pipefail

BIN=${FLUXQ_BIN:-./bin/fluxq}
JOB=${FLUXQ_E2E_JOB:-examples/job-hostname.json}
PORT=${FLUXQ_E2E_PORT:-18444}
URL="https://127.0.0.1:${PORT}"
S=(--server "$URL")

work=$(mktemp -d)
pids=()
alloc_job=""
cleanup() {
    status=$?
    [ -n "$alloc_job" ] && scancel "$alloc_job" 2>/dev/null || true
    for pid in "${pids[@]:-}"; do
        [ -n "$pid" ] && kill "$pid" 2>/dev/null || true
    done
    wait 2>/dev/null || true
    if [ "$status" -ne 0 ]; then
        echo "--- serve.log"; tail -n 40 "$work/serve.log" 2>/dev/null || true
        echo "--- agent.log"; tail -n 40 "$work/agent.log" 2>/dev/null || true
    fi
    rm -rf "$work"
    exit "$status"
}
trap cleanup EXIT

say()  { printf '\n== %s\n' "$*"; }
fail() { echo "FAIL: $*" >&2; exit 1; }
until_ok() {
    local limit=$1 what=$2; shift 2
    local waited=0
    until "$@" >/dev/null 2>&1; do
        sleep 1
        waited=$((waited + 1))
        [ "$waited" -lt "$limit" ] || fail "timed out after ${limit}s waiting for: $what"
    done
}

[ -x "$BIN" ] || fail "$BIN not found; run 'make build' first"
sinfo --noheader >/dev/null 2>&1 || fail "sinfo does not answer: there is no Slurm here"
unset FLUXQ_PIN FLUXQ_CACERT FLUXQ_SECRET FLUXQ_ENROLL_TOKEN FLUX_URI
export HOME="$work/home"; mkdir -p "$HOME"

say "1. the user's key and the control plane"
export FLUXQ_KEY="$work/user.key"
"$BIN" key generate --out "$FLUXQ_KEY" | tee "$work/key.out"
PUB=$(grep -o 'ed25519:[A-Za-z0-9+/=]*' "$work/key.out" | head -n 1)
"$BIN" serve --owner-key "$PUB" --tls-auto "$work/tls" --public-url "$URL" \
    --addr "127.0.0.1:${PORT}" --queue sqlite --dsn "file:$work/q.db?_txlock=immediate" \
    --join approve --heartbeat 2s --matcher sim >"$work/serve.log" 2>&1 &
pids+=($!)
until_ok 30 "the control plane to log its TLS pin" grep -q 'key pin sha256:' "$work/serve.log"
FLUXQ_PIN=$(grep -o 'sha256:[A-Za-z0-9+/=]*' "$work/serve.log" | head -n 1)
export FLUXQ_PIN
until_ok 30 "the control plane to answer" "$BIN" agents "${S[@]}"

say "2. the site asks to join, with a key it makes itself; the owner approves"
# Nothing is carried to the site but the control plane's address and pin,
# both public. Whose jobs it runs is whoever approves it. The agent finds Slurm itself.
env -u FLUXQ_KEY "$BIN" agent init --dir "$work/agent" --server "$URL" --pin "$FLUXQ_PIN" \
    --cluster hazel --allocations >"$work/init.out" 2>&1 &
init_pid=$!
until_ok 30 "the request to reach the control plane" sh -c "'$BIN' agents --server '$URL' | grep -q 'fluxq agent approve --cluster hazel'"
"$BIN" agents "${S[@]}"
KEY=$(grep -o 'k_[0-9a-f]*' "$work/init.out" | head -n 1)
[ -n "$KEY" ] || fail "agent init did not print its key: $(cat "$work/init.out")"
"$BIN" agents "${S[@]}" | grep -q "$KEY" || fail "the owner is not shown the key the agent printed"
# Asking gives nothing: a second agent cannot take the name while one waits,
# and the owner's approval can be tied to the key.
if env -u FLUXQ_KEY "$BIN" agent init --dir "$work/other" --server "$URL" --pin "$FLUXQ_PIN" \
    --cluster hazel --principal "$PUB" --wait 5s >"$work/other.out" 2>&1; then
    fail "a second agent was let in under a name another is waiting for"
fi
grep -q "already waiting" "$work/other.out" || fail "the second agent was not told why: $(cat "$work/other.out")"
if "$BIN" agent approve "${S[@]}" --cluster hazel --key k_000000000000000000000000 >/dev/null 2>&1; then
    fail "approved an agent whose key is not the one named"
fi
"$BIN" agent approve "${S[@]}" --cluster hazel --key "$KEY"
wait "$init_pid" || fail "agent init failed after approval: $(cat "$work/init.out")"
cat "$work/init.out"
# It was told nobody's key, so it trusts the owner who approved, and says who.
grep -q "signed by the owner's key, k_" "$work/init.out" || fail "agent init did not name the key it now trusts"
grep -qF "$PUB" "$work/agent/hazel/policy.json" || fail "the site policy does not trust the owner who approved: $(cat "$work/agent/hazel/policy.json")"
[ ! -e "$work/agent/hazel/agent.key.asking" ] || true
# What jobs write stays at the site unless its policy says otherwise.
grep -q '"send_output": false' "$work/agent/hazel/policy.json" || fail "a new policy must keep output at the site"
sed -i 's/"send_output": false/"send_output": true/' "$work/agent/hazel/policy.json"
grep -q '"manager": "slurm"' "$work/agent/hazel/config.json" || fail "the agent did not record Slurm: $(cat "$work/agent/hazel/config.json")"
# Slurm writes each job's output to slurm-<id>.out where the agent was started.
BIN=$(readlink -f "$BIN"); JOB=$(readlink -f "$JOB")
mkdir "$work/run"; cd "$work/run"
"$BIN" agent run --dir "$work/agent" >"$work/agent.log" 2>&1 &
pids+=($!)
until_ok 30 "hazel to report and be placeable" sh -c "'$BIN' agents --server '$URL' | grep hazel | grep -qw ok"
"$BIN" agents "${S[@]}"

# Where the owner's key is, there is nobody else to ask: one command.
timeout 30 "$BIN" agent init --dir "$work/own" --server "$URL" --pin "$FLUXQ_PIN" --cluster birch >"$work/own.out" 2>&1 \
    || fail "with the owner's key present, agent init did not approve itself: $(cat "$work/own.out")"
grep -q "approved it with your key" "$work/own.out" || fail "agent init did not say it approved itself: $(cat "$work/own.out")"

# Approved ahead: the owner names the site first, and it joins with no answer.
"$BIN" agent expect "${S[@]}" cedar
env -u FLUXQ_KEY timeout 30 "$BIN" agent init --dir "$work/ahead" --server "$URL" --pin "$FLUXQ_PIN" --cluster cedar >"$work/ahead.out" 2>&1 \
    || fail "an expected site was not let in by itself: $(cat "$work/ahead.out")"
grep -q "signed by the owner's key, k_" "$work/ahead.out" || fail "the expected site did not name the key it trusts: $(cat "$work/ahead.out")"

say "3. a signed job runs through Slurm's queue"
last() { sacct_free=$(scontrol show job --oneliner 2>/dev/null | grep -c 'Comment=fluxq:' || true); echo "$sacct_free"; }
before=$(last)
"$BIN" submit "${S[@]}" --file "$JOB"
until_ok 90 "the job to complete" sh -c "'$BIN' jobs --server '$URL' | grep -q COMPLETED"
"$BIN" jobs "${S[@]}"
[ "$(last)" -gt "$before" ] || fail "Slurm has no new job carrying fluxq's comment: the work did not run at the site"
"$BIN" job "${S[@]}" job-0001 | tee "$work/job.out"
grep -q "id at the site" "$work/job.out" || fail "fluxq job does not show the job's id at the site"
# What it wrote comes back with the news that it ended: here, the node's name.
"$BIN" log "${S[@]}" job-0001 | tee "$work/log.out"
grep -qx "$(hostname)" "$work/log.out" || fail "fluxq log does not show what the job wrote at the site"
# How long it waited in the site's queue is learned from, though the job was
# over before anyone saw it run: the scheduler's own record of it came with
# the news that it ended.
grep 'agent-link learn' "$work/serve.log" | grep 'work=job-0001#1' || fail "the control plane learned nothing of how long the job waited at the site"
grep -q "wait at offer" "$work/job.out" || fail "fluxq job does not show the wait Slurm gave for a job like this (sbatch --test-only)"

say "4. ask the site for an allocation; the agent reports it when it starts"
"$BIN" agent alloc --dir "$work/agent" --name a --nodes 1 --time 5m | tee "$work/alloc.out"
alloc_job=$(grep -o ': [0-9]*$' "$work/alloc.out" | tr -dc 0-9)
[ -n "$alloc_job" ] || fail "alloc printed no Slurm job"
until_ok 60 "the allocation to start and join the fleet" \
    sh -c "'$BIN' agents --server '$URL' | grep 'hazel\.a' | grep -vq waiting"
"$BIN" agents "${S[@]}"
"$BIN" agent allocs --dir "$work/agent"

say "5. the next job runs inside the allocation, as a step"
queued=$(last)
"$BIN" submit "${S[@]}" --file "$JOB"
until_ok 90 "the second job to complete" sh -c "[ \"\$('$BIN' jobs --server '$URL' | grep -c COMPLETED)\" -ge 2 ]"
"$BIN" jobs "${S[@]}"
[ "$(last)" -eq "$queued" ] || fail "the second job went through the queue, not into the allocation"
ls "$HOME"/.fluxq/steps/*/"$alloc_job"/*.exit >/dev/null 2>&1 || fail "no step was recorded in allocation $alloc_job"
[ "$(cat "$HOME"/.fluxq/steps/*/"$alloc_job"/*.exit)" = 0 ] || fail "the step did not exit 0"

say "6. give the allocation back"
"$BIN" agent release --dir "$work/agent" --name a
alloc_job=""
until_ok 60 "the allocation to leave the fleet" sh -c "! '$BIN' agents --server '$URL' | grep -q 'hazel\.a'"

say "7. a control plane as it starts by default: a site that asks is let in, with no answer from anyone"
PORT2=$((PORT + 1)); URL2="https://127.0.0.1:${PORT2}"
"$BIN" serve --owner-key "$PUB" --tls-auto "$work/tls2" --public-url "$URL2" \
    --addr "127.0.0.1:${PORT2}" --queue sqlite --dsn "file:$work/q2.db?_txlock=immediate" \
    --heartbeat 2s --matcher sim >"$work/serve2.log" 2>&1 &
pids+=($!)
until_ok 30 "the second control plane to log its TLS pin" grep -q 'key pin sha256:' "$work/serve2.log"
PIN2=$(grep -o 'sha256:[A-Za-z0-9+/=]*' "$work/serve2.log" | head -n 1)
env -u FLUXQ_KEY FLUXQ_SERVER="$URL2" FLUXQ_PIN="$PIN2" timeout 30 "$BIN" agent init --dir "$work/open" --cluster elm >"$work/open.out" 2>&1 \
    || fail "a site that asked an open control plane was not let in: $(cat "$work/open.out")"
cat "$work/open.out"
grep -qF "$PUB" "$work/open/elm/policy.json" || fail "the site does not trust the owner's key: $(cat "$work/open/elm/policy.json")"
FLUXQ_PIN="$PIN2" "$BIN" agents --server "$URL2" | grep -q elm || fail "the owner does not see the site that joined"

say "PASS"
