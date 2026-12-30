#!/usr/bin/env bash
# End to end, with nothing faked: the real fluxq binary, a hardened control
# plane on TLS with a self-signed key, a site agent that pins that key, and a
# real Flux instance as the site.
#
# Run it inside a Flux instance:
#
#   make build
#   flux start --test-size=4 bash test/e2e-agent.sh
#
# It is the README's site-agent walkthrough, checked: key, serve, enroll,
# agent init and run, signed submit, the job completing in Flux, and then the
# things that must be refused. Exit status 0 means all of it held.
set -euo pipefail

BIN=${FLUXQ_BIN:-./bin/fluxq}
JOB=${FLUXQ_E2E_JOB:-examples/job-hostname.json}
PORT=${FLUXQ_E2E_PORT:-18443}
URL="https://127.0.0.1:${PORT}"
S=(--server "$URL")

work=$(mktemp -d)
pids=()
cleanup() {
    status=$?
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

# until <seconds> <what> <command...>: retry until the command succeeds.
until_ok() {
    local limit=$1 what=$2; shift 2
    local waited=0
    until "$@" >/dev/null 2>&1; do
        sleep 1
        waited=$((waited + 1))
        [ "$waited" -lt "$limit" ] || fail "timed out after ${limit}s waiting for: $what"
    done
}

# refused <what> <command...>: the command must fail.
refused() {
    local what=$1; shift
    if "$@" >"$work/refused.out" 2>&1; then
        cat "$work/refused.out"
        fail "$what: was allowed"
    fi
    echo "ok: refused: $what"
}

[ -x "$BIN" ] || fail "$BIN not found; run 'make build' first"
flux getattr size >/dev/null 2>&1 || fail "not inside a Flux instance; run: flux start --test-size=4 bash $0"

# Nothing from the caller's environment decides how the client behaves.
unset FLUXQ_PIN FLUXQ_CACERT FLUXQ_SECRET FLUXQ_ENROLL_TOKEN
export HOME="$work/home"; mkdir -p "$HOME"

say "1. the user's key"
export FLUXQ_KEY="$work/user.key"
"$BIN" key generate --out "$FLUXQ_KEY" | tee "$work/key.out"
PUB=$(grep -o 'ed25519:[A-Za-z0-9+/=]*' "$work/key.out" | head -n 1)
[ -n "$PUB" ] || fail "key generate printed no public key"

say "2. the control plane: hardened, TLS, durable"
"$BIN" serve --owner-key "$PUB" --tls-auto "$work/tls" --public-url "$URL" \
    --addr "127.0.0.1:${PORT}" --queue sqlite --dsn "file:$work/q.db?_txlock=immediate" \
    --heartbeat 2s --matcher sim >"$work/serve.log" 2>&1 &
pids+=($!)
until_ok 30 "the control plane to log its TLS pin" grep -q 'key pin sha256:' "$work/serve.log"
FLUXQ_PIN=$(grep -o 'sha256:[A-Za-z0-9+/=]*' "$work/serve.log" | head -n 1)
export FLUXQ_PIN
echo "pin: $FLUXQ_PIN"
until_ok 30 "the control plane to answer" "$BIN" agents "${S[@]}"

say "3. invite the site"
"$BIN" enroll "${S[@]}" --cluster hazel --manager flux | tee "$work/enroll.out"
TOKEN=$(grep -o 'fqe1\.[A-Za-z0-9_-]*' "$work/enroll.out" | head -n 1)
[ -n "$TOKEN" ] || fail "enroll printed no token"

say "4. on the site: enroll the agent and run it"
# The token goes in the environment: a command line can be read by other users.
refused "a token that is not a token" \
    env FLUXQ_ENROLL_TOKEN="bogus" "$BIN" agent init --dir "$work/agent0" --cluster hazel --principal "$PUB"
# The policy's limits are answered for as the agent is made: every default
# kept but the last, which lets a finished job's output leave the site.
printf '\n\n\n\n\n\ny\n' | FLUXQ_ENROLL_TOKEN="$TOKEN" "$BIN" agent init --dir "$work/agent" --cluster hazel --principal "$PUB" --interactive
grep -q '"send_output": true' "$work/agent/hazel/policy.json" || fail "agent init --interactive did not write the answer: $(cat "$work/agent/hazel/policy.json")"
grep -q '"max_nodes": 1' "$work/agent/hazel/policy.json" || fail "a question answered with Enter did not keep its default"
grep -q "\"pin\": \"$FLUXQ_PIN\"" "$work/agent/hazel/config.json" || fail "the agent did not take the TLS pin from the token"
"$BIN" agent run --dir "$work/agent" >"$work/agent.log" 2>&1 &
agent_pid=$!
pids+=("$agent_pid")
until_ok 30 "hazel to report and be placeable" sh -c "'$BIN' agents --server '$URL' | grep hazel | grep -qw ok"
"$BIN" agents "${S[@]}"

say "5. submit a signed job; it runs in Flux"
"$BIN" satisfy "${S[@]}" --file "$JOB"
"$BIN" submit "${S[@]}" --file "$JOB" | tee "$work/submit.out"
until_ok 90 "the job to complete" sh -c "'$BIN' jobs --server '$URL' | grep -q COMPLETED"
"$BIN" jobs "${S[@]}"
flux jobs -a --no-header --format='{id.f58} {name} {result}' | tee "$work/flux-jobs.out"
grep -q COMPLETED "$work/flux-jobs.out" || fail "Flux has no completed job: the work did not really run at the site"
# What it wrote comes back with the news that it ended: here, the node's name.
"$BIN" log "${S[@]}" job-0001 | tee "$work/log.out"
grep -qx "$(hostname)" "$work/log.out" || fail "fluxq log does not show what the job wrote at the site"
# How long it waited in the site's queue is learned from, though the job was
# over before anyone saw it run: the scheduler's own record of it came with
# the news that it ended.
grep 'agent-link learn' "$work/serve.log" | grep 'work=job-0001#1' || fail "the control plane learned nothing of how long the job waited at the site"

say "5b. pause the agent while it is pulling, then resume it"
"$BIN" agent pause --dir "$work/agent" --reason "e2e"
until_ok 30 "hazel to be shown as paused" sh -c "'$BIN' agents --server '$URL' | grep hazel | grep -q paused"
"$BIN" submit "${S[@]}" --file "$JOB" >/dev/null
sleep 3
[ "$(flux jobs -a --no-header | wc -l)" -eq 1 ] || fail "a paused agent submitted a job to Flux"
"$BIN" agent resume --dir "$work/agent"
until_ok 30 "hazel to take work again" sh -c "'$BIN' agents --server '$URL' | grep hazel | grep -qw ok"
until_ok 90 "the job that waited out the pause to complete" \
    sh -c "[ \"\$('$BIN' jobs --server '$URL' | grep -c COMPLETED)\" -ge 2 ]"

say "5c. nothing is made up about the wait: only what the site's scheduler says is shown"
# Flux cannot be asked when a new job would start. What it does say is when
# it plans to start jobs that are waiting; with none waiting there is no
# wait to show, and none is invented.
"$BIN" satisfy "${S[@]}" --file "$JOB" | tee "$work/satisfy.out"
grep hazel "$work/satisfy.out" | awk '{ exit !($5 == "-") }' || fail "a wait was shown that Flux did not give"
# For a job that is waiting, the scheduler's own planned start time is passed
# on: Flux plans one for the job at the head of its queue.
# Somebody else's job, put straight into Flux, on every node for ten minutes.
other=$(flux submit -N"$(flux getattr size)" -t 10m sleep 600)
until_ok 30 "the other user's job to run" sh -c "flux jobs -no '{state}' $other | grep -q RUN"
"$BIN" submit "${S[@]}" --file "$JOB"
until_ok 60 "the job's planned start to reach the control plane" \
    sh -c "'$BIN' jobs --server '$URL' | grep PENDING | grep -Eq ' in [0-9]+m'"
"$BIN" jobs "${S[@]}"
waiting=$("$BIN" jobs "${S[@]}" | awk '$3 == "PENDING" { print $1 }' | head -n 1)
"$BIN" job "${S[@]}" "$waiting" | tee "$work/job.out"
grep -q "by the site's scheduler" "$work/job.out" || fail "fluxq job does not show the scheduler's planned start"
# And a new job is told what the scheduler plans for the ones waiting.
until_ok 30 "satisfy to show the wait the scheduler plans for waiting jobs" \
    sh -c "'$BIN' satisfy --server '$URL' --file '$JOB' | grep hazel | grep -Eq ' [0-9]+m[0-9]*s? '"
"$BIN" satisfy "${S[@]}" --file "$JOB"
# A job cancelled at the site, not with fluxq: Flux records who did it, and
# its owner there cancelling it is final (anyone else, and it is placed again).
"$BIN" submit "${S[@]}" --file "$JOB"
until_ok 60 "a second job to wait at the site" sh -c "[ \"\$('$BIN' jobs --server '$URL' | grep -c PENDING)\" -ge 2 ]"
until_ok 30 "two jobs to wait in Flux" sh -c "[ \"\$(flux jobs -no '{state}' | grep -c SCHED)\" -ge 2 ]"
newest=$(flux jobs -no '{id} {state}' | awk '$2 == "SCHED" { print $1 }' | head -n 1)
flux cancel "$newest"
until_ok 60 "the cancel at the site to reach the control plane" \
    sh -c "'$BIN' jobs --server '$URL' | grep CANCELLED | grep -q 'by its owner there, not with fluxq cancel'"
"$BIN" jobs "${S[@]}"
flux cancel "$other"
until_ok 90 "the waiting job to run once the site is free" \
    sh -c "[ \"\$('$BIN' jobs --server '$URL' | grep -c COMPLETED)\" -ge 3 ]"

say "6. what must be refused"
refused "an enrollment token used twice" \
    "$BIN" agent init --dir "$work/agent2" --token "$TOKEN" --principal "$PUB"
refused "a client with no key" \
    env -u FLUXQ_KEY "$BIN" jobs "${S[@]}"
"$BIN" key generate --out "$work/stranger.key" >/dev/null
refused "a client with somebody else's key" \
    env FLUXQ_KEY="$work/stranger.key" "$BIN" jobs "${S[@]}"
refused "a client that does not pin the server" \
    env -u FLUXQ_PIN "$BIN" jobs "${S[@]}"
refused "a client pinning a different key" \
    env FLUXQ_PIN="sha256:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=" "$BIN" jobs "${S[@]}"
refused "a signed request over plain http to another machine" \
    "$BIN" jobs --server "http://control.example.org:8080"
refused "a request signed for a name other than the server's public URL" \
    "$BIN" jobs --server "https://localhost:${PORT}"
grep -q "only accepts requests signed for 127.0.0.1:${PORT}" "$work/refused.out" \
    || fail "the refusal did not say which host the server answers to: $(cat "$work/refused.out")"
if command -v curl >/dev/null 2>&1; then
    code=$(curl -sk -o /dev/null -w '%{http_code}' "$URL/v1/jobs")
    [ "$code" = 401 ] || fail "an unsigned HTTP request got $code, want 401"
    echo "ok: refused: an unsigned HTTP request (401)"
    code=$(curl -sk -o /dev/null -w '%{http_code}' -X POST -d '{"token":"guess","public_key":"/etc/passwd"}' "$URL/v1/agents/register")
    [ "$code" = 400 ] || fail "a registration naming a server-side file got $code, want 400"
    echo "ok: refused: a registration naming a file on the control plane (400)"
fi

say "7. the control plane restarts; the agent carries on"
kill "${pids[0]}"; wait "${pids[0]}" 2>/dev/null || true
"$BIN" serve --owner-key "$PUB" --tls-auto "$work/tls" --public-url "$URL" \
    --addr "127.0.0.1:${PORT}" --queue sqlite --dsn "file:$work/q.db?_txlock=immediate" \
    --heartbeat 2s --matcher sim >>"$work/serve.log" 2>&1 &
pids[0]=$!
until_ok 60 "hazel to be placeable again after a restart, with the same pin and no re-enrollment" \
    sh -c "'$BIN' agents --server '$URL' | grep hazel | grep -qw ok"
"$BIN" submit "${S[@]}" --file "$JOB"
until_ok 90 "a third job to complete after the restart" \
    sh -c "[ \"\$('$BIN' jobs --server '$URL' | grep -c COMPLETED)\" -ge 3 ]"
"$BIN" jobs "${S[@]}"

say "8. revoke the agent"
AGENT=$(grep -o 'agt_[A-Za-z0-9_-]*' "$work/agent/hazel/config.json" | head -n 1)
"$BIN" agent revoke "${S[@]}" --id "$AGENT"
kill "$agent_pid" 2>/dev/null || true
refused "a revoked agent" "$BIN" agent run --dir "$work/agent" --once
"$BIN" agents "${S[@]}" | grep -q revoked || fail "the revoked agent is not listed as revoked"

say "PASS"
