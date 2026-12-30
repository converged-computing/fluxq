#!/usr/bin/env bash
# Many jobs submitted at once, to two sites, under each way of choosing
# between sites: where do they go, and do they all run?
#
# The real fluxq binary throughout: a control plane, and two provisioner
# agents joined with its pin. The clouds behind them are stand-in programs
# (nothing is created, nothing spent), and they differ in one thing: at
# "quick" a job's instances come in about QUICK seconds, at "slow" in about
# SLOW. Neither site says how long a job would wait, so everything the
# control plane knows of them it has seen for itself. Each site takes at most
# PER jobs at once (max_active_jobs): by default as many as the burst, so
# that where the jobs go is the policy's choice. PER=4 shows the other case,
# sites that fill: the control plane then holds a job until a site has room
# and no offer is turned away.
#
#   make build && bash test/e2e-burst.sh            # every policy
#   bash test/e2e-burst.sh wait spread               # only these
#
# For each policy it prints where the jobs went, and fails if a job did not
# complete or if the policy did not do what it is for.
set -euo pipefail

BIN=${FLUXQ_BIN:-./bin/fluxq}
JOB=${FLUXQ_E2E_JOB:-examples/job-hostname.json}
JOBS=${JOBS:-12}
PER=${PER:-$JOBS}
QUICK=${QUICK:-2}
SLOW=${SLOW:-16}
BASE=${FLUXQ_E2E_PORT:-18460}
policies=("$@")
[ ${#policies[@]} -gt 0 ] || policies=(wait spread random default none)

work=$(mktemp -d)
pids=()
stop_all() {
    for pid in "${pids[@]:-}"; do
        [ -n "$pid" ] && kill "$pid" 2>/dev/null || true
    done
    wait 2>/dev/null || true
    pids=()
}
cleanup() {
    status=$?
    stop_all
    if [ "$status" -ne 0 ] && [ -n "${arm:-}" ]; then
        echo "--- $arm serve.log"; tail -n 30 "$work/$arm/serve.log" 2>/dev/null || true
        for s in quick slow; do echo "--- $arm $s agent.log"; tail -n 12 "$work/$arm/$s.log" 2>/dev/null || true; done
    fi
    if [ -n "${KEEP:-}" ]; then echo "kept: $work"; else rm -rf "$work"; fi
    exit "$status"
}
trap cleanup EXIT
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
unset FLUXQ_PIN FLUXQ_CACERT FLUXQ_SECRET FLUXQ_ENROLL_TOKEN FLUXQ_CLUSTER FLUXQ_SERVER
export HOME="$work/home"; mkdir -p "$HOME"
export FLUXQ_KEY="$work/user.key"
"$BIN" key generate --out "$FLUXQ_KEY" >"$work/key.out"
PUB=$(grep -o 'ed25519:[A-Za-z0-9+/=]*' "$work/key.out" | head -n 1)

# A stand-in cloud: a fleet is ready DELAY seconds after it was asked for,
# and its job is done the first time it is asked after.
cat >"$work/cloud.sh" <<'EOF'
#!/bin/sh
step=$1 id=$2 dir=$3
case $step in
  request) echo "$4" >"$dir/price"; date +%s >"$dir/asked" ;;
  delivery)
    if [ $(( $(date +%s) - $(cat "$dir/asked") )) -ge "$DELAY" ]; then echo '{"asked":1,"supplied":1,"ready":true}'; else echo '{"asked":1,"supplied":0}'; fi ;;
  run) test -s "$dir/job.json" ;;
  job) echo '{"state":"completed","code":0}' ;;
  release) echo '{"seconds":10,"dollars":0.001}' ;;
  *) echo "no step $step" >&2; exit 2 ;;
esac
EOF
chmod +x "$work/cloud.sh"
echo '{"program":"cloud.sh","offers":[{"type":"small","cores":4,"price_per_hour":0.25}],"strategy":"cheapest","give_up_after":"2m"}' >"$work/provisioner.json"

n=0
for arm in "${policies[@]}"; do
    n=$((n + 1))
    port=$((BASE + n))
    URL="https://127.0.0.1:${port}"
    mkdir "$work/$arm"
    # "none" is the wait policy with a site that states no wait ranked as
    # having none, as it was before anything was learned.
    case $arm in
        none) flags=(--scorer wait --unknown-wait none) ;;
        *)    flags=(--scorer "$arm") ;;
    esac
    "$BIN" serve --owner-key "$PUB" --tls-auto "$work/$arm/tls" --public-url "$URL" \
        --addr "127.0.0.1:${port}" --queue sqlite --dsn "file:$work/$arm/q.db?_txlock=immediate" \
        --heartbeat 1s --matcher sim "${flags[@]}" >"$work/$arm/serve.log" 2>&1 &
    pids+=($!)
    until_ok 30 "the control plane to log its TLS pin" grep -q 'key pin sha256:' "$work/$arm/serve.log"
    export FLUXQ_PIN=$(grep -o 'sha256:[A-Za-z0-9+/=]*' "$work/$arm/serve.log" | head -n 1)
    export FLUXQ_SERVER="$URL"
    until_ok 30 "the control plane to answer" "$BIN" agents
    for site in quick slow; do
        # One node a job, an hour, PER jobs at once, no GPUs; the one type,
        # one instance, a dollar an hour, a dollar a job; output stays.
        printf '1\n\n%s\n\n\n1\n1\n1\n\n' "$PER" |
            "$BIN" agent init --dir "$work/$arm/agents" --cluster $site --provisioner --cloud "$work/provisioner.json" --interactive >"$work/$arm/init-$site.out" 2>&1 ||
            { cat "$work/$arm/init-$site.out"; fail "$site did not join"; }
        delay=$QUICK; [ $site = slow ] && delay=$SLOW
        DELAY=$delay "$BIN" agent run --dir "$work/$arm/agents" --cluster $site >"$work/$arm/$site.log" 2>&1 &
        pids+=($!)
    done
    until_ok 30 "both sites to report" sh -c "[ \$('$BIN' agents | grep -cw ok) = 2 ]"

    # One job at each site first, so that there is something to have
    # learned from (with nothing seen, every policy can only guess).
    i=0
    for site in quick slow; do
        i=$((i + 1))
        "$BIN" submit --site $site --file "$JOB" >/dev/null
        until_ok 120 "the first job at $site to complete" sh -c "[ \$('$BIN' jobs | grep -c COMPLETED) = $i ]"
    done
    "$BIN" satisfy --file "$JOB" >"$work/$arm/satisfy-before.out"
    # The burst.
    burst=$(date +%s)
    for i in $(seq "$JOBS"); do "$BIN" submit --file "$JOB" >/dev/null; done
    until_ok 600 "all $((JOBS + 2)) jobs to complete" sh -c "[ \$('$BIN' jobs | grep -c COMPLETED) = $((JOBS + 2)) ]"
    took=$(( $(date +%s) - burst ))
    "$BIN" jobs >"$work/$arm/jobs.out"
    quick=$(tail -n "$JOBS" "$work/$arm/jobs.out" | grep -cw quick || true)
    slow=$(tail -n "$JOBS" "$work/$arm/jobs.out" | grep -cw slow || true)
    declined=$(grep -c 'agent-link reject' "$work/$arm/serve.log" || true)
    printf '\n== %-8s %d jobs at once: %d ran at quick, %d at slow; all done %d s after the burst; %d offers turned away by a full site\n' \
        "$arm" "$JOBS" "$quick" "$slow" "$took" "$declined"
    echo "   before the burst the control plane expected:"
    sed 's/^/     /' "$work/$arm/satisfy-before.out"
    grep 'agent-link learn' "$work/$arm/serve.log" | tail -n 2 | sed 's/^/     /'
    [ $((quick + slow)) = "$JOBS" ] || { cat "$work/$arm/jobs.out"; fail "$arm: not every job of the burst is accounted for"; }
    if [ "$PER" -ge "$JOBS" ]; then
        case $arm in
            wait)        [ "$slow" -le 1 ] || fail "wait: the jobs should have gone where they start soonest" ;;
            spread)      [ "$quick" = "$slow" ] || fail "spread: the jobs should have been dealt out evenly" ;;
            random|none) [ "$quick" -ge 2 ] && [ "$slow" -ge 2 ] || fail "$arm: the jobs should have gone to both sites" ;;
        esac
    else
        [ "$declined" = 0 ] || fail "$arm: $declined offers were made to a site that was full"
    fi
    stop_all
done
echo
echo "PASS: every job of every burst completed"
