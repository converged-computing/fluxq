#!/usr/bin/env bash
# A provisioner joining a control plane the way a site does (the control
# plane's address and TLS pin, no token carried from elsewhere), with the
# real fluxq binary. The cloud is a stand-in program: nothing is created and
# nothing spent. What is checked is everything on our side of the cloud:
#
#   - `agent init --provisioner --cloud FILE --interactive` joins, is approved
#     at once (the pin is what it needed), installs the cloud's settings, and
#     writes the policy's provision section from the answers;
#   - the provisioner tells the control plane a price, and a job submitted is
#     given a fleet, runs, and the fleet is released.
#
#   make build && bash test/e2e-provisioner.sh
set -euo pipefail

BIN=${FLUXQ_BIN:-./bin/fluxq}
JOB=${FLUXQ_E2E_JOB:-examples/job-hostname.json}
PORT=${FLUXQ_E2E_PORT:-18453}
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
unset FLUXQ_PIN FLUXQ_CACERT FLUXQ_SECRET FLUXQ_ENROLL_TOKEN FLUXQ_CLUSTER
export HOME="$work/home"; mkdir -p "$HOME"

say "1. the user's key and the control plane"
export FLUXQ_KEY="$work/user.key"
"$BIN" key generate --out "$FLUXQ_KEY" >"$work/key.out"
PUB=$(grep -o 'ed25519:[A-Za-z0-9+/=]*' "$work/key.out" | head -n 1)
"$BIN" serve --owner-key "$PUB" --tls-auto "$work/tls" --public-url "$URL" \
    --addr "127.0.0.1:${PORT}" --queue sqlite --dsn "file:$work/q.db?_txlock=immediate" \
    --heartbeat 2s --matcher sim --scorer cost >"$work/serve.log" 2>&1 &
pids+=($!)
until_ok 30 "the control plane to log its TLS pin" grep -q 'key pin sha256:' "$work/serve.log"
FLUXQ_PIN=$(grep -o 'sha256:[A-Za-z0-9+/=]*' "$work/serve.log" | head -n 1)
export FLUXQ_PIN FLUXQ_SERVER="$URL"
until_ok 30 "the control plane to answer" "$BIN" agents "${S[@]}"

say "2. a cloud's settings, kept wherever its owner keeps them"
mkdir "$work/cloud"
cat >"$work/cloud/cloud.sh" <<'EOF'
#!/bin/sh
# A stand-in for a provider: every fleet comes the second time it is asked
# after, its job is done the second time it is asked after, and a released
# request is billed a hundred seconds.
step=$1 id=$2 dir=$3
count() { n=$(cat "$dir/$1" 2>/dev/null || echo 0); n=$((n + 1)); echo $n >"$dir/$1"; echo $n; }
case $step in
  request) echo "$4" >"$dir/price" ;;
  delivery) if [ "$(count asked)" -ge 2 ]; then echo '{"asked":1,"supplied":1,"ready":true}'; else echo '{"asked":1,"supplied":0}'; fi ;;
  run) test -s "$dir/job.json" ;;
  job) if [ "$(count polled)" -ge 2 ]; then echo '{"state":"completed","code":0}'; else echo '{"state":"running"}'; fi ;;
  release) touch "$dir/released"; awk -v p="$(cat "$dir/price")" 'BEGIN { printf "{\"seconds\":100,\"dollars\":%.4f}\n", p * 100 / 3600 }' ;;
  *) echo "no step $step" >&2; exit 2 ;;
esac
EOF
chmod +x "$work/cloud/cloud.sh"
echo '[{"type":"small","cores":4,"price_per_hour":0.25},{"type":"large","cores":16,"price_per_hour":1.5}]' >"$work/cloud/offers.json"
echo '{"program":"cloud.sh","offers_file":"offers.json","strategy":"cheapest","give_up_after":"1m"}' >"$work/cloud/provisioner.json"

say "3. the provisioner joins: the address and the pin, no token"
if "$BIN" agent init --dir "$work/agents" --cluster cloud1 --provisioner >"$work/refused.out" 2>&1; then
    fail "a provisioner with no cloud settings was made"
fi
echo '{"program":"cloud.sh","ofers":[]}' >"$work/cloud/bad.json"
if "$BIN" agent init --dir "$work/agents" --cluster cloud1 --provisioner --cloud "$work/cloud/bad.json" >"$work/refused.out" 2>&1; then
    fail "settings with a misspelt field were taken"
fi
[ ! -e "$work/agents/cloud1" ] || fail "settings that could not be read left an agent directory behind"
# Answers: 2 nodes a job, an hour, 4 jobs, no GPUs; then only the small type,
# 2 instances, $1 an hour, $2 a job; output may leave.
printf '2\n\n\n\nsmall\n2\n1\n2\ny\n' |
    "$BIN" agent init --dir "$work/agents" --cluster cloud1 --provisioner --cloud "$work/cloud/provisioner.json" --interactive | tee "$work/init.out"
grep -q 'enrolled as agt_.* for cluster "cloud1"' "$work/init.out" || fail "the provisioner did not join"
dir=$work/agents/cloud1
grep -q '"manager": "provisioner"' "$dir/config.json" || fail "not enrolled as a provisioner: $(cat "$dir/config.json")"
python3 - "$dir" <<'EOF' || fail "the policy or the settings are not what was answered"
import json, sys
d = sys.argv[1]
pol = json.load(open(d + "/policy.json"))
want = {"types": ["small"], "max_instances": 2, "max_price_per_hour": 1, "max_spend_per_job": 2}
assert pol["provision"] == want, pol["provision"]
assert pol["max_nodes"] == 2 and pol["send_output"] is True, pol
prov = json.load(open(d + "/provisioner.json"))
assert [o["type"] for o in prov["offers"]] == ["small", "large"], prov
assert prov["program"].endswith("/cloud/cloud.sh") and prov["program"].startswith("/"), prov
EOF
"$BIN" agent check --dir "$work/agents"

say "4. it runs, and says what a node costs"
"$BIN" agent run --dir "$work/agents" >"$work/agent.log" 2>&1 &
pids+=($!)
until_ok 30 "cloud1 to report and be placeable" sh -c "'$BIN' agents --server '$URL' | grep cloud1 | grep -qw ok"
"$BIN" agents "${S[@]}"
grep -q 'a node costs 0.2500 an hour' "$work/agent.log" || fail "the provisioner did not say its price: $(cat "$work/agent.log")"
"$BIN" satisfy "${S[@]}" --file "$JOB" | tee "$work/satisfy.out"
grep cloud1 "$work/satisfy.out" | grep -q '0.25' || fail "the control plane does not show the provisioner's price"

say "5. a job is given a fleet, runs, and the fleet is released"
"$BIN" submit "${S[@]}" --file "$JOB"
until_ok 90 "the job to complete" sh -c "'$BIN' jobs --server '$URL' | grep -q COMPLETED"
"$BIN" jobs "${S[@]}"
grep -q '"outcome":"delivered"' "$dir/tries.jsonl" || fail "no delivered request on the provisioner's record: $(cat "$dir/tries.jsonl" 2>/dev/null)"
grep -q '"type":"small"' "$dir/tries.jsonl" || fail "the fleet was not of the one type the policy allows"
ls "$dir"/requests/*/released >/dev/null || fail "the fleet was not released"
cat "$dir/tries.jsonl"

echo
echo "PASS: a provisioner joined with the pin, took a job, and released what it made"
