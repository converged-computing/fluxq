#!/usr/bin/env bash
# End to end with a Kubernetes cluster as the site, and nothing faked: the
# real fluxq binary, a hardened control plane on TLS, a site agent enrolled
# with --manager kubernetes, and whatever cluster kubectl points at.
#
#   kind create cluster          # or any cluster you may run test Jobs in
#   make kubernetes-test
#
# The signed job is created as a batch/v1 Job in a namespace of this run's
# own, and must complete there. Exit status 0 means all of it held.
set -euo pipefail

BIN=${FLUXQ_BIN:-./bin/fluxq}
JOB=${FLUXQ_E2E_JOB:-examples/job-hostname.json}
PORT=${FLUXQ_E2E_PORT:-18444}
IMAGE=${FLUXQ_TEST_IMAGE:-busybox:1.36}
URL="https://127.0.0.1:${PORT}"
S=(--server "$URL")
NS="fluxq-e2e-$$"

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
        echo "--- cluster"; kubectl --namespace "$NS" describe job,pod 2>/dev/null | tail -n 60 || true
    fi
    kubectl delete namespace "$NS" --wait=false >/dev/null 2>&1 || true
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

[ -x "$BIN" ] || fail "$BIN not found; build it first (see 'make kubernetes-test')"
kubectl get nodes --request-timeout=10s >/dev/null || fail "kubectl cannot reach a cluster"

unset FLUXQ_PIN FLUXQ_CACERT FLUXQ_SECRET FLUXQ_ENROLL_TOKEN FLUXQ_SERVER
real_home=$HOME
export KUBECONFIG=${KUBECONFIG:-$real_home/.kube/config}
export HOME="$work/home"; mkdir -p "$HOME"

say "1. key, control plane"
export FLUXQ_KEY="$work/user.key"
"$BIN" key generate --out "$FLUXQ_KEY" >"$work/key.out"
PUB=$(grep -o 'ed25519:[A-Za-z0-9+/=]*' "$work/key.out" | head -n 1)
"$BIN" serve --owner-key "$PUB" --tls-auto "$work/tls" --public-url "$URL" \
    --addr "127.0.0.1:${PORT}" --queue sqlite --dsn "file:$work/q.db?_txlock=immediate" \
    --heartbeat 2s --matcher sim >"$work/serve.log" 2>&1 &
pids+=($!)
until_ok 30 "the control plane to log its TLS pin" grep -q 'key pin sha256:' "$work/serve.log"
FLUXQ_PIN=$(grep -o 'sha256:[A-Za-z0-9+/=]*' "$work/serve.log" | head -n 1)
export FLUXQ_PIN
until_ok 30 "the control plane to answer" "$BIN" agents "${S[@]}"

say "2. enroll a Kubernetes site"
kubectl create namespace "$NS"
"$BIN" enroll "${S[@]}" --cluster kube --manager kubernetes | tee "$work/enroll.out"
TOKEN=$(grep -o 'fqe1\.[A-Za-z0-9_-]*' "$work/enroll.out" | head -n 1)
FLUXQ_ENROLL_TOKEN="$TOKEN" "$BIN" agent init --dir "$work/agent" --cluster kube --principal "$PUB"
# The site's options: where its jobs go, and the image for a job that names none.
grep -q '^#kubernetes:' "$work/agent/kube/agent.yaml" || fail "agent init did not write the options template"
printf 'kubernetes:\n  namespace: %s\n  image: %s\n' "$NS" "$IMAGE" >"$work/agent/kube/agent.yaml"
"$BIN" agent options --dir "$work/agent"
"$BIN" agent run --dir "$work/agent" >"$work/agent.log" 2>&1 &
pids+=($!)
until_ok 60 "the site to report and be placeable" sh -c "'$BIN' agents --server '$URL' | grep kube | grep -qw ok"
"$BIN" agents "${S[@]}"

say "3. a signed job runs as a Job in the cluster"
"$BIN" satisfy "${S[@]}" --file "$JOB"
"$BIN" submit "${S[@]}" --file "$JOB"
until_ok 180 "the job to complete" sh -c "'$BIN' jobs --server '$URL' | grep -q COMPLETED"
"$BIN" jobs "${S[@]}"
kubectl --namespace "$NS" get jobs -o wide
[ "$(kubectl --namespace "$NS" get jobs -l app.kubernetes.io/managed-by=fluxq -o jsonpath='{.items[*].status.succeeded}')" = "1" ] \
    || fail "the cluster has no succeeded Job: the work did not really run there"

say "PASS"
