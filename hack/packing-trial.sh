# One trial of the packing study (docs/experiments/packing.md): bring up one
# node pool at one instance size, start a Flux MiniCluster on it, run a short
# application a few times, take everything down, and write the times to a
# JSON file.
#
# NOT YET RUN. Written without access to a cluster; expect to fix it on first
# use. It only ever talks to the cluster kubectl points at, and to the cloud
# through the two commands you give it.
#
#   bash hack/packing-trial.sh results/aws/c7i.4xlarge/1.json
#
# Settings, as environment variables:
#
#   NODES        how many nodes the pool should reach              (required)
#   SELECTOR     label selector that picks out the pool's nodes    (required)
#                e.g. eks.amazonaws.com/nodegroup=c7i-4xlarge
#                     cloud.google.com/gke-nodepool=e2-standard-8
#   SCALE_UP     shell command that asks the cloud for NODES nodes (required)
#   SCALE_DOWN   shell command that takes the pool back to 0       (required)
#   MINICLUSTER  the MiniCluster manifest to apply                 (required)
#   NAME         the MiniCluster's name in that manifest           (required)
#   APP          the command to time, run in the lead broker       (required)
#                e.g. "flux run -N 4 -n 32 lmp -in in.reaxff.hns -v x 2 -v y 2 -v z 2"
#   NAMESPACE    default: default
#   REPEATS      how many times APP is run, default 3
#   GIVE_UP      seconds to wait for the nodes before giving up, default 900
#   IN_BROKER    how a command reaches Flux inside the lead pod, default "".
#                Depending on the operator version this is nothing, or a
#                `flux proxy local://...` prefix.
#
# Whatever happens, SCALE_DOWN is run before the script exits: a trial that
# fails must not leave instances running.

set -u
out=${1:?usage: bash hack/packing-trial.sh OUT.json}
: "${NODES:?}" "${SELECTOR:?}" "${SCALE_UP:?}" "${SCALE_DOWN:?}" "${MINICLUSTER:?}" "${NAME:?}" "${APP:?}"
ns=${NAMESPACE:-default}
repeats=${REPEATS:-3}
give_up=${GIVE_UP:-900}
in_broker=${IN_BROKER:-}

mkdir -p "$(dirname "$out")"
logs="${out%.json}.logs"
mkdir -p "$logs"

now() { date +%s.%N; }
since() { awk -v a="$1" -v b="$2" 'BEGIN { printf "%.1f", b - a }'; }

ready_nodes() {
  kubectl get nodes -l "$SELECTOR" \
    -o jsonpath='{range .items[*]}{range .status.conditions[?(@.type=="Ready")]}{.status}{"\n"}{end}{end}' 2>/dev/null |
    grep -c '^True$'
}
all_nodes() { kubectl get nodes -l "$SELECTOR" --no-headers 2>/dev/null | wc -l; }
ready_pods() {
  kubectl get pods -n "$ns" -l "job-name=$NAME" \
    -o jsonpath='{range .items[*]}{range .status.conditions[?(@.type=="Ready")]}{.status}{"\n"}{end}{end}' 2>/dev/null |
    grep -c '^True$'
}

outcome=started
t_nodes="" t_pods="" t_flux="" t_gone=""
runs=""

finish() {
  kubectl delete -f "$MINICLUSTER" -n "$ns" --ignore-not-found --wait=false >/dev/null 2>&1
  t_down=$(now)
  eval "$SCALE_DOWN" >"$logs/scale-down.log" 2>&1
  # Billing stops when the instances are gone, so that is waited for too.
  while [ "$(all_nodes)" -gt 0 ] && [ "$(since "$t_down" "$(now)" | cut -d. -f1)" -lt 1200 ]; do sleep 5; done
  t_gone=$(now)
  {
    printf '{\n'
    printf '  "outcome": "%s",\n' "$outcome"
    printf '  "nodes": %s,\n' "$NODES"
    printf '  "selector": "%s",\n' "$SELECTOR"
    printf '  "requested_at": %s,\n' "$t_request"
    [ -n "$t_nodes" ] && printf '  "nodes_ready_s": %s,\n' "$(since "$t_request" "$t_nodes")"
    [ -n "$t_pods" ] && printf '  "pods_ready_s": %s,\n' "$(since "$t_request" "$t_pods")"
    [ -n "$t_flux" ] && printf '  "flux_ready_s": %s,\n' "$(since "$t_request" "$t_flux")"
    printf '  "run_s": [%s],\n' "${runs%,}"
    printf '  "up_s": %s,\n' "$(since "$t_request" "$t_down")"
    printf '  "billed_until_s": %s\n' "$(since "$t_request" "$t_gone")"
    printf '}\n'
  } >"$out"
  echo "wrote $out ($outcome)"
}
trap finish EXIT

# 1. Ask for the nodes, and wait until every one is Ready.
t_request=$(now)
if ! eval "$SCALE_UP" >"$logs/scale-up.log" 2>&1; then
  outcome=request_refused
  exit 1
fi
while [ "$(ready_nodes)" -lt "$NODES" ]; do
  if [ "$(since "$t_request" "$(now)" | cut -d. -f1)" -ge "$give_up" ]; then
    # What a site agent would hand back to the control plane: the capacity
    # did not come. How many nodes did arrive is in nodes.json.
    outcome=no_capacity
    kubectl get nodes -l "$SELECTOR" -o json >"$logs/nodes.json" 2>/dev/null
    exit 1
  fi
  sleep 2
done
t_nodes=$(now)
# What we were actually given: instance type, zone, CPU, per node, with the
# times the cloud and the kubelet record.
kubectl get nodes -l "$SELECTOR" -o json >"$logs/nodes.json"

# 2. The MiniCluster: every pod Ready, then every broker up.
kubectl apply -f "$MINICLUSTER" -n "$ns" >"$logs/apply.log" 2>&1 || { outcome=apply_failed; exit 1; }
while [ "$(ready_pods)" -lt "$NODES" ]; do
  if [ "$(since "$t_nodes" "$(now)" | cut -d. -f1)" -ge "$give_up" ]; then
    outcome=pods_not_ready
    kubectl get pods -n "$ns" -l "job-name=$NAME" -o wide >"$logs/pods.txt" 2>&1
    exit 1
  fi
  sleep 2
done
t_pods=$(now)
kubectl get pods -n "$ns" -l "job-name=$NAME" -o json >"$logs/pods.json"
lead=$(kubectl get pods -n "$ns" -l "job-name=$NAME" --sort-by=.metadata.name -o jsonpath='{.items[0].metadata.name}')
inlead() { kubectl exec -n "$ns" "$lead" -- sh -c "$in_broker $*"; }
while [ "$(inlead "flux resource list -s up -no {nnodes}" 2>/dev/null | tr -d '[:space:]')" != "$NODES" ]; do
  if [ "$(since "$t_pods" "$(now)" | cut -d. -f1)" -ge "$give_up" ]; then
    outcome=brokers_not_up
    exit 1
  fi
  sleep 2
done
t_flux=$(now)
inlead "flux resource list" >"$logs/resources.txt" 2>&1
inlead "lscpu" >"$logs/lscpu.txt" 2>&1

# 3. The application, a few times. The first run pulls nothing new (the image
# is already on every node) but does find cold caches; all are kept.
i=1
while [ "$i" -le "$repeats" ]; do
  a=$(now)
  if ! inlead "$APP" >"$logs/run-$i.out" 2>&1; then
    outcome=run_failed
    exit 1
  fi
  runs="$runs$(since "$a" "$(now)"),"
  i=$((i + 1))
done
outcome=completed
