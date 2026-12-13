# One trial of the packing study (README.md): bring up one
# node pool at one instance size, start a Flux MiniCluster on it, run a short
# application a few times, take everything down, and write the times to a
# JSON file.
#
# NOT YET RUN. Written without access to a cluster; expect to fix it on first
# use. It only ever talks to the cluster kubectl points at, and to the cloud
# through the two commands you give it.
#
#   bash trial.sh results/aws/c7i.4xlarge/1.json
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
#                e.g. "flux run -N 4 -n 32 lmp -v x 2 -v y 2 -v z 2 -in in.reaxff.hns -nocite"
#   APPS         instead of APP, several commands to time on the same nodes,
#                one a line as "label|command". Each repetition runs every
#                one in turn; the output is run-<label>-<i>.out.
#   PROBE        a command run once in the lead broker before the
#                application; its output is kept as probe.txt
#   NAMESPACE    default: default
#   REPEATS      how many times APP is run, default 3
#   WHY          shell command that asks the cloud why nodes did not come;
#                its output is kept in the logs when a trial gives up.
#                e.g. "aws eks describe-nodegroup --cluster-name packing --nodegroup-name c7i-4xlarge --query nodegroup.health"
#   LAUNCHED     shell command that prints how many instances the cloud has
#                running for the pool. If the nodes do not come and it
#                prints more than Kubernetes has, the outcome is
#                launched_not_joined (instances paid for that never became
#                nodes), not no_capacity.
#   GIVE_UP      seconds to wait for the nodes before giving up, default 900
#   BROKER_WAIT  seconds to wait for the brokers once the pods are Ready,
#                default 180
#   IN_BROKER    a prefix for every command run in the lead pod, default "".
#                The script finds the broker's socket itself and sets
#                FLUX_URI, so this is normally not needed.
#
# Whatever happens, SCALE_DOWN is run before the script exits: a trial that
# fails must not leave instances running.

set -u
out=${1:?usage: bash trial.sh OUT.json}
: "${NODES:?}" "${SELECTOR:?}" "${SCALE_UP:?}" "${SCALE_DOWN:?}" "${MINICLUSTER:?}" "${NAME:?}"
[ -n "${APPS:-}" ] || APPS="|${APP:?APP or APPS}"
ns=${NAMESPACE:-default}
repeats=${REPEATS:-3}
give_up=${GIVE_UP:-900}
in_broker=${IN_BROKER:-}
broker_wait=${BROKER_WAIT:-180}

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
runs="" labels=""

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
    [ -n "$labels" ] && printf '  "run_labels": [%s],\n' "${labels%,}"
    printf '  "up_s": %s,\n' "$(since "$t_request" "$t_down")"
    printf '  "billed_until_s": %s\n' "$(since "$t_request" "$t_gone")"
    printf '}\n'
  } >"$out"
  echo "wrote $out ($outcome)"
}
trap finish EXIT

# 0. Before anything is paid for: would the cluster take the MiniCluster at
# all? This catches a missing operator and a wrong manifest.
t_request=$(now)
if ! kubectl apply --dry-run=server -f "$MINICLUSTER" -n "$ns" >"$logs/check.log" 2>&1; then
  outcome=not_ready_to_run
  cat "$logs/check.log" >&2
  trap - EXIT
  printf '{\n  "outcome": "%s"\n}\n' "$outcome" >"$out"
  echo "wrote $out ($outcome): nothing was scaled up"
  exit 1
fi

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
    if [ -n "${LAUNCHED:-}" ]; then
      launched=$(eval "$LAUNCHED" 2>"$logs/launched.err" | tr -dc 0-9)
      echo "${launched:-unknown} instances launched, $(all_nodes) nodes in Kubernetes" >"$logs/launched.txt"
      [ "${launched:-0}" -gt "$(all_nodes)" ] && outcome=launched_not_joined
    fi
    [ -n "${WHY:-}" ] && eval "$WHY" >"$logs/why.log" 2>&1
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
# One pod a node is what every shape means; two pods sharing a node would run
# twice the ranks on its cores.
used=$(kubectl get pods -n "$ns" -l "job-name=$NAME" -o jsonpath='{range .items[*]}{.spec.nodeName}{"\n"}{end}' | sort -u | grep -c .)
if [ "$used" -ne "$NODES" ]; then
  outcome=pods_share_nodes
  echo "$NODES pods are on $used nodes" >"$logs/pods-share-nodes.txt"
  exit 1
fi
lead=$(kubectl get pods -n "$ns" -l "job-name=$NAME" --sort-by=.metadata.name -o jsonpath='{.items[0].metadata.name}')
# A shell started by kubectl exec is not inside the Flux instance: it has to
# be pointed at the lead broker's socket. Where the operator puts that has
# varied, so it is looked for.
find_flux='for s in /mnt/flux/view/run/flux/local /run/flux/local $(find /mnt/flux /run /tmp /var/run -name "local*" -type s 2>/dev/null); do if [ -S "$s" ]; then export FLUX_URI=local://$s; break; fi; done'
inlead() { kubectl exec -n "$ns" "$lead" -- sh -c "$find_flux; $in_broker $*"; }
while [ "$(inlead "flux resource list -s up -no {nnodes}" 2>"$logs/brokers.err" | tr -d '[:space:]')" != "$NODES" ]; do
  if [ "$(since "$t_pods" "$(now)" | cut -d. -f1)" -ge "$broker_wait" ]; then
    outcome=brokers_not_up
    # Everything needed to see why without a node to look at.
    inlead 'echo FLUX_URI=$FLUX_URI; find /mnt/flux /run /tmp /var/run -name "local*" -type s; ps aux | head -40' >"$logs/lead.txt" 2>&1
    kubectl logs -n "$ns" "$lead" --all-containers --tail=200 >"$logs/lead.log" 2>&1
    exit 1
  fi
  sleep 2
done
t_flux=$(now)
inlead "flux resource list" >"$logs/resources.txt" 2>&1
inlead "lscpu" >"$logs/lscpu.txt" 2>&1
# The processor of every node, not only the lead: some instance families do
# not promise one. Lines are prefixed with the broker's rank.
inlead "flux exec -r all -l lscpu" >"$logs/lscpu-all.txt" 2>&1

# 3. The application, a few times. The first run pulls nothing new (the image
# is already on every node) but does find cold caches; all are kept.
[ -n "${PROBE:-}" ] && inlead "$PROBE" >"$logs/probe.txt" 2>&1
printf '%s\n' "$APPS" >"$logs/apps.txt"
i=1
while [ "$i" -le "$repeats" ]; do
  while IFS='|' read -r label cmd <&3; do
    [ -n "$cmd" ] || continue
    a=$(now)
    if ! inlead "$cmd" >"$logs/run-${label:+$label-}$i.out" 2>&1; then
      outcome=run_failed
      exit 1
    fi
    runs="$runs$(since "$a" "$(now)"),"
    [ -n "$label" ] && labels="$labels\"$label\","
  done 3<"$logs/apps.txt"
  i=$((i + 1))
done
outcome=completed
