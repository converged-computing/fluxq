# The packing study (docs/experiments/packing.md): every shape, several times,
# one trial at a time, each through hack/packing-trial.sh.
#
#   bash hack/packing-study.sh                       # AWS: 5 repetitions of all 5 shapes
#   REPS=1 bash hack/packing-study.sh c7i-xlarge     # one trial of one shape
#   CLOUD=gcp bash hack/packing-study.sh             # Google: the same on e2-standard
#
# AWS needs the cluster of docs/experiments/eks-packing.yaml with the Flux
# Operator on it; Google needs `bash hack/packing-gke.sh up`. The AWS path
# has been run; the Google path has NOT.
#
# Results go to results/<cloud>/<shape>/<repetition>.json, repetitions from
# 1. A trial that already has a result is skipped, so the study can be
# stopped and started again. Shapes are run in a new random order in each
# repetition. If a trial leaves instances behind, the study stops there.
#
# Settings: CLOUD (aws or gcp, default aws), REPS (default 5), CLUSTER
# (default packing), ZONE (gcp only, default us-central1-a), OUT (default
# results/<cloud>), SIZE (the LAMMPS problem; default "16 8 8" on AWS and
# "8 8 8" on Google, which is the same number of atoms per rank).

set -u
cd "$(dirname "$0")/.."
cloud=${CLOUD:-aws}
reps=${REPS:-5}
cluster=${CLUSTER:-packing}
zone=${ZONE:-us-central1-a}
outdir=${OUT:-results/$cloud}
base=docs/experiments/minicluster-c7i-16xlarge.yaml

# For each cloud: the shapes, the label that picks out a shape's nodes, and
# plan: shape -> "instances cpus-per-pod". A pod asks for half its node's
# vCPUs: the physical cores, and too many for two pods to share a node.
case "$cloud" in
  aws)
    all="c7i-16xlarge c7i-8xlarge c7i-4xlarge c7i-2xlarge c7i-xlarge"
    size="16 8 8"
    label=eks.amazonaws.com/nodegroup
    plan() {
      case "$1" in
        c7i-16xlarge) echo "1 32" ;;
        c7i-8xlarge) echo "2 16" ;;
        c7i-4xlarge) echo "4 8" ;;
        c7i-2xlarge) echo "8 4" ;;
        c7i-xlarge) echo "16 2" ;;
        *) echo "unknown shape: $1" >&2; return 1 ;;
      esac
    }
    up() { echo "eksctl scale nodegroup --cluster $cluster --name $1 --nodes $2"; }
    down() { echo "eksctl scale nodegroup --cluster $cluster --name $1 --nodes 0"; }
    why() { echo "aws eks describe-nodegroup --cluster-name $cluster --nodegroup-name $1 --query nodegroup.health"; }
    ;;
  gcp)
    all="e2-standard-32 e2-standard-16 e2-standard-8 e2-standard-4 e2-standard-2"
    size="8 8 8"
    label=cloud.google.com/gke-nodepool
    plan() {
      case "$1" in
        e2-standard-32) echo "1 16" ;;
        e2-standard-16) echo "2 8" ;;
        e2-standard-8) echo "4 4" ;;
        e2-standard-4) echo "8 2" ;;
        e2-standard-2) echo "16 1" ;;
        *) echo "unknown shape: $1" >&2; return 1 ;;
      esac
    }
    resize="gcloud container clusters resize $cluster --zone $zone --quiet"
    # Asked for without waiting, so that the trial's own clock and limit apply.
    up() { echo "$resize --node-pool $1 --num-nodes $2 --async"; }
    # Google refuses a second change to a pool while one is under way, so
    # taking it down is tried until it is accepted.
    down() { echo "for i in 1 2 3 4 5 6 7 8 9 10; do $resize --node-pool $1 --num-nodes 0 && break; sleep 30; done"; }
    why() { echo "gcloud container operations list --zone $zone --filter=targetLink~$1 --sort-by=~startTime --limit 5 --format=json"; }
    ;;
  *)
    echo "CLOUD must be aws or gcp" >&2
    exit 2
    ;;
esac
set -- ${@:-$all}
shapes="$*"
set -- ${SIZE:-$size}
app="flux python -m fluxsecretary.cli run -- lmp -v x $1 -v y $2 -v z $3 -in in.reaxff.hns -nocite"

rep=1
while [ "$rep" -le "$reps" ]; do
  for shape in $(printf '%s\n' $shapes | shuf); do
    set -- $(plan "$shape") || exit 1
    nodes=$1 cpus=$2
    out="$outdir/$shape/$rep.json"
    if [ -s "$out" ]; then
      echo "have $out, skipping"
      continue
    fi
    mkdir -p "$outdir/$shape"
    mc="$outdir/$shape/minicluster.yaml"
    sed -e "s/^  size: 1\$/  size: $nodes/" \
        -e "s/packing: c7i-16xlarge/packing: $shape/" \
        -e "s/cpu: 32\$/cpu: $cpus/" "$base" >"$mc"
    echo "=== repetition $rep, $shape: $nodes instances, $(date -u +%T)"
    NODES=$nodes SELECTOR="$label=$shape" \
      SCALE_UP="$(up "$shape" "$nodes")" \
      SCALE_DOWN="$(down "$shape")" \
      WHY="$(why "$shape")" \
      MINICLUSTER="$mc" NAME=packing REPEATS=3 APP="$app" \
      bash hack/packing-trial.sh "$out"
    if grep -q not_ready_to_run "$out" 2>/dev/null; then
      # Nothing was asked of the cloud, so this is not a result.
      rm -f "$out"
      echo "STOPPING: the cluster would not take the MiniCluster (see ${out%.json}.logs/check.log)." >&2
      exit 1
    fi
    left=$(kubectl get nodes -l "$label=$shape" --no-headers 2>/dev/null | wc -l)
    if [ "$left" -gt 0 ]; then
      echo "STOPPING: $left $shape instances are still there after the trial." >&2
      echo "Take the pool to 0 by hand: $(down "$shape")" >&2
      exit 1
    fi
  done
  rep=$((rep + 1))
done
