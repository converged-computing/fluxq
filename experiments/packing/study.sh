# The packing study (README.md): every shape, several times,
# one trial at a time, each through trial.sh.
#
#   bash study.sh                       # AWS: 5 repetitions of all 5 shapes
#   REPS=1 bash study.sh c7i-xlarge     # one trial of one shape
#   CLOUD=gcp bash study.sh             # Google: the same on e2-standard
#   CLOUD=gcp FAMILY=c2d-standard bash study.sh   # Google, another family
#   CLOUD=aws-efa bash study.sh         # AWS hpc7a with EFA (NOT YET RUN)
#
# AWS needs the cluster of eks-packing.yaml with the Flux
# Operator on it; Google needs `bash gke.sh up` (with the same
# FAMILY). Both paths have been run; FAMILY=c2d-standard has NOT.
#
# Results go to results/<cloud>/<shape>/<repetition>.json, repetitions from
# 1. A trial that already has a result is skipped, so the study can be
# stopped and started again. Shapes are run in a new random order in each
# repetition. If a trial leaves instances behind, the study stops there.
#
# Settings: CLOUD (aws or gcp, default aws), REPS (default 5), CLUSTER
# (default packing), ZONE (gcp only, default us-central1-a), FAMILY (gcp
# only, default e2-standard: the shapes are <family>-32, -16, -8, -4 and -2),
# OUT (default results/<cloud>, or results/gcp-<series> for another family,
# e.g. results/gcp-c2d), SIZE (the LAMMPS problem; default "16 8 8" on AWS and
# "8 8 8" on Google, which is the same number of atoms per rank).
#
# CLOUD=aws-efa is the EFA arm (README.md, "AWS with EFA"): 192 cores of
# hpc7a as 1, 2, 4 and 8 instances, on the cluster of `bash hpc7a.sh up`.
# Each trial runs both problem sizes (SIZE, default "32 16 12", and SMALL,
# default "16 16 12") over EFA and over TCP on the same nodes, three times
# each. IMAGE names another container image for the pods, e.g. the 2024
# performance study's ghcr.io/converged-computing/metric-lammps-cpu:libfabric-zen4-reax.
# Results go to results/aws-hpc7a. The region is us-east-2
# (AWS_REGION_EFA changes it; a REGION left in the shell by another cloud is
# not read).

set -u
cd "$(dirname "$0")"
cloud=${CLOUD:-aws}
reps=${REPS:-5}
cluster=${CLUSTER:-packing}
zone=${ZONE:-us-central1-a}
family=${FAMILY:-e2-standard}
outdir=results/$cloud
[ "$cloud" = gcp ] && [ "$family" != e2-standard ] && outdir=results/gcp-${family%%-*}
outdir=${OUT:-$outdir}
[ "$cloud" = aws-efa ] && outdir=${OUT:-results/aws-hpc7a}
# The MiniCluster every shape's is made from, and the shape it is written for.
base=minicluster-c7i-16xlarge.yaml first=c7i-16xlarge cpu0=32
region=${AWS_REGION_EFA:-us-east-2}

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
  aws-efa)
    [ -n "${CLUSTER:-}" ] || cluster=packing-hpc7a
    base=minicluster-hpc7a.yaml first=hpc7a-96xlarge cpu0=190
    all="hpc7a-96xlarge hpc7a-48xlarge hpc7a-24xlarge hpc7a-12xlarge"
    size="32 16 12"
    label=eks.amazonaws.com/nodegroup
    # The cpu request is the instance's cores less two: one pod a node.
    plan() {
      case "$1" in
        hpc7a-96xlarge) echo "1 190" ;;
        hpc7a-48xlarge) echo "2 94" ;;
        hpc7a-24xlarge) echo "4 46" ;;
        hpc7a-12xlarge) echo "8 22" ;;
        *) echo "unknown shape: $1" >&2; return 1 ;;
      esac
    }
    up() { echo "eksctl scale nodegroup --region $region --cluster $cluster --name $1 --nodes $2"; }
    down() { echo "eksctl scale nodegroup --region $region --cluster $cluster --name $1 --nodes 0"; }
    asg() { echo "aws autoscaling describe-auto-scaling-groups --region $region --filters Name=tag:eks:cluster-name,Values=$cluster Name=tag:eks:nodegroup-name,Values=$1"; }
    # Why nodes did not come: the group's own record of each launch.
    why() { echo "aws autoscaling describe-scaling-activities --region $region --max-items 20 --auto-scaling-group-name \$($(asg "$1") --query 'AutoScalingGroups[0].AutoScalingGroupName' --output text) --query 'Activities[].[StartTime,StatusCode,Description,StatusMessage]' --output text"; }
    launched() { echo "$(asg "$1") --query 'length(AutoScalingGroups[].Instances[])' --output text"; }
    ;;
  gcp)
    all="$family-32 $family-16 $family-8 $family-4 $family-2"
    size="8 8 8"
    label=cloud.google.com/gke-nodepool
    plan() {
      case "$1" in
        "$family-32") echo "1 16" ;;
        "$family-16") echo "2 8" ;;
        "$family-8") echo "4 4" ;;
        "$family-4") echo "8 2" ;;
        "$family-2") echo "16 1" ;;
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
    echo "CLOUD must be aws, aws-efa or gcp" >&2
    exit 2
    ;;
esac
set -- ${@:-$all}
shapes="$*"
set -- ${SIZE:-$size}
# Where fi_info and fi_pingpong are, in either EFA image.
[ "$cloud" = aws-efa ] && export IN_BROKER='export PATH=$PATH:/opt/amazon/efa/bin:/usr/local/bin;'
# On hpc7a flux-secretary gets one attempt: its later ones (one rank a node,
# ten minutes each) are dear there and are not the measurement.
once=""
[ "$cloud" = aws-efa ] && once="--attempts 1 "
lmp() { echo "flux python -m fluxsecretary.cli run $once-- lmp -v x $1 -v y $2 -v z $3 -in in.reaxff.hns -nocite"; }
app=$(lmp "$@")
apps="" apps1="" probe="" runs=3
if [ "$cloud" = aws-efa ]; then
  # The same image and nodes for both networks; only Open MPI's transport
  # changes. The EFA setting cannot fall back to TCP: without a working EFA
  # the run fails. The TCP setting is Open MPI's own TCP, as on c7i.
  efa="env OMPI_MCA_pml=cm OMPI_MCA_mtl=ofi FI_PROVIDER=efa"
  tcp="env OMPI_MCA_pml=ob1 OMPI_MCA_btl=^ofi,openib"
  small=$(lmp ${SMALL:-16 16 12})
  apps="efa-large|$efa $app
tcp-large|$tcp $app
efa-small|$efa $small
tcp-small|$tcp $small"
  if [ -n "${EFA_DEBUG:-}" ]; then
    # Not the study: short jobs that show which MPI settings start at all,
    # after the first trial failed with "PMI-1 wire protocol error". Every
    # line ends in true so that one failure does not end the trial.
    outdir=${OUT:-results/aws-hpc7a-debug}
    runs=1
    j="lmp -v x 4 -v y 4 -v z 4 -in in.reaxff.hns -nocite"
    apps="info|ompi_info 2>&1 | grep -iE 'pmi|flux|schizo|ofi|pml|mtl|btl|prefix'; which lmp mpirun; ldd \$(which lmp) | grep -iE 'mpi|fabric|pmi'; env | grep -E '^(FI_|OMPI_|PMI|LD_LIBRARY|FLUX_PMI)'; ls /opt/amazon /opt/amazon/efa/bin 2>&1; flux version; true
host|flux run -t 1m -n 4 hostname; true
default-4|flux run -t 3m -n 4 $j; true
default-96|flux run -t 3m -n 96 $j; true
default-192|flux run -t 3m -n 192 $j; true
efa-4|$efa flux run -t 3m -n 4 $j; true
efa-192|$efa flux run -t 3m -n 192 $j; true
tcp-4|$tcp flux run -t 3m -n 4 $j; true
tcp-192|$tcp flux run -t 3m -n 192 $j; true
pmi2-192|flux run -t 3m -o pmi=pmi2 -n 192 $j; true
pmix-192|flux run -t 3m -o pmi=pmix -n 192 $j; true"
    debug1=$apps
    # Two or more instances: the first EFA job between nodes printed the
    # LAMMPS banner and then nothing (2026-12-10). In order: libfabric alone
    # between two nodes; the smallest MPI job over EFA with Open MPI and
    # libfabric saying what they chose; then larger ones, and TCP to compare.
    apps="ping|flux exec -r 0 timeout 40 fi_pingpong -p efa -e rdm & sleep 5; flux exec -r 1 timeout 30 fi_pingpong -p efa -e rdm \$(flux exec -r 0 hostname -i | head -1); wait; true
fabrics|fi_info -p efa 2>&1 | grep -E 'fabric|domain|type|protocol'; true
tcp-2|$tcp flux run -t 2m -N 2 -n 2 $j; true
efa-2-verbose|env FI_LOG_LEVEL=warn OMPI_MCA_mtl_base_verbose=100 OMPI_MCA_pml_base_verbose=10 $efa flux run -t 90s -N 2 -n 2 $j 2>&1 | tail -150; true
default-2|flux run -t 90s -N 2 -n 2 $j; true
efa-2|$efa flux run -t 90s -N 2 -n 2 $j; true
efa-8|$efa flux run -t 90s -N 2 -n 8 $j; true
efa-192|$efa flux run -t 2m -N 2 -n 192 $j; true
tcp-192|$tcp flux run -t 2m -N 2 -n 192 $j; true"
  fi
  # One instance has no network between its ranks, so there is one setting,
  # Open MPI's shared memory (what the TCP setting uses inside a node). It is
  # also the only one that starts there: with 192 ranks on one EFA device,
  # libfabric's fi_domain fails with "Cannot allocate memory" (96 ranks on a
  # device work; found 2026-12-10).
  apps1="shm-large|$tcp $app
shm-small|$tcp $small"
  [ -n "${EFA_DEBUG:-}" ] && apps1=$debug1
  probe='fi_info -p efa -t FI_EP_RDM 2>&1 | head -20; ompi_info --version 2>&1; flux exec -r all -l sh -c "ls /dev/infiniband 2>&1"'
fi

type launched >/dev/null 2>&1 || launched() { :; }
short=0   # trials in a row that the cloud had no capacity for
rep=${FROM:-1}   # FROM=3 REPS=3 runs repetition 3 alone
while [ "$rep" -le "$reps" ]; do
  for shape in $(printf '%s\n' $shapes | shuf); do
    set -- $(plan "$shape") || exit 1
    nodes=$1 cpus=$2
    out="$outdir/$shape/$rep.json"
    if grep -q '"outcome": "no_capacity"' "$out" 2>/dev/null; then
      # The cloud did not supply the instances, so the trial is still owed:
      # keep the attempt (it is a capacity observation) and ask again.
      keep="$outdir/$shape/no-capacity/$rep-$(date -u +%Y%m%dT%H%M%S -r "$out")"
      mkdir -p "$outdir/$shape/no-capacity"
      mv "$out" "$keep.json"
      [ -d "${out%.json}.logs" ] && mv "${out%.json}.logs" "$keep.logs"
      echo "no capacity last time for $out (kept as $keep.json), asking again"
    fi
    if [ -s "$out" ]; then
      echo "have $out, skipping"
      continue
    fi
    mkdir -p "$outdir/$shape"
    mc="$outdir/$shape/minicluster.yaml"
    sed -e "s/^  size: 1\$/  size: $nodes/" \
        -e "s/packing: $first/packing: $shape/" \
        -e "s/cpu: $cpu0\$/cpu: $cpus/" \
        ${IMAGE:+-e "s|^    - image: .*|    - image: $IMAGE|"} "$base" >"$mc"
    if [ "$(kubectl get nodes -l "$label=$shape" --no-headers 2>/dev/null | wc -l)" -gt 0 ]; then
      echo "STOPPING: $shape already has instances up, from another trial or one still running." >&2
      exit 1
    fi
    these=$apps
    [ "$nodes" = 1 ] && [ -n "$apps1" ] && these=$apps1
    echo "=== repetition $rep, $shape: $nodes instances, $(date -u +%T)"
    NODES=$nodes SELECTOR="$label=$shape" \
      SCALE_UP="$(up "$shape" "$nodes")" \
      SCALE_DOWN="$(down "$shape")" \
      WHY="$(why "$shape")" LAUNCHED="$(launched "$shape")" \
      MINICLUSTER="$mc" NAME=packing REPEATS=$runs APP="$app" APPS="$these" PROBE="$probe" \
      bash trial.sh "$out"
    if grep -q request_refused "$out" 2>/dev/null; then
      # The command that asks for the nodes failed, so nothing was measured.
      echo "STOPPING: the request for nodes failed:" >&2
      cat "${out%.json}.logs/scale-up.log" >&2
      rm -f "$out"
      exit 1
    fi
    if grep -q no_capacity "$out" 2>/dev/null; then short=$((short + 1)); else short=0; fi
    if [ "$cloud" = aws-efa ] && [ "$short" -ge "$(echo $shapes | wc -w)" ]; then
      echo "STOPPING: no capacity for $short trials in a row (reasons in each trial's why.log)." >&2
      exit 3
    fi
    if [ "$cloud" = aws-efa ] && ! grep -Eq '"outcome": "(completed|no_capacity)"' "$out" 2>/dev/null; then
      # These instances are dear: a trial that fails for any reason but
      # capacity stops the study instead of being repeated on every shape.
      echo "STOPPING: $out did not complete (logs in ${out%.json}.logs)." >&2
      exit 1
    fi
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
