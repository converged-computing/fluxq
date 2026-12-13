# The GKE cluster for the Google arm of the packing study
# (README.md).
#
#   bash gke.sh up      # cluster, one pool per shape at zero, Flux Operator
#   bash gke.sh pools   # add one pool per shape to a cluster that is already up
#   bash gke.sh down    # delete everything
#
#   FAMILY=c2d-standard bash gke.sh up     # another family's shapes
#
# It uses the project gcloud is set to (gcloud config set
# project ...). The cluster is zonal, so every node is in one zone and its
# management fee is covered by Google's free tier for one cluster. While up
# and idle it costs one e2-standard-2, about $0.07 an hour.
#
# Settings: CLUSTER (default packing), ZONE (default us-central1-a), FAMILY
# (default e2-standard; the pools are <family>-32, -16, -8, -4 and -2). The
# operator's node is an e2-standard-2 whatever the family.

set -eu
cluster=${CLUSTER:-packing}
zone=${ZONE:-us-central1-a}
family=${FAMILY:-e2-standard}

pools() {
  # 32 vCPUs when scaled to its maximum: 1, 2, 4, 8 and 16 instances.
  for shape in $family-32 $family-16 $family-8 $family-4 $family-2; do
    gcloud container node-pools create "$shape" --cluster "$cluster" --zone "$zone" \
      --machine-type "$shape" --num-nodes 0 --node-labels "packing=$shape"
  done
}

case "${1:-}" in
  up)
    gcloud container clusters create "$cluster" --zone "$zone" \
      --machine-type e2-standard-2 --num-nodes 1 --node-labels packing=system
    pools
    gcloud container clusters get-credentials "$cluster" --zone "$zone"
    kubectl apply -f https://raw.githubusercontent.com/flux-framework/flux-operator/main/examples/dist/flux-operator.yaml
    kubectl get nodes
    ;;
  pools)
    gcloud container clusters get-credentials "$cluster" --zone "$zone"
    pools
    ;;
  down)
    gcloud container clusters delete "$cluster" --zone "$zone" --quiet
    ;;
  *)
    echo "usage: bash gke.sh up|pools|down" >&2
    exit 2
    ;;
esac
