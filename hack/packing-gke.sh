# The GKE cluster for the Google arm of the packing study
# (docs/experiments/packing.md).
#
#   bash hack/packing-gke.sh up      # cluster, one pool per shape at zero, Flux Operator
#   bash hack/packing-gke.sh down    # delete everything
#
# NOT YET RUN. It uses the project gcloud is set to (gcloud config set
# project ...). The cluster is zonal, so every node is in one zone and its
# management fee is covered by Google's free tier for one cluster. While up
# and idle it costs one e2-standard-2, about $0.07 an hour.
#
# Settings: CLUSTER (default packing), ZONE (default us-central1-a).

set -eu
cluster=${CLUSTER:-packing}
zone=${ZONE:-us-central1-a}

case "${1:-}" in
  up)
    gcloud container clusters create "$cluster" --zone "$zone" \
      --machine-type e2-standard-2 --num-nodes 1 --node-labels packing=system
    # 32 vCPUs when scaled to its maximum: 1, 2, 4, 8 and 16 instances.
    for shape in e2-standard-32 e2-standard-16 e2-standard-8 e2-standard-4 e2-standard-2; do
      gcloud container node-pools create "$shape" --cluster "$cluster" --zone "$zone" \
        --machine-type "$shape" --num-nodes 0 --node-labels "packing=$shape"
    done
    gcloud container clusters get-credentials "$cluster" --zone "$zone"
    kubectl apply -f https://raw.githubusercontent.com/flux-framework/flux-operator/main/examples/dist/flux-operator.yaml
    kubectl get nodes
    ;;
  down)
    gcloud container clusters delete "$cluster" --zone "$zone" --quiet
    ;;
  *)
    echo "usage: bash hack/packing-gke.sh up|down" >&2
    exit 2
    ;;
esac
