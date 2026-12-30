#!/usr/bin/env bash
# Installs the CRDs, queues, scheduler and controller on the current cluster.
set -euo pipefail
cd "$(dirname "$0")/../.."
kubectl apply -f config/crd/ -f config/rbac/role.yaml
kubectl wait --for=condition=Established --timeout=60s crd/queues.fairshare.io crd/queuebindings.fairshare.io
kubectl apply -f config/samples/namespaces.yaml -f hack/realgpu/queues.yaml
kubectl apply -f deploy/scheduler-deployment.yaml -f deploy/controller-deployment.yaml
for sa in scheduler-sa fairshare-controller; do
  kubectl create clusterrolebinding "${sa}-admin" --clusterrole=cluster-admin \
    --serviceaccount="kube-system:${sa}" --dry-run=client -o yaml | kubectl apply -f -
done
kubectl -n kube-system rollout status deploy/fairshare-controller --timeout=180s
kubectl -n kube-system rollout status deploy/fairshare-scheduler --timeout=180s
