#!/usr/bin/env bash
# Turns an Ubuntu VM with NVIDIA drivers into a one-node k3s GPU cluster.
#   IMAGE_TAR  saved scheduler image (docker save, may be gzipped)
#   SLICES     share each GPU this many times (default 1 = whole GPUs)
set -euo pipefail
cd "$(dirname "$0")/../.."
nvidia-smi -L
# Keep the driver loaded between jobs.
nvidia-smi -pm 1 >/dev/null
if ! command -v nvidia-container-runtime >/dev/null; then
  curl -fsSL https://nvidia.github.io/libnvidia-container/gpgkey | gpg --dearmor --yes -o /usr/share/keyrings/nvidia-ct.gpg
  curl -fsSL https://nvidia.github.io/libnvidia-container/stable/deb/nvidia-container-toolkit.list |
    sed 's#deb https://#deb [signed-by=/usr/share/keyrings/nvidia-ct.gpg] https://#' > /etc/apt/sources.list.d/nvidia-ct.list
  apt-get update -qq && apt-get install -y -qq nvidia-container-toolkit
fi
curl -fsSL https://get.k3s.io | INSTALL_K3S_VERSION=v1.29.15+k3s1 sh -s - \
  --default-runtime=nvidia --disable=traefik --disable=metrics-server --write-kubeconfig-mode=600
export KUBECONFIG=/etc/rancher/k3s/k3s.yaml
until kubectl get nodes 2>/dev/null | grep -q ' Ready'; do sleep 2; done
k3s ctr images pull nvcr.io/nvidia/k8s/cuda-sample:nbody >/dev/null &
pull=$!
gunzip -cf "${IMAGE_TAR}" | k3s ctr images import -
config="version: v1"
if [[ "${SLICES:-1}" -gt 1 ]]; then
  config+=$'\n'"sharing: {timeSlicing: {resources: [{name: nvidia.com/gpu, replicas: ${SLICES}}]}}"
fi
kubectl create configmap nvidia-plugin -n kube-system --from-literal=config.yaml="${config}" --dry-run=client -o yaml | kubectl apply -f -
kubectl apply -f hack/realgpu/device-plugin.yaml
wait "${pull}"
until kubectl get nodes -o jsonpath='{.items[0].status.allocatable}' | grep -q '"nvidia.com/gpu":"[1-9]'; do sleep 2; done
bash hack/realgpu/deploy.sh
kubectl get nodes -o wide
