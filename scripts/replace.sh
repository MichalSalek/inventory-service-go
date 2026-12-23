#!/usr/bin/env bash
# Rolls the inventory of a running platform over to another image, pod by pod.
set -euo pipefail
kubectl -n shop set image deployment/inventory "inventory=$1"
kubectl -n shop rollout status deployment/inventory --timeout=300s
kubectl -n shop get pods -l app.kubernetes.io/name=inventory \
  -o custom-columns=POD:.metadata.name,IMAGE:.spec.containers[0].image,RESTARTS:.status.containerStatuses[0].restartCount
sleep 5 # orders that only the new pods answer
