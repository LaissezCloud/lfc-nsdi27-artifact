#!/bin/bash
# Runs inside one Slurm step per allocated node: starts one llama.cpp server per
# GPU visible to the step, records their endpoints, and keeps them alive until
# the step ends. Servers run in the foreground of this step, and the trap
# removes them, so cancelling the job never leaves a container holding a GPU.
#
# usage: model_servers.sh <node-index> <primary-host> <endpoint-dir>
set -euo pipefail

NODE_INDEX="$1"
PRIMARY_HOST="$2"
ENDPOINT_DIR="$3"
: "${MODEL_CTR:?}" "${MODEL_NET:?}" "${MODEL_PATH:?}" "${LLAMA_IMAGE:?}" "${SLOTS:?}" "${MODEL_PORT_BASE:?}"

names=()
cleanup() {
  for n in "${names[@]}"; do docker rm -f "$n" >/dev/null 2>&1 || true; done
}
trap cleanup EXIT INT TERM

# Registry pulls of the multi-GB CUDA image can stall on the grid nodes (whose
# Docker data lives in node-local /tmp and is lost on power-down). With
# LLAMA_IMAGE_TAR set, load a pre-saved copy instead and run it by local tag.
if [[ -n "${LLAMA_IMAGE_TAR:-}" && "${LLM_FAKE_MODEL:-0}" != 1 ]]; then
  : "${LLAMA_IMAGE_LOCAL:?set with LLAMA_IMAGE_TAR}"
  docker image inspect "${LLAMA_IMAGE_LOCAL}" >/dev/null 2>&1 || docker load -q -i "${LLAMA_IMAGE_TAR}" >/dev/null
  LLAMA_IMAGE="${LLAMA_IMAGE_LOCAL}"
fi

if [[ "${LLM_FAKE_MODEL:-0}" == 1 ]]; then
  uuids=(fake)
else
  mapfile -t uuids < <(nvidia-smi --query-gpu=uuid --format=csv,noheader,nounits | sed '/^[[:space:]]*$/d')
fi
(( ${#uuids[@]} > 0 )) || { echo "node ${NODE_INDEX}: no GPU visible in this step" >&2; exit 2; }
local_node=false
[[ "$(hostname -s)" == "${PRIMARY_HOST%%.*}" ]] && local_node=true
ip="$(hostname -I | awk '{print $1}')"

endpoints=()
for g in "${!uuids[@]}"; do
  name="${MODEL_CTR}-n${NODE_INDEX}-g${g}"
  names+=("$name")
  docker rm -f "$name" >/dev/null 2>&1 || true
  if [[ "${local_node}" == true ]]; then
    net_args=(--network "${MODEL_NET}")
    endpoints+=("http://${name}:8080")
  else
    port=$((MODEL_PORT_BASE + g))
    net_args=(-p "${port}:8080")
    endpoints+=("http://${ip}:${port}")
  fi
  if [[ "${LLM_FAKE_MODEL:-0}" == 1 ]]; then
    docker run -d --name "$name" "${net_args[@]}" -e FAKE_LLM_HOST=0.0.0.0 -e FAKE_LLM_PORT=8080 \
      -v "${CLONE}/deploy/slurm/fake_llm_server.py:/fake_llm_server.py:ro" \
      python:3.12-alpine python3 /fake_llm_server.py >/dev/null
  else
    docker run -d --name "$name" "${net_args[@]}" --gpus "\"device=${uuids[$g]}\"" \
      -v "${MODEL_PATH}:/models/model.gguf:ro" "${LLAMA_IMAGE}" \
      -m /models/model.gguf --alias Qwen3-4B-Q4_K_M \
      --host 0.0.0.0 --port 8080 --parallel "${SLOTS}" --ctx-size "$((SLOTS * 16384))" \
      --n-predict "${LLM_MODEL_N_PREDICT:-4096}" --n-gpu-layers 99 --jinja --no-context-shift >/dev/null
  fi
done
printf '%s\n' "${endpoints[@]}" > "${ENDPOINT_DIR}/node-${NODE_INDEX}.tmp"
mv "${ENDPOINT_DIR}/node-${NODE_INDEX}.tmp" "${ENDPOINT_DIR}/node-${NODE_INDEX}"
echo "node ${NODE_INDEX} ($(hostname -s)): ${endpoints[*]}"

# Stay alive while any server runs; exit (and clean up) as soon as one dies.
while true; do
  for n in "${names[@]}"; do
    if [[ "$(docker inspect -f '{{.State.Running}}' "$n" 2>/dev/null)" != true ]]; then
      docker logs "$n" > "${ENDPOINT_DIR}/${n}.log" 2>&1 || true
      echo "node ${NODE_INDEX}: model server $n stopped" >&2
      exit 1
    fi
  done
  sleep 10
done
