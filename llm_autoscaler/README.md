# LLM autoscaler

**Codename:** `llm_autoscaler`

This experiment corresponds to the paragraph "Reasoning Autoscalers" in §7, which quotes three numbers per thinking budget and three reasoning excerpts from these runs. It needs one NVIDIA GPU and is optional; each run took 12-13 minutes on one NVIDIA A40 in the paper's runs. Processing the included logs and building the source tree run on any machine.

## Overview

An inference tenant takes its scaling decisions from a language model (Qwen3-4B, served by llama.cpp) instead of a handwritten autoscaler. The model reads the tenant's state, holdings and market quotes, and returns bids or holds through constrained decoding. It runs on LaissezCloud next to a batch and a training tenant on a 2 H100 + 2 A100 cluster, once per thinking budget: none, low (256 thinking tokens) and high (3072).

`paper/thinking-{none-01,low-02,high-01}/` holds the logs of the three runs used in the paper. The extra source of the LLM autoscaler is in `overlay/`, kept apart from `laissezcloud/` and `evaluation/`, and `evals/` holds the five harness files the runs read.

## Running Experiments

The runs used a branch of the system that differs from `laissezcloud/` and `evaluation/`. `make_tree.py` builds that source tree from `laissezcloud/`, `evaluation/` and `overlay/` and checks every file against the hashes in `overlay/`.

```bash
# In the repository root
$ python3 llm_autoscaler/make_tree.py /tmp/lc-llm
```

We have not run the GPU part from this artifact. The runs did the following, here written for one host.

1. One llama.cpp server on the GPU with model `Qwen3-4B-Q4_K_M.gguf` from
   `https://huggingface.co/Qwen/Qwen3-4B-GGUF/resolve/main/Qwen3-4B-Q4_K_M.gguf`
   (sha256 `7485fe6f11af29433bc51cab58009521f205840f5b4ae3a32fa7f92e8534fdf5`), 2 slots and
   context 2 x 16384, as `experiments/llm_eq1_2/model_servers.sh` in the tree starts it
   (needs the NVIDIA Container Toolkit):
   ```bash
   $ docker network create lc-llm
   $ docker run -d --name lc-llm-model --network lc-llm --gpus all \
       -v $PWD/Qwen3-4B-Q4_K_M.gguf:/models/model.gguf:ro \
       ghcr.io/ggml-org/llama.cpp:server-cuda12-b10830@sha256:c86fa61ea944d5a68a27d83233419965f3db31ffb688e202bbbfd5b8958a4b98 \
       -m /models/model.gguf --alias Qwen3-4B-Q4_K_M --host 0.0.0.0 --port 8080 --parallel 2 --ctx-size 32768 \
       --n-predict 4096 --n-gpu-layers 99 --jinja --no-context-shift
   ```
2. In the tree, once per budget (needs Python >= 3.11):
   ```bash
   $ LLM_AGENT_ARGS="<see table>" python3 experiments/llm_mixed_shadow/run_mixed.py \
     --campaign-root <dir> --evals-root <repo>/llm_autoscaler/evals --variants llm --no-shadow \
     --model-net lc-llm --model-endpoint http://lc-llm-model:8080 \
     --infer-trace <repo>/traces/azure/AzureLLMInferenceTrace_code_1week.head20000.csv
   ```

| run | `LLM_AGENT_ARGS` |
|---|---|
| none | `-decision-timeout 6s -log-windows -log-thinking -thinking off` |
| low | `-decision-timeout 6s -log-windows -log-thinking -thinking on -thinking-budget 256 -thinking-timeout 20s` |
| high | `-decision-timeout 6s -log-windows -log-thinking -thinking on -thinking-budget 3072 -thinking-timeout 45s` |

## Processing Output

```bash
$ ./lc plot llm_autoscaler --data paper     # or --data DIR
```

For new runs, `DIR` holds the three campaign directories renamed as in `paper/`. The script needs Python >= 3.11. It writes into this directory `mb_eq11_1_llmAutoscaler.dat`, `mb_eq11_1_labels.tex` (the macros the paper's text inputs) and `mb_eq11_1_llmAutoscaler.pdf`, with one panel per budget: node prices and holders, and the model's decisions over wall-clock seconds.
