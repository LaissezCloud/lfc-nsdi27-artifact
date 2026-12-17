"""Shared sidecar hooks for the llm-{batch,infer,train}-app workloads.

run_agents.py loads ``<app>-sc.py`` and calls build/up/down around the app
containers. For each app instance ``<ns>_<app>_<i>`` this starts one
``llm-otel-agent`` container named ``<ns>_llmagent-<app>_<i>``: that name does
not start with ``<ns>_<app>_``, so run_evals.py never counts it as an app
replica and down_agents never removes it (``down`` below does).

Environment (set by experiments/llm_eq1_2/run_llm_eq1_2.py):
  LLM_MODEL_NET        docker network of the shared model server (required)
  LLM_MODEL_ENDPOINT   model base URL(s) on that network, comma-separated (required);
                       each agent is pinned to one server (see model_endpoint_for)
  LLM_AGENTS_PER_APP   agent slots reserved per app type for pinning (default 2)
  LLM_DECISIONS_DIR    host dir for decision logs (default <state_dir>/llm-decisions)
  LLM_AGENT_ARGS       extra llm-otel-agent flags (shell-quoted)
  LC_ECONAGENT_IMAGE_PREFIX, LC_CLIENT_NET, LC_CLIENT_NAME_PREFIX, LC_RUN_ID
"""

from __future__ import annotations

import os
import shlex
import subprocess
import time
from pathlib import Path

AGENT_TARGET = "cmd/llm-otel-agent"


def _run(cmd: list[str], check: bool = True, capture: bool = False) -> subprocess.CompletedProcess:
    print("[llm-agent-sidecar]+", " ".join(cmd), flush=True)
    return subprocess.run(cmd, check=check, text=True, capture_output=capture)


def profile_for(app: str) -> str:
    for profile in ("batch", "infer", "train"):
        if app == f"llm-{profile}-app":
            return profile
    raise ValueError(f"llm agent sidecar does not support app {app!r}")


APP_ORDER = ("llm-batch-app", "llm-infer-app", "llm-train-app")


def model_endpoint_for(app: str, idx: int, endpoints: list[str]) -> str:
    """Pin each agent to one model server.

    With one server per GPU and at least len(APP_ORDER) * LLM_AGENTS_PER_APP
    servers, every agent of a run gets a dedicated GPU; with fewer, agents
    share round-robin.
    """
    per_app = int(os.environ.get("LLM_AGENTS_PER_APP", "2") or 2)
    return endpoints[(APP_ORDER.index(app) * per_app + idx - 1) % len(endpoints)]


def agent_image() -> str:
    prefix = os.environ.get("LC_ECONAGENT_IMAGE_PREFIX", "").strip()
    return f"{prefix}:llm-otel-agent" if prefix else "econagent:llm-otel-agent"


def name_prefix() -> str:
    prefix = os.environ.get("LC_CLIENT_NAME_PREFIX", "").strip()
    return f"{prefix}_" if prefix else ""


def agent_name(app: str, idx: int) -> str:
    return f"{name_prefix()}llmagent-{app}_{idx}"


def user_args() -> list[str]:
    """Run as the invoking user so decision logs are writable and owned by them.

    Under rootless Docker, container root already maps to the invoking user and
    an explicit --user would map to an unprivileged subuid instead.
    """
    info = _run(["docker", "info", "--format", "{{.SecurityOptions}}"], check=False, capture=True)
    if "rootless" in (info.stdout or ""):
        return []
    return ["--user", f"{os.getuid()}:{os.getgid()}"]


def build(app: str, count: int, proj_dir: str, state_dir: str, target: str) -> None:
    profile_for(app)
    context = Path(proj_dir) / "apps" / "client-econagent"
    _run(["docker", "build", "-t", agent_image(), "--build-arg", f"TARGET={AGENT_TARGET}", str(context)])


def up(app: str, idx: int, proj_dir: str, state_dir: str, target: str) -> None:
    profile = profile_for(app)
    model_net = os.environ.get("LLM_MODEL_NET", "").strip()
    endpoints = [e.strip() for e in os.environ.get("LLM_MODEL_ENDPOINT", "").split(",") if e.strip()]
    if not model_net or not endpoints:
        raise SystemExit("[llm-agent-sidecar] LLM_MODEL_NET and LLM_MODEL_ENDPOINT must be set; refusing to start an app without its agent")
    client_net = os.environ.get("LC_CLIENT_NET", "").strip() or "lcnet"
    run_id = os.environ.get("LC_RUN_ID", "unassigned")
    decisions = Path(os.environ.get("LLM_DECISIONS_DIR", "").strip() or Path(state_dir) / "llm-decisions") / run_id
    decisions.mkdir(parents=True, exist_ok=True)
    app_name = f"{name_prefix()}{app}_{idx}"
    name = agent_name(app, idx)

    _run(["docker", "rm", "-f", name], check=False, capture=True)
    _run([
        "docker", "run", "-d",
        "--name", name,
        "--network", client_net,
        *user_args(),
        "-v", f"{decisions}:/decisions",
        "--entrypoint", "/econagent",
        agent_image(),
        "-profile", profile,
        "-app", app_name,
        "-model-endpoint", model_endpoint_for(app, idx, endpoints),
        # run_evals reuses container names across runs of one scheduler, so
        # each agent instance gets its own timestamped log.
        "-out", f"/decisions/{name}.{int(time.time())}.jsonl",
        *shlex.split(os.environ.get("LLM_AGENT_ARGS", "")),
    ])
    _run(["docker", "network", "connect", model_net, name])


def down(app: str, proj_dir: str, state_dir: str, target: str) -> None:
    profile_for(app)
    prefix = f"{name_prefix()}llmagent-{app}_"
    ps = _run(["docker", "ps", "-a", "--format", "{{.Names}}"], capture=True)
    names = [n.strip() for n in ps.stdout.splitlines() if n.strip().startswith(prefix)]
    run_id = os.environ.get("LC_RUN_ID", "unassigned")
    decisions = Path(os.environ.get("LLM_DECISIONS_DIR", "").strip() or Path(state_dir) / "llm-decisions") / run_id
    for name in names:
        logs = _run(["docker", "logs", name], check=False, capture=True)
        decisions.mkdir(parents=True, exist_ok=True)
        (decisions / f"{name}.{int(time.time())}.log").write_text((logs.stdout or "") + (logs.stderr or ""), encoding="utf-8")
    if names:
        _run(["docker", "rm", "-f", *names])
