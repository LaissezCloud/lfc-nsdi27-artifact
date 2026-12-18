#!/usr/bin/env python3
from __future__ import annotations

import argparse
import ast
import bisect
import itertools
import hashlib
import json
import os
import fnmatch
import re
import shlex
import socket
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path
import csv

# ------------- CLI & config parsing -------------

DEFAULT_MASTER_SEED = 20260316
STATS_HEADER = [
    "app",
    "app_id",
    "start_time",
    "exec_time",
    "work_done",
    "slo_pass",
    "slo_rate",
    # goal_attainment is the cross-app comparable measure: the fraction of the
    # app's own goal that it achieved, in [0,1], defined identically for
    # batch/infer/train. slo_rate is NOT comparable across apps -- for train it
    # carries raw throughput (work/tick, can exceed 1.0) while batch reports a
    # clamped fraction. Threshold on goal_attainment, not slo_rate.
    "goal_attainment",
    "resource_exchanges",
    "reconfig_duration_ms",
    # total_spend is the app's own budget accounting: the sum over ticks of the
    # per-tick rent it paid (fsms: initialBudget - budget / totalSpend), in the
    # units its budget is denominated in. spend.csv is a RATE timeline (best
    # bid per held node at event times), not money -- never sum it as cost.
    "total_spend",
    # Hard budget limit (fsms/budgetlimit.go): whether the tenant ran out of budget, the tick in which it
    # did, and the node-ticks it held afterwards while its nodes drained, which
    # nobody pays for (the same in every arm).
    "bankrupt",
    "budget_exhausted_tick",
    "unpaid_node_ticks",
    # Inference only (empty for other apps): goal_attainment is
    # requests_on_time / requests_total (the paper's "fraction of responses
    # meeting the latency objective"); goal_attainment_windows is the fraction
    # of 30-tick windows without a shortfall.
    "requests_total",
    "requests_on_time",
    "goal_attainment_windows",
]

def parse_args():
    p = argparse.ArgumentParser(
        description="Run LaissezCloud experiments (build, run, collect logs)."
    )
    p.add_argument(
        "--scheduler",
        choices=["fcfs", "fcfs-preempt", "lfc"],
        help="Scheduler type.",
    )
    p.add_argument(
        "--project-path",
        help="Path to the evaluation directory (Makefile lives here).",
    )
    p.add_argument(
        "--num-reps",
        type=int,
        default=1,
        help="Number of times to repeat each experiment.",
    )
    p.add_argument(
        "--master-seed",
        type=int,
        default=DEFAULT_MASTER_SEED,
        help=f"Master seed for deterministic ad hoc experiment templates (default: {DEFAULT_MASTER_SEED}).",
    )
    p.add_argument(
        "--preempt-file",
        help="Preempt file name/path (required for fcfs-preempt).",
    )
    p.add_argument(
        "--non-preempt-price-factor",
        type=float,
        default=1.0,
        help="Price multiplier applied to non-preemptor apps in fcfs-preempt (default: 1.0).",
    )
    p.add_argument(
        "--cluster-config",
        help="Path to cluster config file (will be copied to project_root/cluster.json).",
    )
    p.add_argument(
        "--experiment-config",
        help="Path to JSON experiment config.",
    )
    p.add_argument(
        "--run-plan-config",
        help="Optional path to explicit run-plan JSON with baseline_runs and experiment_runs.",
    )
    p.add_argument(
        "--results-dir",
        help="Directory under which timestamped run directories will be created.",
    )
    p.add_argument(
        "--timeout-seconds",
        type=int,
        default=300,
        help="Per-experiment timeout in seconds (default: 300 = 5 minutes).",
    )
    p.add_argument(
        "--pre-app-warmup-seconds",
        type=int,
        default=0,
        help=(
            "Optional delay after cluster startup and before launching app containers. "
            "Useful when the cloud needs a short repricing warmup before apps acquire nodes."
        ),
    )
    p.add_argument(
        "--no-teardown",
        action="store_true",
        help="Do NOT teardown apps/cluster after each experiment.",
    )
    p.add_argument(
        "--dry-run",
        action="store_true",
        help="Print commands only; do not execute them or query Docker.",
    )
    p.add_argument(
        "--reparse-existing-run",
        help="Rebuild util.csv, price.csv, spend.csv, stats.csv, and per_app/*.csv from logs/ in an existing scheduler result directory.",
    )
    # ---- per-run isolation (LC_RUN_ID) ----
    p.add_argument("--run-id", default=None,
                   help="Stable run id for this unit (default: auto timestamp+pid). "
                        "Must match [A-Za-z0-9][A-Za-z0-9._-]{0,63}.")
    p.add_argument("--workspace-base", default=None,
                   help="Base dir for the per-run workspace <base>/lc-ws/<run-id>/ "
                        "(default: $LC_WORKSPACE_BASE or <project>/.lc-workspace).")
    p.add_argument("--namespace", default=None,
                   help="Docker resource namespace (default: 8 hex from sha256(run-id)).")
    p.add_argument("--port-base", type=int, default=None,
                   help="Base for host port allocation (default 40000; shifted if busy).")
    p.add_argument("--compose-project", default=None,
                   help="Compose project name (default lc-<namespace>).")
    # [artifact] the two options below are additions of the artifact's harness.
    p.add_argument("--net-name", default=None,
                   help="Unit bridge network name (default lcnet-<namespace>).")
    p.add_argument("--ephemeral-ports", action="store_true",
                   help="Publish every host port as 0 (Docker picks a free port), "
                        "so concurrent units never race for host ports. Clients "
                        "reach the market over the unit network, not host ports.")
    p.add_argument("--no-host-ports", action="store_true",
                   help="Publish no host port at all: compose runs a copy of "
                        "deploy/compose.yaml without its `ports:` lists. Nothing "
                        "on the host talks to a unit, and a rootless dockerd can "
                        "pick a published port that a host socket already uses.")
    p.add_argument("--no-isolation", action="store_true",
                   help="Disable per-run namespacing; use legacy fixed Docker "
                        "names/network/ports (single-stack behaviour).")
    p.add_argument("--source-root", default=None,
                   help="Staged immutable source snapshot root (carries "
                        "digests.json); enables content-addressed image tags.")
    p.add_argument("--record-image-digests", default=None,
                   help="After the build, resolve the content-addressed image "
                        "digests and write them to this path (idempotent; used "
                        "by the lcslurm runner for artifact replay).")
    return p.parse_args()


def load_experiment_config(path: Path):
    """
    Expected JSON shape: { "app-name": value, ... } where value is:
      - int -> fixed copy count
      - [int, int, ...] -> explicit list
      - "2,6" -> comma-separated list
      - "[1:8]" -> inclusive integer range 1..8
    """
    with path.open() as f:
        raw = json.load(f)

    app_to_counts = {}
    for app, v in raw.items():
        if isinstance(v, int):
            counts = [v]
        elif isinstance(v, list):
            counts = [int(x) for x in v]
        elif isinstance(v, str):
            s = v.strip()
            if s.startswith("[") and s.endswith("]") and ":" in s:
                inner = s[1:-1]
                start_s, end_s = inner.split(":", 1)
                start = int(start_s.strip())
                end = int(end_s.strip())
                if start > end:
                    raise ValueError(f"Invalid range for {app}: {s}")
                counts = list(range(start, end + 1))
            else:
                counts = [int(x.strip()) for x in s.split(",") if x.strip()]
        else:
            raise ValueError(f"Unsupported value type for {app}: {v!r}")
        if not counts:
            raise ValueError(f"No counts for app {app}")
        app_to_counts[app] = sorted(counts)
    return app_to_counts


def stable_seed(*parts: object) -> int:
    h = hashlib.sha256()
    for part in parts:
        h.update(str(part).encode("utf-8"))
        h.update(b"\0")
    return int.from_bytes(h.digest()[:8], "big") & 0x7FFFFFFF


# ------------- per-run isolation (LC_RUN_ID) -------------
#
# A "unit" (one lcslurm run unit, or one direct local run_evals.py call) owns an
# isolated runtime described by (LC_RUN_ID, LC_NAMESPACE, LC_PORT_BASE) plus a
# per-run workspace. Everything it generates (cluster.json, preempt.lst,
# collector output, client state, compose project/network/container names, host
# port bindings) is a pure function of these, so two units never share a
# host-global mutable resource. When these are unset the legacy fixed identities
# are used, so a plain `docker compose up` is byte-for-byte unchanged.

RUN_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")

# host port = LC_PORT_BASE + offset (container-internal ports are unchanged).
PORT_OFFSETS = {
    "exchange": 0,
    "otlp": 1000,
    "otel_grpc": 1001,
    "jaeg_ui": 1002,
    "prom": 1003,
    # sets LC_DASHBOARD_HOST_PORT, so units on one node do not share port 8088.
    # 1004 stays inside the probed block; blocks are shifted 1024 apart.
    "dashboard": 1004,
}


def namespace_from_run_id(run_id: str) -> str:
    """Short unique token for Docker names, from sha256(LC_RUN_ID)."""
    return hashlib.sha256(run_id.encode("utf-8")).hexdigest()[:8]


def sanitize_docker_name(name: str) -> str:
    """Make a string a valid Docker project/container/network name fragment.

    Docker allows only [a-z0-9_-] and requires the name to start with an
    alphanumeric. Uppercase is folded to lowercase (run ids may carry it; a
    project name like 'lc-concA' would be rejected by Docker).
    """
    out = re.sub(r"[^a-z0-9_-]", "-", name.lower())
    out = out.strip("-_")
    if not out:
        out = "lc"
    if not (out[0].isalnum()):
        out = "lc" + out
    return out


def default_run_id() -> str:
    return time.strftime("lc_%Y%m%d_%H%M%S", time.gmtime()) + "_" + format(os.getpid() & 0xffff, "04x")


def _host_port_free(port: int) -> bool:
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    try:
        s.bind(("0.0.0.0", port))
        return True
    except OSError:
        return False
    finally:
        s.close()


def ws_path(rel: str, project_root: Path, iso: dict) -> Path:
    """Absolute path to a generated file in the per-run workspace (isolated),
    or in the project root (legacy). Used for mounts like PREEMPT_FILE."""
    if iso.get("isolated") and iso.get("lc_workspace"):
        return Path(iso["lc_workspace"]) / rel
    return Path(project_root) / rel


def app_start_barrier_paths(project_root: Path, iso: dict, run_name: str):
    """Return the host and in-container paths for one run's start marker."""
    if iso.get("isolated"):
        state_dir = Path(iso["env"]["LC_CLIENT_STATE_DIR"])
    else:
        state_dir = project_root / "apps" / "client-econagent" / "appstate"
    run_id = str(iso.get("lc_run_id") or "default")
    suffix = hashlib.sha256(f"{run_id}\0{run_name}".encode()).hexdigest()[:16]
    name = f".lfc-simulation-start-{suffix}"
    return state_dir / name, f"/src/{name}"


def prepare_app_start_barrier(project_root: Path, iso: dict, run_name: str, dry_run: bool, log_file=None):
    host_path, container_path = app_start_barrier_paths(project_root, iso, run_name)
    if not dry_run:
        host_path.parent.mkdir(parents=True, exist_ok=True)
        host_path.unlink(missing_ok=True)
        for stale_ready in host_path.parent.glob(host_path.name + ".ready.*"):
            stale_ready.unlink()
    append_log_line(log_file, f"[simulation-start] prepared barrier {container_path}")
    return host_path, container_path


def app_start_ready_paths(host_barrier: Path, mapping, name_prefix: str = ""):
    prefix = f"{name_prefix}_" if name_prefix else ""
    return [
        Path(f"{host_barrier}.ready.{prefix}{app}_{idx}")
        for app, count in mapping.items()
        for idx in range(1, int(count) + 1)
        if int(count) > 0
    ]


# Readiness covers real per-app initialisation: infer-app parses a ~693MB
# trace before it can connect. Override with LFC_APP_READY_TIMEOUT_SECONDS.
DEFAULT_APP_READY_TIMEOUT_SECONDS = float(
    os.environ.get("LFC_APP_READY_TIMEOUT_SECONDS", "300") or 300
)


def wait_for_app_start_readiness(ready_paths, dry_run: bool, timeout_seconds: float = None, log_file=None):
    if timeout_seconds is None:
        timeout_seconds = DEFAULT_APP_READY_TIMEOUT_SECONDS
    if dry_run:
        append_log_line(log_file, f"[simulation-start] would wait for {len(ready_paths)} ready marker(s)")
        return
    deadline = time.monotonic() + timeout_seconds
    missing = list(ready_paths)
    while missing and time.monotonic() < deadline:
        missing = [path for path in missing if not path.is_file()]
        if missing:
            time.sleep(0.1)
    if missing:
        names = ", ".join(path.name for path in missing)
        raise RuntimeError(f"timed out waiting for app startup readiness: {names}")
    append_log_line(log_file, f"[simulation-start] all {len(ready_paths)} app container(s) ready")


def release_app_start_barrier(host_path: Path, container_path: str, dry_run: bool, log_file=None):
    if not dry_run:
        host_path.touch(exist_ok=False)
    append_log_line(log_file, f"[simulation-start] released barrier {container_path}")


# Cached copy of the Azure LLM inference trace, staged with the snapshot.
INFER_TRACE_CACHE = (
    Path(__file__).resolve().parents[1]
    / "trace-cache"
    / "AzureLLMInferenceTrace_code_1week.csv"
)
# [artifact] the trace file can be given explicitly (the artifact's ./lc points
# it at traces/azure/...); unset keeps the location above.
if os.environ.get("LC_INFER_TRACE_FILE", "").strip():
    INFER_TRACE_CACHE = Path(os.environ["LC_INFER_TRACE_FILE"].strip()).resolve()


def client_launch_env(seed_base, container_barrier_path: str, slot_offset: int = 0):
    env = {"LFC_SIMULATION_START_BARRIER": container_barrier_path}
    # A baseline (alone) run of slot k starts its one tenant as instance 1; the
    # offset lets run_agents.py apply slot k's per-slot env (NAME__SLOT<k>).
    env["LC_SLOT_OFFSET"] = str(int(slot_offset))
    if seed_base is not None:
        env["LFC_APP_SEED_BASE"] = seed_base
    # Use the cached trace; without it the infer app downloads the ~693MB
    # Azure LLM trace, which takes longer than the startup-readiness window.
    if INFER_TRACE_CACHE.is_file():
        env["LFC_INFER_TRACE_PATH"] = str(INFER_TRACE_CACHE)
    return env


def pick_port_base(base: int, attempts: int = 256) -> int:
    """Return a base whose exchange host port (base+0) is free; else shift it."""
    for i in range(attempts):
        if _host_port_free(base + i * 1024):
            return base + i * 1024
    return base + (attempts - 1) * 1024


def resolve_isolation(args, project_root: Path) -> dict:
    """Resolve LC_RUN_ID / namespace / port base / workspace / compose identity.

    Returns a dict consumed by the make invocations and the run manifest.
    --no-isolation forces the legacy fixed names (LC_NAMESPACE empty, no
    workspace copies beyond the source tree).
    """
    no_iso = bool(getattr(args, "no_isolation", False))
    if no_iso:
        ws = project_root / ".lc-workspace" / (args.run_id or "default")
        return {
            "lc_run_id": args.run_id or "default",
            "lc_namespace": "",
            "lc_port_base": None,
            "lc_workspace": str(ws),
            "lc_compose_project": "laissezcloud",
            "lc_net": "lcnet",
            "isolated": False,
            "env": {},
        }

    run_id = args.run_id or default_run_id()
    if not RUN_ID_RE.fullmatch(run_id):
        raise SystemExit(f"invalid --run-id: {run_id!r} (must match [A-Za-z0-9][A-Za-z0-9._-]{{0,63}})")
    # namespace drives Docker names -> must be a valid name fragment. Derived
    # namespaces are lowercase hex; an explicit one is sanitised (Docker
    # rejects uppercase in project/network names).
    ns = sanitize_docker_name(args.namespace) if args.namespace else namespace_from_run_id(run_id)

    # workspace root
    base = Path(args.workspace_base).resolve() if args.workspace_base else \
        (Path(os.environ["LC_WORKSPACE_BASE"]).resolve() if os.environ.get("LC_WORKSPACE_BASE")
         else project_root / ".lc-workspace")
    ws = base / "lc-ws" / run_id

    # port base
    port_base = int(args.port_base) if args.port_base is not None else 40000
    port_base = pick_port_base(port_base)

    project_name = sanitize_docker_name(args.compose_project) if args.compose_project else f"lc-{ns}"
    net_name = sanitize_docker_name(args.net_name) if getattr(args, "net_name", None) else f"lcnet-{ns}"
    prefix = ns

    env = {
        "LC_RUN_ID": run_id,
        "LC_COMPOSE_PROJECT": project_name,
        "LC_NET_NAME": net_name,
        "LC_CLUSTER_JSON": str(ws / "cluster.json"),
        "LC_OUTPUT_DIR": str(ws / "output"),
        "LC_CLIENT_STATE_DIR": str(ws / "client-state"),
        "LC_CLIENT_NET": net_name,
        "LC_CLIENT_NAME_PREFIX": prefix,
        # Per-service container names. docker compose does NOT interpolate
        # `${VAR:-default}` inside `container_name`, so they must be set here
        # explicitly when isolating (compose.yaml's defaults cover the legacy
        # no-env path).
        "LC_OTLP_COL_NAME": f"{ns}_otlp_col",
        "LC_JAEG_UI_NAME": f"{ns}_jaeg_ui",
        "LC_PROMETHEUS_NAME": f"{ns}_prom_ui",
        "LC_EXCHANGE_APP_NAME": f"{ns}_exchange_app",
        "LC_CLOUD_MADCIM_NAME": f"{ns}_cloud_madcim",
        # [artifact] compose.yaml reads LC_DASHBOARD_NAME; a per-unit name lets
        # two units share one Docker daemon.
        "LC_DASHBOARD_NAME": f"{ns}_finance_dashboard",
        "LC_EXCHANGE_HOST_PORT": str(port_base + PORT_OFFSETS["exchange"]),
        "LC_OTLP_HOST_PORT": str(port_base + PORT_OFFSETS["otlp"]),
        "LC_OTEL_GRPC_HOST_PORT": str(port_base + PORT_OFFSETS["otel_grpc"]),
        "LC_JAEG_UI_HOST_PORT": str(port_base + PORT_OFFSETS["jaeg_ui"]),
        "LC_PROM_HOST_PORT": str(port_base + PORT_OFFSETS["prom"]),
        "LC_DASHBOARD_HOST_PORT": str(port_base + PORT_OFFSETS["dashboard"]),
    }
    if getattr(args, "ephemeral_ports", False):
        for _k in ("LC_EXCHANGE_HOST_PORT", "LC_OTLP_HOST_PORT", "LC_OTEL_GRPC_HOST_PORT",
                   "LC_JAEG_UI_HOST_PORT", "LC_PROM_HOST_PORT", "LC_DASHBOARD_HOST_PORT"):
            env[_k] = "0"
        port_base = None
    if getattr(args, "no_host_ports", False):
        env["LC_COMPOSE_FILE"] = str(ws / "compose.no-host-ports.yaml")
        port_base = None
    return {
        "lc_run_id": run_id,
        "lc_namespace": ns,
        "lc_port_base": port_base,
        "lc_workspace": str(ws),
        "lc_compose_project": project_name,
        "lc_net": net_name,
        "isolated": True,
        "env": env,
    }


def write_compose_without_ports(project_root: Path, dst: Path) -> None:
    """[artifact] Copy deploy/compose.yaml without its `ports:` lists (--no-host-ports)."""
    out, skip_indent = [], None
    for line in (project_root / "deploy" / "compose.yaml").read_text().splitlines(keepends=True):
        indent = len(line) - len(line.lstrip())
        if skip_indent is not None:
            if not line.strip() or (indent >= skip_indent and line.lstrip().startswith("-")):
                continue
            skip_indent = None
        if line.strip() == "ports:":
            skip_indent = indent
            continue
        out.append(line)
    dst.parent.mkdir(parents=True, exist_ok=True)
    dst.write_text("".join(out))


def load_preempt_patterns(path: Path | None):
    if path is None:
        return []
    patterns = []
    with path.open() as f:
        for line in f:
            line = line.strip()
            if not line or line.startswith("#"):
                continue
            patterns.append(line)
    return patterns


def is_priority_app(app_id: str, patterns):
    if not app_id or not patterns:
        return False
    return any(fnmatch.fnmatchcase(app_id, pattern) for pattern in patterns)


def expand_experiments(app_to_counts):
    """
    Returns a list of (exp_id, mapping) where mapping is {app: num_clients}.
    """
    apps = sorted(app_to_counts.keys())
    all_lists = [app_to_counts[a] for a in apps]
    experiments = []
    for idx, combo in enumerate(itertools.product(*all_lists), start=1):
        mapping = dict(zip(apps, combo))
        experiments.append((idx, mapping))
    return experiments


def load_run_plan_config(path: Path):
    with path.open() as f:
        raw = json.load(f)

    def normalize_run(entry, index, kind):
        if not isinstance(entry, dict):
            raise ValueError(f"{kind}[{index}] must be an object")
        name = entry.get("name")
        mapping = entry.get("mapping")
        if not name or not isinstance(name, str):
            raise ValueError(f"{kind}[{index}] missing string 'name'")
        if not isinstance(mapping, dict) or not mapping:
            raise ValueError(f"{kind}[{index}] missing non-empty 'mapping'")
        norm_mapping = {str(app): int(count) for app, count in mapping.items()}
        seed_bases_raw = entry.get("seed_bases", {})
        if seed_bases_raw is None:
            seed_bases_raw = {}
        if not isinstance(seed_bases_raw, dict):
            raise ValueError(f"{kind}[{index}] 'seed_bases' must be an object")
        seed_bases = {str(app): int(seed) for app, seed in seed_bases_raw.items()}
        metadata = entry.get("metadata", {})
        if metadata is None:
            metadata = {}
        if not isinstance(metadata, dict):
            raise ValueError(f"{kind}[{index}] 'metadata' must be an object")
        return {
            "name": name,
            "mapping": norm_mapping,
            "seed_bases": seed_bases,
            "metadata": metadata,
        }

    return {
        "baseline_runs": [
            normalize_run(entry, idx, "baseline_runs")
            for idx, entry in enumerate(raw.get("baseline_runs", []), start=1)
        ],
        "experiment_runs": [
            normalize_run(entry, idx, "experiment_runs")
            for idx, entry in enumerate(raw.get("experiment_runs", []), start=1)
        ],
    }


# ------------- command runner & helpers -------------

def append_log_line(log_file, line=""):
    if log_file is None:
        return
    log_file.write(line)
    if not line.endswith("\n"):
        log_file.write("\n")
    log_file.flush()


def append_log_block(log_file, title, text):
    if log_file is None:
        return
    append_log_line(log_file, f"===== {title} =====")
    if text:
        log_file.write(text)
        if not text.endswith("\n"):
            log_file.write("\n")
    else:
        append_log_line(log_file, "<empty>")
    append_log_line(log_file, f"===== end {title} =====")
    append_log_line(log_file)
    log_file.flush()


def write_run_log_header(log_file, run_kind, run_name, scheduler, mapping, exp_dir):
    append_log_line(log_file, f"Run kind: {run_kind}")
    append_log_line(log_file, f"Run name: {run_name}")
    append_log_line(log_file, f"Scheduler: {scheduler}")
    if mapping is not None:
        mapping_str = ", ".join(f"{app}={cnt}" for app, cnt in sorted(mapping.items()))
        append_log_line(log_file, f"Mapping: {mapping_str}")
    append_log_line(log_file, f"Result directory: {exp_dir}")
    append_log_line(log_file, f"Started at: {datetime.now().isoformat()}")
    append_log_line(log_file)


def write_run_metadata(exp_dir: Path, metadata):
    if not metadata:
        return
    with (exp_dir / "run_metadata.json").open("w") as f:
        json.dump(metadata, f, indent=2, sort_keys=True)


def run_cmd(cmd, cwd, dry_run, drylog, check=True, capture_output=True, log_file=None, env_updates=None):
    """
    Run a shell command with optional dry-run. Returns (rc, stdout).
    """
    env_updates = env_updates or {}
    env_prefix = " ".join(f"{k}={shlex.quote(str(v))}" for k, v in sorted(env_updates.items()))
    cmd_str = " ".join(shlex.quote(c) for c in cmd)
    if env_prefix:
        cmd_str = f"{env_prefix} {cmd_str}"
    print(f"$ {cmd_str}")
    drylog.append(cmd_str)
    append_log_line(log_file, f"$ {cmd_str}")
    if dry_run:
        append_log_line(log_file, "[dry-run] command not executed")
        append_log_line(log_file)
        return 0, ""

    env = os.environ.copy()
    env.update({k: str(v) for k, v in env_updates.items()})

    result = subprocess.run(
        cmd,
        cwd=str(cwd),
        capture_output=capture_output,
        text=True,
        env=env,
    )
    append_log_line(log_file, f"[returncode] {result.returncode}")
    if capture_output:
        append_log_block(log_file, "stdout", result.stdout or "")
        append_log_block(log_file, "stderr", result.stderr or "")
    else:
        append_log_line(log_file)
    if check and result.returncode != 0:
        sys.stderr.write(f"Command failed (rc={result.returncode}): {cmd_str}\n")
        if result.stdout:
            sys.stderr.write(result.stdout + "\n")
        if result.stderr:
            sys.stderr.write(result.stderr + "\n")
        raise subprocess.CalledProcessError(result.returncode, cmd)
    return result.returncode, (result.stdout if capture_output else "")


def copy_cluster_config(src: Path, project_root: Path, dry_run, drylog, log_file=None, iso=None):
    # Isolated units copy into their own workspace so the source snapshot is
    # never mutated; legacy (--no-isolation) keeps <project>/cluster.json.
    iso = iso or {}
    ws = iso.get("lc_workspace")
    dst = Path(ws) / "cluster.json" if (iso.get("isolated") and ws) else project_root / "cluster.json"
    if not dry_run:
        dst.parent.mkdir(parents=True, exist_ok=True)
    cmd = ["cp", str(src), str(dst)]
    run_cmd(cmd, cwd=project_root, dry_run=dry_run, drylog=drylog, log_file=log_file)


def copy_preempt_list(src: Path, project_root: Path, dry_run, drylog, log_file=None, iso=None):
    iso = iso or {}
    ws = iso.get("lc_workspace")
    dst = Path(ws) / "preempt.lst" if (iso.get("isolated") and ws) else project_root / "preempt.lst"
    if not dry_run:
        dst.parent.mkdir(parents=True, exist_ok=True)
    cmd = ["cp", str(src), str(dst)]
    run_cmd(cmd, cwd=project_root, dry_run=dry_run, drylog=drylog, log_file=log_file)

def scheduler_make_value(scheduler: str) -> str:
    """Map a run scheduler to its BUILD scheduler (fcfs-preempt builds fcfs)."""
    if scheduler == "fcfs-preempt":
        return "fcfs"
    return scheduler


def source_identity_repos(source_root: str | None) -> dict | None:
    """Read per-repo content identity from a staged snapshot root.

    `lcslurm stage` writes a sealed marker at <source_root>/digests.json:
        {
          "repositories": {"<repo>": {"head_sha": ...,
                                       "worktree_digest": "sha256:<64hex>"}},
          "fcfs": "<24hex image token>",
          "lfc":  "<24hex image token>",
        }
    Returns the repositories mapping (the canonical input to
    lcimage.identity_token), or None when no marker is present (legacy
    direct-shell runs keep their mutable tags).  The per-scheduler tokens are
    precomputed by stage so the in-allocation runner can read them without
    re-deriving; identity_token() recomputed from the same repositories
    reproduces them exactly.
    """
    if not source_root:
        return None
    marker = Path(source_root) / "digests.json"
    if not marker.is_file():
        return None
    try:
        data = json.loads(marker.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    if not isinstance(data, dict) or not data:
        return None
    repos = data.get("repositories")
    if isinstance(repos, dict) and repos:
        return repos
    # tolerate the legacy flat marker shape {<repo>: {head_sha, worktree_digest}}
    if all(isinstance(v, dict) and "worktree_digest" in v for v in data.values()):
        return data
    return None


# ------------- docker helpers -------------

def get_running_containers(dry_run):
    if dry_run:
        return []
    rc = subprocess.run(
        ["docker", "ps", "--format", "{{.Names}}"],
        capture_output=True,
        text=True,
    )
    if rc.returncode != 0:
        return []
    names = [ln.strip() for ln in rc.stdout.splitlines() if ln.strip()]
    return names


def get_all_containers(dry_run):
    if dry_run:
        return []
    rc = subprocess.run(
        ["docker", "ps", "-a", "--format", "{{.Names}}"],
        capture_output=True,
        text=True,
    )
    if rc.returncode != 0:
        return []
    names = [ln.strip() for ln in rc.stdout.splitlines() if ln.strip()]
    return names


def diagnose_missing_app_containers(app_names, name_prefix=""):
    """
    When expected app containers are not running, inspect `docker ps -a` to
    find them in an exited/dead state and capture their exit code + last log
    lines. Returns a list of human-readable diagnostic strings (empty if
    nothing to report). Used to turn a silent 'Tracking 0' into an actionable
    crash report for the app container.
    """
    prefix_str = f"{name_prefix}_" if name_prefix else ""
    out = []
    try:
        rc = subprocess.run(
            ["docker", "ps", "-a", "--format", "{{.Names}}\t{{.Status}}"],
            capture_output=True, text=True, timeout=30,
        )
    except (OSError, subprocess.SubprocessError):
        return out
    if rc.returncode != 0:
        return out
    all_names = [ln.split("\t")[0].strip() for ln in rc.stdout.splitlines() if ln.strip()]
    for app in app_names:
        prefix = f"{prefix_str}{app}_"
        for name in all_names:
            if not name.startswith(prefix):
                continue
            # capture exit code + tail of logs
            try:
                ins = subprocess.run(
                    ["docker", "inspect", "--format",
                     "{{.State.ExitCode}}\t{{.State.Error}}\t{{.State.OOMKilled}}", name],
                    capture_output=True, text=True, timeout=30,
                ).stdout.strip()
            except (OSError, subprocess.SubprocessError):
                ins = "inspect-failed"
            try:
                logs = subprocess.run(
                    ["docker", "logs", "--tail", "25", name],
                    capture_output=True, text=True, timeout=30,
                )
                log_tail = (logs.stdout + "\n" + logs.stderr).strip()[-2000:]
            except (OSError, subprocess.SubprocessError):
                log_tail = "(could not read logs)"
            out.append(f"--- container {name} (app={app}) ---\n"
                       f"inspect(exit_code,error,oomkilled): {ins}\n"
                       f"log tail:\n{log_tail}")
    return out


def detect_app_containers(app_names, dry_run, name_prefix="", settle_seconds=60):
    """
    Return mapping app -> [container_name] for containers currently running
    whose names start with "<name_prefix><app>_" (prefix empty -> legacy).

    `app_names` may be a plain iterable of app names, or (preferred) the
    experiment's app -> replica-count mapping. With the mapping, the settle
    loop waits for the expected number of containers per app.

    Waits up to settle_seconds for those containers to appear, counting any
    container that has existed during the window, not only ones live at the
    instant of a poll: docker can briefly miss just-created containers, and
    short units may exit before the full set is co-running.
    """
    expected = (dict(app_names) if isinstance(app_names, dict)
                else {app: 1 for app in app_names})
    if dry_run:
        return {app: [] for app in expected}
    prefix_str = f"{name_prefix}_" if name_prefix else ""
    if not expected:
        return {app: [] for app in expected}
    # Enumerate all containers, not just running ones, and accumulate the union
    # across polls: a short unit's containers may exit inside the settle window.
    # Stats are parsed from `docker logs`, which works until teardown.
    app_containers = {app: [] for app in expected}
    deadline = time.time() + settle_seconds
    while True:
        for name in get_all_containers(dry_run):
            for app in expected:
                if name.startswith(f"{prefix_str}{app}_") and name not in app_containers[app]:
                    app_containers[app].append(name)
        complete = all(len(app_containers[app]) >= expected[app] for app in expected)
        if complete or time.time() >= deadline:
            if not complete:
                shortfall = {app: (expected[app], len(app_containers[app]))
                             for app in expected
                             if len(app_containers[app]) < expected[app]}
                print(f"[app-container-detect] settle timeout after {settle_seconds}s; "
                      f"app -> (expected, found): {shortfall}")
            return app_containers
        time.sleep(1)


def container_states(names):
    """name -> (status, exit_code, oom_killed) for every name docker knows;
    a name docker does not know (removed) is absent."""
    out = {}
    if not names:
        return out
    try:
        rc = subprocess.run(
            ["docker", "inspect", "--format",
             "{{.Name}}\t{{.State.Status}}\t{{.State.ExitCode}}\t{{.State.OOMKilled}}", *names],
            capture_output=True, text=True, timeout=60,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    for ln in rc.stdout.splitlines():
        parts = ln.strip().split("\t")
        if len(parts) != 4:
            continue
        name, status, code, oom = parts
        try:
            code = int(code)
        except ValueError:
            code = None
        out[name.lstrip("/")] = (status, code, oom == "true")
    return out


def first_fatal_line(container, exit_code):
    """The Go runtime's "fatal error:" / "panic:" line; for exit code 1 (a
    log.Fatal) the last log line, which is the fatal message; else None."""
    try:
        r = subprocess.run(["docker", "logs", "--tail", "400", container],
                           capture_output=True, text=True, timeout=60)
    except (OSError, subprocess.SubprocessError):
        return None
    lines = [ln.strip() for ln in (r.stdout + "\n" + r.stderr).splitlines() if ln.strip()]
    for ln in lines:
        if ln.startswith("fatal error:") or ln.startswith("panic:"):
            return ln[:300]
    if exit_code == 1:  # log writes to stderr; take its last line
        tail = [ln.strip() for ln in r.stderr.splitlines() if ln.strip()] or lines
        return tail[-1][:300] if tail else None
    return None


def process_crash(role, container, state, elapsed):
    status, code, oom = state if state else ("missing", None, False)
    return {
        "reason": "process_crash",
        "role": role,
        "container": container,
        "status": status,
        "exit_code": code,
        "oom_killed": bool(oom),
        "fatal": first_fatal_line(container, code) if state else None,
        "detected_after_s": round(elapsed, 1),
    }


def wait_for_containers(container_names, timeout_sec, dry_run, log_file=None, exchange_name=None):
    """Wait until every client container has exited, or the timeout.

    Returns None, or a "process_crash" record when the unit must end at once:
    the exchange container stopped (or vanished) while clients were still
    running, or a client exited with a non-zero code. Such a unit is not
    scored."""
    if dry_run or not container_names:
        print("Dry-run or no containers to wait for.")
        append_log_line(log_file, "Dry-run or no containers to wait for.")
        return None

    start = time.time()
    remaining = set(container_names)
    last_remaining_count = None
    crash = None
    append_log_line(log_file, f"Waiting for containers: {sorted(container_names)}")
    try:
        while remaining:
            now = time.time()
            elapsed = int(now - start)
            if elapsed >= timeout_sec:
                print()
                print(f"Timeout ({timeout_sec}s) reached; continuing.")
                append_log_line(log_file, f"Timeout ({timeout_sec}s) reached; continuing.")
                break
            watch = sorted(set(container_names)) + ([exchange_name] if exchange_name else [])
            states = container_states(watch)
            if states is None:  # docker CLI hiccup: try again next poll
                time.sleep(5)
                continue
            for c in sorted(set(container_names)):
                st = states.get(c)
                if st and st[0] in ("exited", "dead") and st[1] not in (0, None):
                    crash = process_crash("client", c, st, now - start)
                    break
            remaining = {c for c in remaining if c in states and states[c][0] in ("created", "running", "restarting", "paused")}
            if crash is None and exchange_name and remaining:
                st = states.get(exchange_name)
                if st is None or st[0] in ("exited", "dead"):
                    crash = process_crash("exchange", exchange_name, st, now - start)
            if crash is not None:
                print()
                msg = f"[process-crash] {json.dumps(crash, sort_keys=True)}"
                print(msg)
                append_log_line(log_file, msg)
                break
            # stationary counter line
            hh = elapsed // 3600
            mm = (elapsed % 3600) // 60
            ss = elapsed % 60
            msg = f"[{hh:02d}:{mm:02d}:{ss:02d}] Waiting for containers: {len(remaining)} remaining"
            print("\r" + msg + " " * 10, end="", flush=True)
            if len(remaining) != last_remaining_count:
                append_log_line(log_file, msg)
                last_remaining_count = len(remaining)
            if not remaining:
                break
            time.sleep(5)
        print()
        if crash is None:
            # a client that exited non-zero in the last poll interval
            states = container_states(sorted(set(container_names))) or {}
            for c in sorted(set(container_names)):
                st = states.get(c)
                if st and st[0] in ("exited", "dead") and st[1] not in (0, None):
                    crash = process_crash("client", c, st, time.time() - start)
                    append_log_line(log_file, f"[process-crash] {json.dumps(crash, sort_keys=True)}")
                    break
        codes = container_states(sorted(set(container_names))) or {}
        append_log_line(log_file, "Container exit codes: " + json.dumps(
            {c: (codes[c][0], codes[c][1]) if c in codes else None for c in sorted(set(container_names))}, sort_keys=True))
        append_log_line(log_file, "Container wait completed.")
        append_log_line(log_file)
    except KeyboardInterrupt:
        print("\nInterrupted while waiting for containers.")
        append_log_line(log_file, "Interrupted while waiting for containers.")
    return crash


def record_process_crash(exp_dir: Path, log_file, crash, exchange_name, client_names):
    """A crashed unit is not scored: write failure.json and keep the logs for
    diagnosis, but parse no stats (lc then fails the unit as retryable)."""
    (exp_dir / "failure.json").write_text(json.dumps(crash, indent=2, sort_keys=True) + "\n")
    print("Process crash: unit ends now and is not scored.")
    append_log_line(log_file, "Process crash: unit ends now and is not scored.")
    append_log_block(log_file, "docker logs exchange_app", docker_logs(exchange_name, dry_run=False))
    write_container_logs(log_file, collect_container_logs(client_names, False))


def maybe_warmup_cluster(seconds, dry_run, log_file=None):
    if seconds <= 0:
        return
    msg = f"Warming cluster for {seconds}s before launching apps..."
    print(msg)
    append_log_line(log_file, msg)
    if not dry_run:
        time.sleep(seconds)


def docker_logs(container, dry_run):
    if dry_run:
        return ""
    rc = subprocess.run(
        ["docker", "logs", container],
        capture_output=True,
        text=True,
    )
    if rc.returncode != 0:
        return ""
    return (rc.stdout or "") + (rc.stderr or "")


# ------------- log parsing -------------

def parse_exchange_util(log_text, csv_path: Path):
    """
    Parse lines like:
      {"ts":1764582819,"util":{"A100":0,"H100":0},"bmap":"0101..."}
    Writes columns: ts,gpu,util,bmap
    """
    rows = []
    for line in log_text.splitlines():
        line = line.strip()
        if not line:
            continue

        try:
            obj = json.loads(line)
        except json.JSONDecodeError:
            continue

        util = obj.get("util")
        if not isinstance(util, dict):
            continue

        ts = obj.get("ts", "")
        bmap = obj.get("bmap", "")

        for gpu, val in util.items():
            rows.append((ts, gpu, val, bmap))

    if not rows:
        return

    with csv_path.open("w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["ts", "gpu", "util", "bmap"])
        w.writerows(rows)


def parse_exchange_prices(log_text, csv_path: Path):
    """
    Parse lines like:
      {"ts":1764582819,"prices":{"A100_0001":1.0,"H100_0001":12.0}}
    Writes columns: ts,node,best_bid
    """
    snapshots = {}
    node_order = {}

    for line in log_text.splitlines():
        line = line.strip()
        if not line:
            continue

        try:
            obj = json.loads(line)
        except json.JSONDecodeError:
            continue

        prices = obj.get("prices")
        if not isinstance(prices, dict):
            continue

        ts = obj.get("ts", "")
        ts_snap = snapshots.setdefault(ts, {})
        for node, val in prices.items():
            ts_snap[node] = val
            if node not in node_order:
                node_order[node] = len(node_order)

    if not snapshots:
        return

    with csv_path.open("w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["ts", "node", "best_bid"])
        for ts in sorted(snapshots):
            for node in sorted(snapshots[ts], key=lambda name: node_order[name]):
                w.writerow([ts, node, snapshots[ts][node]])


def load_node_price_map(cluster_conf: Path):
    with cluster_conf.open() as f:
        nodes = json.load(f)
    return {str(node["name"]): float(node["price"]) for node in nodes}


def load_price_timelines(price_csv_path: Path):
    if not price_csv_path.is_file():
        return {}

    timelines = {}
    with price_csv_path.open(newline="") as f:
        for row in csv.DictReader(f):
            node = str(row["node"])
            ts = float(row["ts"])
            best_bid = float(row["best_bid"])
            timelines.setdefault(node, []).append((ts, best_bid))

    for node, points in timelines.items():
        points.sort(key=lambda item: item[0])
        deduped = []
        for ts, best_bid in points:
            if deduped and deduped[-1][0] == ts:
                deduped[-1] = (ts, best_bid)
            else:
                deduped.append((ts, best_bid))
        timelines[node] = deduped
    return timelines


def best_bid_at(node: str, t_seconds: float, price_timelines: dict):
    points = price_timelines.get(node)
    if not points:
        raise ValueError(f"Missing price timeline for node {node}")
    ts_values = [ts for ts, _ in points]
    idx = bisect.bisect_right(ts_values, t_seconds) - 1
    if idx < 0:
        raise ValueError(f"No price snapshot at or before t={t_seconds} for node {node}")
    return points[idx][1]


def derive_spend_rows(
    exp_dir: Path,
    scheduler: str,
    app: str,
    app_id,
    event_rows,
    fixed_node_prices: dict,
    non_preempt_price_factor: float,
    priority_patterns,
):
    if not event_rows:
        return []

    by_node = {}
    for machine, _mid, xlow, xhigh in event_rows:
        start = float(xlow) / 1000.0
        end = float(xhigh) / 1000.0
        if end <= start:
            continue
        by_node.setdefault(machine, []).append((start, end))

    if not by_node:
        return []

    price_timelines = {}
    if scheduler == "lfc":
        price_timelines = load_price_timelines(exp_dir / "price.csv")
        if not price_timelines:
            raise FileNotFoundError(f"Missing or empty price.csv for lfc run {exp_dir}")

    timepoints = set()
    for machine, intervals in by_node.items():
        for start, end in intervals:
            timepoints.add(start)
            timepoints.add(end)
            if scheduler == "lfc":
                points = price_timelines.get(machine)
                if not points:
                    raise ValueError(f"Missing price trace for node {machine} in {exp_dir}")
                for ts, _best_bid in points:
                    if start < ts < end:
                        timepoints.add(ts)

    if len(timepoints) < 2:
        return []

    spend_rows = []
    sorted_times = sorted(timepoints)
    for t0, t1 in zip(sorted_times, sorted_times[1:]):
        if t1 <= t0:
            continue

        spend_rate = 0.0
        for machine, intervals in by_node.items():
            owned = any(start <= t0 < end for start, end in intervals)
            if not owned:
                continue
            if scheduler == "lfc":
                spend_rate += best_bid_at(machine, t0, price_timelines)
            else:
                if machine not in fixed_node_prices:
                    raise KeyError(f"Missing fixed price for node {machine}")
                node_price = fixed_node_prices[machine]
                if (
                    scheduler == "fcfs-preempt"
                    and not is_priority_app(f"{app}_{app_id}", priority_patterns)
                ):
                    node_price *= non_preempt_price_factor
                spend_rate += node_price

        spend_rows.append((app, app_id, t0, spend_rate))

    spend_rows.append((app, app_id, sorted_times[-1], 0.0))
    return spend_rows


def json_record(line: str):
    """The JSON object a log line carries, or None. A record may follow other
    text on the same line when a tenant printed a message without a newline
    (e.g. 'post to trade-orders in submit buy: ...' before an event record):
    the first '{' from which a whole object decodes is taken."""
    try:
        obj = json.loads(line)
        return obj if isinstance(obj, dict) else None
    except json.JSONDecodeError:
        pass
    dec = json.JSONDecoder()
    i = line.find("{")
    while i != -1:
        try:
            obj, _ = dec.raw_decode(line, i)
            if isinstance(obj, dict):
                return obj
        except json.JSONDecodeError:
            pass
        i = line.find("{", i + 1)
    return None


def parse_app_logs(
    app_to_containers,
    exp_dir: Path,
    id_map: dict,
    fixed_node_prices: dict,
    scheduler: str,
    non_preempt_price_factor: float = 1.0,
    priority_patterns=None,
    container_logs=None,
):
    """
    Parse app logs for spend and stats:
      - {"exec_time":328,"work_done":124,"slo_pass":true}
      - {"ts":1764582819,"event":"add","machine":"H100_0001"}
      - {"ts":1764585150,"event":"remove","machine":"H100_0001"}
    Writes:
      - spend.csv: app,app_id,ts,spend (derived from ownership intervals and pricing)
      - stats.csv: app,app_id,exec_time,work_done,slo_pass,slo_rate
      - event.csv: label,id,xlow,xhigh
      - per_app_reconfig/*.csv: label,id,xlow,xhigh
        Reconfiguration intervals are traced from ownership start ("add")
        until reconfiguration completion ("reconfig_end"), so the overlay
        captures both pending-integration wait time and the explicit blocked
        runtime reconfiguration window.
    Returns (spend_rows, stats_rows, event_rows) for optional aggregation.
    """
    spend_rows = []
    stats_rows = []
    all_event_rows = []
    per_app_reconfig_dir = exp_dir / "per_app_reconfig"
    per_app_reconfig_dir.mkdir(parents=True, exist_ok=True)

    for app, containers in app_to_containers.items():
        for cname in containers:
            starts = {}
            reconfig_starts = {}
            resource_exchanges = 0
            reconfig_duration_ms = 0
            stats_record = None
            total_spend = ""
            budget_cols = ("", "", "")
            request_cols = ("", "", "")
            event_rows = []
            reconfig_rows = []
            # app id: the replica index that follows "<app>_" in the container
            # name. Names are "<namespace>_<app>_<index>" whenever an isolated
            # namespace prefix is in play (detect_app_containers matches on
            # "<name_prefix>_<app>_") and "<app>_<index>" otherwise; anchor on
            # the last "<app>_".
            app_id = ""
            marker = f"{app}_"
            pos = cname.rfind(marker)
            if pos != -1:
                suffix = cname[pos + len(marker):]
                try:
                    app_id = int(suffix)
                except ValueError:
                    app_id = suffix or ""

            if container_logs is not None and cname in container_logs:
                log_text = container_logs[cname]
            else:
                log_text = docker_logs(cname, dry_run=False)
            for line in log_text.splitlines():
                line = line.strip()
                if not line:
                    continue
                obj = json_record(line)
                if obj is None:
                    continue
                if "start_time" in obj and "exec_time" in obj and "work_done" in obj and "slo_pass" in obj and "slo_rate" in obj:
                    stats_record = (
                        app,
                        app_id,
                        obj.get("start_time", ""),
                        obj.get("exec_time", ""),
                        obj.get("work_done", ""),
                        obj.get("slo_pass", ""),
                        obj.get("slo_rate", ""),
                        obj.get("goal_attainment", ""),
                    )
                    total_spend = obj.get("total_spend", "")
                    budget_cols = (
                        obj.get("bankrupt", ""),
                        obj.get("budget_exhausted_tick", ""),
                        obj.get("unpaid_node_ticks", ""),
                    )
                    request_cols = (
                        obj.get("requests_total", ""),
                        obj.get("requests_on_time", ""),
                        obj.get("goal_attainment_windows", ""),
                    )
                if "machine" in obj and "ts" in obj and "event" in obj:
                    ts = obj.get("ts")
                    event = obj.get("event")
                    machine = obj.get("machine")

                    if event == "add":
                        starts[machine] = ts
                        resource_exchanges += 1
                    elif event == "remove":
                        resource_exchanges += 1
                        start = starts.pop(machine, None)
                        if start is None:
                            continue
                        mid = id_map.get(machine)
                        if mid is None:
                            continue
                        event_rows.append((machine, mid, start, ts))
                    elif event == "reconfig_start":
                        reconfig_starts[machine] = ts
                    elif event == "reconfig_end":
                        runtime_start = reconfig_starts.pop(machine, None)
                        if runtime_start is None:
                            continue
                        start = starts.get(machine, runtime_start)
                        reconfig_duration_ms += max(0, int(ts) - int(start))
                        mid = id_map.get(machine)
                        if mid is None:
                            continue
                        reconfig_rows.append((machine, mid, start, ts))

            if stats_record is not None:
                stats_rows.append(
                    (
                        *stats_record,
                        resource_exchanges,
                        reconfig_duration_ms,
                        total_spend,
                        *budget_cols,
                        *request_cols,
                    )
                )

            all_event_rows.extend(event_rows)
            if event_rows:
                with (exp_dir / "per_app" / f"{cname}.csv").open("w", newline="") as f:
                    w = csv.writer(f)
                    w.writerow(["label", "id", "xlow", "xhigh"])
                    for r in event_rows:
                        w.writerow(r)
            if reconfig_rows:
                with (per_app_reconfig_dir / f"{cname}.csv").open("w", newline="") as f:
                    w = csv.writer(f)
                    w.writerow(["label", "id", "xlow", "xhigh"])
                    for r in reconfig_rows:
                        w.writerow(r)

            spend_rows.extend(
                derive_spend_rows(
                    exp_dir=exp_dir,
                    scheduler=scheduler,
                    app=app,
                    app_id=app_id,
                    event_rows=event_rows,
                    fixed_node_prices=fixed_node_prices,
                    non_preempt_price_factor=non_preempt_price_factor,
                    priority_patterns=priority_patterns or [],
                )
            )


    if spend_rows:
        with (exp_dir / "spend.csv").open("w", newline="") as f:
            w = csv.writer(f)
            w.writerow(["app", "app_id", "ts", "spend"])
            for r in spend_rows:
                w.writerow(r)

    if stats_rows:
        with (exp_dir / "stats.csv").open("w", newline="") as f:
            w = csv.writer(f)
            w.writerow(STATS_HEADER)
            for r in stats_rows:
                w.writerow(r)
    
    return spend_rows, stats_rows, all_event_rows


def collect_container_logs(container_names, dry_run):
    if dry_run:
        return {name: "" for name in container_names}
    return {name: docker_logs(name, dry_run=False) for name in container_names}


def write_container_logs(log_file, container_logs):
    if log_file is None:
        return
    for container_name in sorted(container_logs.keys()):
        append_log_block(log_file, f"docker logs {container_name}", container_logs[container_name])


def clear_parsed_outputs(exp_dir: Path):
    for name in ["util.csv", "price.csv", "spend.csv", "stats.csv"]:
        path = exp_dir / name
        if path.exists():
            path.unlink()

    per_app_dir = exp_dir / "per_app"
    per_app_dir.mkdir(parents=True, exist_ok=True)
    for csv_path in per_app_dir.glob("*.csv"):
        csv_path.unlink()

    per_app_reconfig_dir = exp_dir / "per_app_reconfig"
    per_app_reconfig_dir.mkdir(parents=True, exist_ok=True)
    for csv_path in per_app_reconfig_dir.glob("*.csv"):
        csv_path.unlink()


def extract_sections_from_run_log(log_path: Path):
    text = log_path.read_text()
    pattern = re.compile(
        r"^===== (?P<title>.+?) =====\n(?P<body>.*?)^===== end (?P=title) =====\n?",
        re.MULTILINE | re.DOTALL,
    )
    sections = {}
    for match in pattern.finditer(text):
        title = match.group("title")
        body = match.group("body")
        sections.setdefault(title, []).append(body)
    return sections


def app_name_from_container(container_name: str, name_prefix: str = ""):
    """Strip an optional trailing "_<idx>" and an optional namespace prefix.

    Legacy names are "<app>_<i>"; isolated names are "<ns>_<app>_<i>". With the
    prefix supplied, the returned app name is the bare "<app>" in both cases so
    per-app grouping and CSV filenames stay consistent.
    """
    if name_prefix:
        pfx = f"{name_prefix}_"
        if container_name.startswith(pfx):
            container_name = container_name[len(pfx):]
    app_name, sep, suffix = container_name.rpartition("_")
    if sep and suffix.isdigit():
        return app_name
    return container_name


def extract_tracked_container_order(log_path: Path):
    text = log_path.read_text()
    match = re.search(r"^Tracking \d+ app containers: (\[.*\])$", text, re.MULTILINE)
    if not match:
        return []
    try:
        container_list = ast.literal_eval(match.group(1))
    except (SyntaxError, ValueError):
        return []
    if not isinstance(container_list, list):
        return []
    return [name for name in container_list if isinstance(name, str)]


def group_containers_by_app(container_logs, container_order=None, name_prefix=""):
    app_to_containers = {}
    ordered_names = []
    if container_order:
        ordered_names.extend([name for name in container_order if name in container_logs])
    ordered_names.extend(
        sorted(name for name in container_logs.keys() if name not in set(ordered_names))
    )

    for container_name in ordered_names:
        app_name = app_name_from_container(container_name, name_prefix=name_prefix)
        app_to_containers.setdefault(app_name, []).append(container_name)
    return app_to_containers


def write_baseline_aggregate_csvs(run_dir: Path, baseline_spend_all, baseline_stats_all):
    baseline_spend_path = run_dir / "baseline_spend.csv"
    baseline_stats_path = run_dir / "baseline_stats.csv"

    if baseline_spend_path.exists():
        baseline_spend_path.unlink()
    if baseline_stats_path.exists():
        baseline_stats_path.unlink()

    if baseline_spend_all:
        with baseline_spend_path.open("w", newline="") as f:
            w = csv.writer(f)
            w.writerow(["app", "app_id", "ts", "spend"])
            for r in baseline_spend_all:
                w.writerow(r)

    if baseline_stats_all:
        with baseline_stats_path.open("w", newline="") as f:
            w = csv.writer(f)
            w.writerow(STATS_HEADER)
            for r in baseline_stats_all:
                w.writerow(r)


def reparse_existing_run(run_dir: Path):
    manifest_path = run_dir / "run_manifest.json"
    if not manifest_path.is_file():
        raise FileNotFoundError(f"run_manifest.json not found in {run_dir}")

    logs_dir = run_dir / "logs"
    if not logs_dir.is_dir():
        raise FileNotFoundError(f"logs directory not found in {run_dir}")

    with manifest_path.open() as f:
        manifest = json.load(f)

    cluster_conf = Path(manifest["cluster_config"]).resolve()
    id_map = generate_id_map(cluster_conf)
    fixed_node_prices = load_node_price_map(cluster_conf)
    preempt_file = Path(manifest["preempt_file"]).resolve() if manifest.get("preempt_file") else None
    priority_patterns = load_preempt_patterns(preempt_file)
    non_preempt_price_factor = float(manifest.get("non_preempt_price_factor", 1.0))

    baseline_spend_all = []
    baseline_stats_all = []

    run_log_paths = sorted(p for p in logs_dir.glob("*.log") if p.name != "setup.log")
    if not run_log_paths:
        raise FileNotFoundError(f"No per-run log files found in {logs_dir}")

    for log_path in run_log_paths:
        run_name = log_path.stem
        exp_dir = run_dir / run_name
        exp_dir.mkdir(parents=True, exist_ok=True)
        clear_parsed_outputs(exp_dir)

        sections = extract_sections_from_run_log(log_path)
        exchange_logs = sections.get("docker logs exchange_app", [])
        if exchange_logs:
            parse_exchange_util(exchange_logs[-1], exp_dir / "util.csv")
            parse_exchange_prices(exchange_logs[-1], exp_dir / "price.csv")

        container_logs = {}
        for title, bodies in sections.items():
            if not title.startswith("docker logs ") or title == "docker logs exchange_app":
                continue
            container_name = title[len("docker logs "):]
            container_logs[container_name] = bodies[-1]

        if not container_logs:
            print(f"Skipping {log_path.name}: no app container logs found.")
            continue

        container_order = extract_tracked_container_order(log_path)
        app_to_containers = group_containers_by_app(
            container_logs,
            container_order=container_order,
        )
        spend_rows, stats_rows, _ = parse_app_logs(
            app_to_containers,
            exp_dir,
            id_map,
            fixed_node_prices,
            str(manifest["scheduler"]),
            non_preempt_price_factor=non_preempt_price_factor,
            priority_patterns=priority_patterns,
            container_logs=container_logs,
        )

        if run_name.startswith("baseline_"):
            baseline_spend_all.extend(spend_rows)
            baseline_stats_all.extend(stats_rows)

        print(f"Reparsed {log_path.name} -> {exp_dir}")

    write_baseline_aggregate_csvs(run_dir, baseline_spend_all, baseline_stats_all)
    print(f"Finished reparsing logs in {logs_dir}")

def generate_id_map(cluster_conf: Path):
    """
    Assign a unique integer ID to each machine name.
    IDs are stable as long as cluster.json ordering is stable.
    """

    with cluster_conf.open() as f:
        nodes = json.load(f)

    id_map = {}
    for i, n in enumerate(nodes, start=1):
        name = n["name"]
        if name in id_map:
            raise ValueError(f"Duplicate machine name: {name}")
        id_map[name] = i

    return id_map


# ------------- main orchestration -------------

def main():
    args = parse_args()

    if args.reparse_existing_run:
        reparse_existing_run(Path(args.reparse_existing_run).resolve())
        return

    missing = []
    for flag_name in [
        "scheduler",
        "project_path",
        "cluster_config",
        "experiment_config",
        "results_dir",
    ]:
        if getattr(args, flag_name) in (None, ""):
            missing.append("--" + flag_name.replace("_", "-"))
    if missing:
        sys.stderr.write(
            "Missing required arguments for experiment execution: "
            + ", ".join(missing)
            + "\n"
        )
        sys.exit(2)

    project_root = Path(args.project_path).resolve()
    cluster_conf = Path(args.cluster_config).resolve()
    fixed_node_prices = load_node_price_map(cluster_conf)
    preempt_file = Path(args.preempt_file).resolve() if args.preempt_file else None
    priority_patterns = load_preempt_patterns(preempt_file)
    exp_conf = Path(args.experiment_config).resolve()
    run_plan_conf = Path(args.run_plan_config).resolve() if args.run_plan_config else None

    if args.scheduler == "fcfs-preempt" and not args.preempt_file:
        sys.stderr.write("fcfs-preempt requires --preempt-file\n")
        sys.exit(1)

    run_dir = Path(args.results_dir).resolve()
    run_dir.mkdir(parents=True, exist_ok=True)
    logs_dir = run_dir / "logs"
    logs_dir.mkdir(parents=True, exist_ok=True)

    # ------------- per-run isolation (LC_RUN_ID) -------------
    # Resolve namespace / port base / workspace / compose identity and export
    # the LC_* vars into this process's environment so every `make` invocation
    # (compose + clients) inherits them. --no-isolation keeps the legacy fixed
    # identities; isolated is the default and is what makes concurrent units
    # safe on one host.
    iso = resolve_isolation(args, project_root)
    for _k, _v in iso["env"].items():
        os.environ[_k] = _v
    if iso["env"].get("LC_COMPOSE_FILE") and not args.dry_run:
        write_compose_without_ports(project_root, Path(iso["env"]["LC_COMPOSE_FILE"]))
    iso_prefix = iso["lc_namespace"] if iso["isolated"] else ""
    iso_exchange_name = (f"{iso_prefix}_exchange_app" if iso["isolated"]
                         else "exchange_app")

    # ------------- content-addressed image identity (lcimage) -------------
    # Isolated runs over a staged snapshot derive immutable image refs from the
    # sealed source identity; legacy runs (no source-root marker) keep the
    # node-global mutable tags and nothing here changes.
    import sys as _sys
    _scripts_dir = str(Path(__file__).resolve().parent)
    if _scripts_dir not in _sys.path:
        _sys.path.insert(0, _scripts_dir)
    import lcimage  # noqa: E402

    make_sched = scheduler_make_value(args.scheduler)
    # Demand-responsiveness knobs (env -> make -> run_agents.py -> containers).
    # Each app's FSM reads its own var at construction; unset vars fall back to
    # the defaults (infer/batch/train = 4 nodes, work amounts 200/40).
    _demand_env_vars = (
        "INFER_APP_MIN_NODES",
        "BATCH_APP_MAX_NODES",
        "BATCH_APP_WORK_TOTAL",
        "TRAIN_APP_MAX_NODES",
        "TRAIN_APP_WORK_PER_EPOCH",
        "BATCH_APP_PRICING",
        "BATCH_APP_BUDGET",
        "BATCH_APP_SLO_PENALTY",
        "BATCH_APP_DEADLINE",
        "TRAIN_APP_BUDGET",
        "TRAIN_APP_SLO_PENALTY",
        "INFER_APP_BUDGET",
        "INFER_APP_VALUE",
        "INFER_APP_PACE_MIN_FRAC",
        "INFER_APP_PACE_HOLD",
        "INFER_APP_SLO_PENALTY",
        "INFER_APP_DEADLINE",
        "TRAIN_APP_MAX_TICKS",
        "INFER_APP_MAX_TICKS",
        "BATCH_APP_SPOT_BID_FRAC",
        "BATCH_APP_SPOT_SELL_MARGIN",
        # The same three service classes on the inference and training tenants
        # (cmd/infer-app, cmd/train-app selectPricing), passed to the containers.
        "INFER_APP_PRICING",
        "INFER_APP_SPOT_BID_FRAC",
        "INFER_APP_SPOT_SELL_MARGIN",
        "TRAIN_APP_PRICING",
        "TRAIN_APP_SPOT_BID_FRAC",
        "TRAIN_APP_SPOT_SELL_MARGIN",
        # Operator floor rent = today's spot price. Swept together with the
        # fcfs-preempt scheduler's --non-preempt-price-factor: same contract.
        "MADCIM_FLOOR_RATE",
        "LFC_EA_TICK",
        # Late start per tenant type, off by default (fsms/simulator.go).
        "BATCH_APP_START_TICK",
        "TRAIN_APP_START_TICK",
        "TRAIN_APP_TYPES",
        "INFER_APP_START_TICK",
        "LFC_APP_GROW",
        "BATCH_APP_SCALEOUT_FACTOR",
        "TRAIN_APP_SCALEOUT_FACTOR",
        "TRAIN_APP_RUN_TO_COMPLETION",
        "TRAIN_APP_OUTBID_NEIGHBOR",
    )
    for _v in _demand_env_vars:
        if os.environ.get(_v, "").strip():
            print(f"[demand] {_v}={os.environ[_v].strip()}")
    image_identity: dict = {"mode": "legacy", "digest24": None,
                            "scheduler_image": None, "app_images": {}}
    if os.environ.get("LC_PREBUILT_IMAGES") == "1":
        # [artifact] images were built once by `./lc build`; LC_REGISTRY_MODE=1
        # is also set so the Makefile passes --no-build to compose.
        image_identity = {"mode": "prebuilt", "digest24": None,
                          "scheduler_image": os.environ.get("LC_EXCHANGE_IMAGE"), "app_images": {}}
        print(f"[lcimage] prebuilt images scheduler={os.environ.get('LC_EXCHANGE_IMAGE')}")
    elif os.environ.get("LC_REGISTRY_MODE") == "1":
        image_identity = {"mode": "registry-pull", "digest24": None,
                          "scheduler_image": os.environ.get("LC_EXCHANGE_IMAGE"), "app_images": {}}
        print(f"[lcimage] registry mode scheduler={os.environ.get('LC_EXCHANGE_IMAGE')}")
    elif iso["isolated"]:
        repos = source_identity_repos(args.source_root)
        if repos:
            digest24 = lcimage.identity_token(repos, make_sched)
            sched_ref = lcimage.scheduler_image_ref(digest24, make_sched)
            os.environ["LC_EXCHANGE_IMAGE"] = sched_ref
            os.environ["LC_ECONAGENT_IMAGE_PREFIX"] = lcimage.APP_IMAGE_PREFIX + "/" + digest24
            image_identity = {
                "mode": "content-addressed",
                "digest24": digest24,
                "scheduler_image": sched_ref,
                "app_images": {},  # filled per app after each build
            }
            print(f"[lcimage] content identity digest24={digest24} "
                  f"scheduler={sched_ref}")

    # ----------------- write run manifest (minimal, stable) -----------------
    manifest = {
        "run_directory": str(run_dir),
        "scheduler": args.scheduler,
        "project_path": str(project_root),
        "cluster_config": str(cluster_conf),
        "experiment_config": str(exp_conf),
        "run_plan_config": str(run_plan_conf) if run_plan_conf else None,
        "preempt_file": str(preempt_file) if args.preempt_file else None,
        "non_preempt_price_factor": args.non_preempt_price_factor,
        "master_seed": args.master_seed,
        "num_reps": args.num_reps,
        "timeout_seconds": args.timeout_seconds,
        "no_teardown": args.no_teardown,
        "dry_run": args.dry_run,
        "lc_run_id": iso["lc_run_id"],
        "lc_namespace": iso["lc_namespace"],
        "lc_port_base": iso["lc_port_base"],
        "lc_workspace": iso["lc_workspace"],
        "lc_compose_project": iso["lc_compose_project"],
        "lc_net": iso["lc_net"],
        "image_identity": image_identity,
    }
    with (run_dir / "run_manifest.json").open("w") as mf:
        json.dump(manifest, mf, indent=2)

    drylog = []

    # copy cluster config into project root as cluster.json
    id_map = generate_id_map(cluster_conf)

    # load experiments and optional explicit run plan
    app_to_counts = load_experiment_config(exp_conf)
    run_plan = load_run_plan_config(run_plan_conf) if run_plan_conf else None
    if run_plan is None:
        experiments = expand_experiments(app_to_counts)
        experiment_runs = []
        baseline_runs_by_name = {}
        for exp_idx, mapping in experiments:
            for rep_run in range(1, args.num_reps + 1):
                seed_bases = {
                    app: stable_seed(
                        args.master_seed,
                        "adhoc",
                        rep_run,
                        app,
                        "slot",
                        1,
                    )
                    for app in mapping
                }
                safe_name = "__".join(f"{app}_{cnt}" for app, cnt in sorted(mapping.items()))
                experiment_runs.append(
                    {
                        "name": f"exp_{exp_idx:03d}_run_{rep_run:03d}_{safe_name}",
                        "mapping": mapping,
                        "seed_bases": seed_bases,
                        "metadata": {
                            "exp_index": exp_idx,
                            "rep_run": rep_run,
                            "mapping": mapping,
                        },
                    }
                )
                for app, count in sorted(mapping.items()):
                    for app_slot in range(1, count + 1):
                        baseline_name = f"baseline_run_{rep_run:03d}_{app}_slot_{app_slot:02d}"
                        baseline_runs_by_name.setdefault(
                            baseline_name,
                            {
                                "name": baseline_name,
                                "mapping": {app: 1},
                                "seed_bases": {
                                    app: seed_bases[app] + app_slot - 1,
                                },
                                "metadata": {
                                    "app": app,
                                    "app_slot": app_slot,
                                    "rep_run": rep_run,
                                    "mapping": {app: 1},
                                },
                            },
                        )
        baseline_runs = [baseline_runs_by_name[name] for name in sorted(baseline_runs_by_name)]
    else:
        baseline_runs = run_plan["baseline_runs"]
        experiment_runs = run_plan["experiment_runs"]

    app_names = sorted(
        {
            app
            for mapping in [*(run["mapping"] for run in baseline_runs), *(run["mapping"] for run in experiment_runs)]
            for app in mapping.keys()
        }
    )

    # initial build
    setup_log_path = logs_dir / "setup.log"
    with setup_log_path.open("w") as setup_log:
        write_run_log_header(
            setup_log,
            run_kind="setup",
            run_name="setup",
            scheduler=args.scheduler,
            mapping=None,
            exp_dir=run_dir,
        )
        copy_cluster_config(cluster_conf, project_root, args.dry_run, drylog, log_file=setup_log, iso=iso)
        if image_identity["mode"] in ("registry-pull", "prebuilt"):
            append_log_line(
                setup_log,
                f"[lcimage] {image_identity['mode']} mode: skipping local build",
            )
        else:
            run_cmd(
                ["make", "build", f"SCHEDULER={make_sched}"],
                cwd=project_root,
                dry_run=args.dry_run,
                drylog=drylog,
                log_file=setup_log,
            )
        # resolve the scheduler image digest once built (content-addressed mode)
        if image_identity["mode"] == "content-addressed" and not args.dry_run:
            try:
                sched_digest = lcimage.resolve_image_digest(image_identity["scheduler_image"])
                image_identity["scheduler_image_digest"] = sched_digest
                append_log_line(setup_log, f"[lcimage] scheduler image {image_identity['scheduler_image']} = {sched_digest}")
            except (OSError, subprocess.CalledProcessError) as e:
                sys.stderr.write(f"[lcimage] could not resolve scheduler image digest: {e}\n")
                image_identity["scheduler_image_digest"] = None

        # build all apps once
        for app in app_names:
            if image_identity["mode"] in ("registry-pull", "prebuilt"):
                append_log_line(
                    setup_log,
                    f"[lcimage] {image_identity['mode']} mode: skipping local build for {app}",
                )
            else:
                run_cmd(
                    [
                        "make",
                        "clients-build",
                        f"APP_NAME={app}",
                        f"TARGET_APP=cmd/{app}",
                    ],
                    cwd=project_root,
                    dry_run=args.dry_run,
                    drylog=drylog,
                    log_file=setup_log,
                )
            if image_identity["mode"] == "content-addressed" and not args.dry_run:
                app_ref = lcimage.app_image_ref(image_identity["digest24"], app, f"cmd/{app}")
                try:
                    app_digest = lcimage.resolve_image_digest(app_ref)
                    image_identity["app_images"][app] = {"ref": app_ref, "digest": app_digest}
                    append_log_line(setup_log, f"[lcimage] app image {app_ref} = {app_digest}")
                except (OSError, subprocess.CalledProcessError) as e:
                    sys.stderr.write(f"[lcimage] could not resolve app image digest for {app}: {e}\n")
                    image_identity["app_images"][app] = {"ref": app_ref, "digest": None}

        # persist the final image identity (tags + resolved digests) into the
        # manifest and, when requested, as a standalone artifact for replay
        manifest["image_identity"] = image_identity
        if not args.dry_run:
            (run_dir / "run_manifest.json").write_text(
                json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
        if (args.record_image_digests and image_identity["mode"] == "content-addressed"
                and not args.dry_run):
            provenance = {}
            if image_identity.get("scheduler_image_digest"):
                provenance[image_identity["scheduler_image"]] = image_identity["scheduler_image_digest"]
            for _app, entry in image_identity.get("app_images", {}).items():
                if entry.get("digest"):
                    provenance[entry["ref"]] = entry["digest"]
            if provenance:
                lcimage.record_image_provenance(args.record_image_digests, provenance)
                print(f"[lcimage] recorded {len(provenance)} image digest(s) "
                      f"-> {args.record_image_digests}")

        # initial cleanup: bring apps down and cluster down
        for app in app_names:
            run_cmd(
                [
                    "make",
                    "clients-down",
                    f"APP_NAME={app}",
                    f"TARGET_APP=cmd/{app}",
                ],
                cwd=project_root,
                dry_run=args.dry_run,
                drylog=drylog,
                log_file=setup_log,
            )
        run_cmd(
            ["make", "down"],
            cwd=project_root,
            dry_run=args.dry_run,
            drylog=drylog,
            log_file=setup_log,
        )

    crashes = []  # process_crash records (wait_for_containers); any -> exit code 3
    # aggregate baseline rows
    baseline_spend_all = []
    baseline_stats_all = []
    baseline_event_all = []

    # --------- baseline experiments (isolated per-app) ---------
    print("=" * 80)
    print(f"Running {len(baseline_runs)} baseline experiments.")

    for b_idx, baseline_run in enumerate(baseline_runs, start=1):
        mapping = baseline_run["mapping"]
        mapping_str = ", ".join(f"{a}={cnt}" for a, cnt in sorted(mapping.items()))
        exp_dir = run_dir / baseline_run["name"]
        exp_dir.mkdir(parents=True, exist_ok=True)
        write_run_metadata(exp_dir, baseline_run.get("metadata"))
        run_log_path = logs_dir / f"{exp_dir.name}.log"
        print("=" * 80)
        print(f"BASELINE {b_idx}/{len(baseline_runs)}: {mapping_str}")

        with run_log_path.open("w") as run_log:
            write_run_log_header(
                run_log,
                run_kind="baseline",
                run_name=exp_dir.name,
                scheduler=args.scheduler,
                mapping=mapping,
                exp_dir=exp_dir,
            )
            if baseline_run.get("metadata"):
                append_log_block(run_log, "run metadata", json.dumps(baseline_run["metadata"], indent=2, sort_keys=True))

            # setup: cluster up
            up_cmd = ["make", "up", f"SCHEDULER={make_sched}"]
            if args.scheduler == "fcfs-preempt":
                # copy preempt list into the per-run workspace as preempt.lst
                copy_preempt_list(preempt_file, project_root, args.dry_run, drylog, log_file=run_log, iso=iso)
                _preempt_src = ws_path("preempt.lst", project_root, iso)
                up_cmd.append(f"PREEMPT_FILE={_preempt_src}")
                up_cmd.append(f"NON_PREEMPT_PRICE_FACTOR={args.non_preempt_price_factor}")
            run_cmd(up_cmd, cwd=project_root, dry_run=args.dry_run, drylog=drylog, log_file=run_log)
            maybe_warmup_cluster(args.pre_app_warmup_seconds, args.dry_run, log_file=run_log)

            # Launch every app behind one shared marker. Containers may take
            # different amounts of time to initialize, but none can enter the
            # market until all docker-run calls have completed.
            barrier_host, barrier_container = prepare_app_start_barrier(
                project_root, iso, exp_dir.name, args.dry_run, log_file=run_log
            )
            for a, num in mapping.items():
                if num <= 0:
                    continue
                run_cmd(
                    [
                        "make",
                        "clients-up",
                        f"NUM_CLIENTS={num}",
                        f"APP_NAME={a}",
                        f"TARGET_APP=cmd/{a}",
                    ],
                    cwd=project_root,
                    dry_run=args.dry_run,
                    drylog=drylog,
                    log_file=run_log,
                    env_updates=client_launch_env(
                        baseline_run.get("seed_bases", {}).get(a),
                        barrier_container,
                        slot_offset=int((baseline_run.get("metadata") or {}).get("app_slot", 1)) - 1
                        if (baseline_run.get("metadata") or {}).get("app") == a else 0,
                    ),
                )
            wait_for_app_start_readiness(
                app_start_ready_paths(barrier_host, mapping, iso_prefix),
                args.dry_run,
                log_file=run_log,
            )
            release_app_start_barrier(
                barrier_host, barrier_container, args.dry_run, log_file=run_log
            )

            # detect containers and wait
            app_containers = detect_app_containers(mapping, args.dry_run, name_prefix=iso_prefix)
            all_containers_flat = [c for lst in app_containers.values() for c in lst]
            print(f"Tracking {len(all_containers_flat)} app containers: {all_containers_flat}")
            append_log_line(run_log, f"Tracking {len(all_containers_flat)} app containers: {all_containers_flat}")
            if not all_containers_flat and not args.dry_run:
                # expected >=1 app container but none running: the app likely
                # crashed at startup. Capture the crash before we move on.
                for diag in diagnose_missing_app_containers(mapping.keys(), name_prefix=iso_prefix):
                    print(f"[app-container-diag] {diag}")
                    append_log_line(run_log, f"[app-container-diag] {diag}")
            crash = wait_for_containers(all_containers_flat, args.timeout_seconds, args.dry_run,
                                         log_file=run_log, exchange_name=iso_exchange_name)
            if crash is not None:
                record_process_crash(exp_dir, run_log, crash, iso_exchange_name, all_containers_flat)
                crashes.append(crash)
            print("Baseline experiment containers finished (or timeout hit). Collecting logs...")
            append_log_line(run_log, "Baseline experiment containers finished (or timeout hit). Collecting logs...")

            if not args.dry_run and crash is None:
                per_app_dir = exp_dir / "per_app"
                per_app_dir.mkdir(parents=True, exist_ok=True)
                # exchange_app utilization for baseline as well (optional)
                exch_log = docker_logs(iso_exchange_name, dry_run=False)
                append_log_block(run_log, "docker logs exchange_app", exch_log)
                parse_exchange_util(exch_log, exp_dir / "util.csv")
                parse_exchange_prices(exch_log, exp_dir / "price.csv")

                # app stats & spend; aggregate to global baseline CSVs
                container_logs = collect_container_logs(all_containers_flat, args.dry_run)
                write_container_logs(run_log, container_logs)
                spend_rows, stats_rows, event_rows = parse_app_logs(
                    app_containers,
                    exp_dir,
                    id_map,
                    fixed_node_prices,
                    args.scheduler,
                    non_preempt_price_factor=args.non_preempt_price_factor,
                    priority_patterns=priority_patterns,
                    container_logs=container_logs,
                )
                baseline_spend_all.extend(spend_rows)
                baseline_stats_all.extend(stats_rows)
                baseline_event_all.extend(event_rows)

            # teardown unless disabled
            if not args.no_teardown:
                for a in mapping.keys():
                    run_cmd(
                        [
                            "make",
                            "clients-down",
                            f"APP_NAME={a}",
                            f"TARGET_APP=cmd/{a}",
                        ],
                        cwd=project_root,
                        dry_run=args.dry_run,
                        drylog=drylog,
                        log_file=run_log,
                    )
                run_cmd(
                    ["make", "down"],
                    cwd=project_root,
                    dry_run=args.dry_run,
                    drylog=drylog,
                    log_file=run_log,
                )
            else:
                print("Skipping teardown due to --no-teardown.")
                append_log_line(run_log, "Skipping teardown due to --no-teardown.")

    # write aggregated baseline CSVs at run root
    if baseline_spend_all:
        with (run_dir / "baseline_spend.csv").open("w", newline="") as f:
            w = csv.writer(f)
            w.writerow(["app", "app_id", "ts", "spend"])
            for r in baseline_spend_all:
                w.writerow(r)

    if baseline_stats_all:
        with (run_dir / "baseline_stats.csv").open("w", newline="") as f:
            w = csv.writer(f)
            w.writerow(STATS_HEADER)
            for r in baseline_stats_all:
                w.writerow(r)

    # --------- colocated experiments ---------
    total_exps = len(experiment_runs)
    for exp_idx, experiment_run in enumerate(experiment_runs, start=1):
            mapping = experiment_run["mapping"]
            mapping_str = ", ".join(f"{app}={cnt}" for app, cnt in sorted(mapping.items()))
            exp_dir = run_dir / experiment_run["name"]
            exp_dir.mkdir(parents=True, exist_ok=True)
            write_run_metadata(exp_dir, experiment_run.get("metadata"))
            run_log_path = logs_dir / f"{exp_dir.name}.log"
            print("=" * 80)
            print(f"Experiment {exp_idx}/{total_exps}: {mapping_str}")

            with run_log_path.open("w") as run_log:
                write_run_log_header(
                    run_log,
                    run_kind="experiment",
                    run_name=exp_dir.name,
                    scheduler=args.scheduler,
                    mapping=mapping,
                    exp_dir=exp_dir,
                )
                if experiment_run.get("metadata"):
                    append_log_block(run_log, "run metadata", json.dumps(experiment_run["metadata"], indent=2, sort_keys=True))

                # setup: cluster up
                up_cmd = ["make", "up", f"SCHEDULER={make_sched}"]
                if args.scheduler == "fcfs-preempt":
                    copy_preempt_list(preempt_file, project_root, args.dry_run, drylog, log_file=run_log, iso=iso)
                    up_cmd.append(f"PREEMPT_FILE={ws_path('preempt.lst', project_root, iso)}")
                    up_cmd.append(f"NON_PREEMPT_PRICE_FACTOR={args.non_preempt_price_factor}")
                run_cmd(up_cmd, cwd=project_root, dry_run=args.dry_run, drylog=drylog, log_file=run_log)
                maybe_warmup_cluster(args.pre_app_warmup_seconds, args.dry_run, log_file=run_log)

                # Use the same release marker for every app in this experiment
                # so Python/container startup time cannot bias allocation.
                barrier_host, barrier_container = prepare_app_start_barrier(
                    project_root, iso, exp_dir.name, args.dry_run, log_file=run_log
                )
                for app, num in mapping.items():
                    if num <= 0:
                        continue
                    run_cmd(
                        [
                            "make",
                            "clients-up",
                            f"NUM_CLIENTS={num}",
                            f"APP_NAME={app}",
                            f"TARGET_APP=cmd/{app}",
                        ],
                        cwd=project_root,
                        dry_run=args.dry_run,
                        drylog=drylog,
                        log_file=run_log,
                        env_updates=client_launch_env(
                            experiment_run.get("seed_bases", {}).get(app),
                            barrier_container,
                        ),
                    )
                wait_for_app_start_readiness(
                    app_start_ready_paths(barrier_host, mapping, iso_prefix),
                    args.dry_run,
                    log_file=run_log,
                )
                release_app_start_barrier(
                    barrier_host, barrier_container, args.dry_run, log_file=run_log
                )

                # detect app containers and wait for completion
                app_containers = detect_app_containers(mapping, args.dry_run, name_prefix=iso_prefix)
                all_containers_flat = [c for lst in app_containers.values() for c in lst]
                print(f"Tracking {len(all_containers_flat)} app containers: {all_containers_flat}")
                append_log_line(run_log, f"Tracking {len(all_containers_flat)} app containers: {all_containers_flat}")
                if not all_containers_flat and not args.dry_run:
                    for diag in diagnose_missing_app_containers(mapping.keys(), name_prefix=iso_prefix):
                        print(f"[app-container-diag] {diag}")
                        append_log_line(run_log, f"[app-container-diag] {diag}")
                crash = wait_for_containers(all_containers_flat, args.timeout_seconds, args.dry_run,
                                             log_file=run_log, exchange_name=iso_exchange_name)
                if crash is not None:
                    record_process_crash(exp_dir, run_log, crash, iso_exchange_name, all_containers_flat)
                    crashes.append(crash)
                print("Experiment containers finished (or timeout hit). Collecting logs...")
                append_log_line(run_log, "Experiment containers finished (or timeout hit). Collecting logs...")

                # collect and parse logs
                if not args.dry_run and crash is None:
                    per_app_dir = exp_dir / "per_app"
                    per_app_dir.mkdir(parents=True, exist_ok=True)
                    # exchange_app utilization
                    exch_log = docker_logs(iso_exchange_name, dry_run=False)
                    append_log_block(run_log, "docker logs exchange_app", exch_log)
                    parse_exchange_util(exch_log, exp_dir / "util.csv")
                    parse_exchange_prices(exch_log, exp_dir / "price.csv")
                    # app stats & spend (per-exp only)
                    container_logs = collect_container_logs(all_containers_flat, args.dry_run)
                    write_container_logs(run_log, container_logs)
                    parse_app_logs(
                        app_containers,
                        exp_dir,
                        id_map,
                        fixed_node_prices,
                        args.scheduler,
                        non_preempt_price_factor=args.non_preempt_price_factor,
                        priority_patterns=priority_patterns,
                        container_logs=container_logs,
                    )

                # teardown unless disabled
                if not args.no_teardown:
                    for app in mapping.keys():
                        run_cmd(
                            [
                                "make",
                                "clients-down",
                                f"APP_NAME={app}",
                                f"TARGET_APP=cmd/{app}",
                            ],
                            cwd=project_root,
                            dry_run=args.dry_run,
                            drylog=drylog,
                            log_file=run_log,
                        )
                    run_cmd(
                        ["make", "down"],
                        cwd=project_root,
                        dry_run=args.dry_run,
                        drylog=drylog,
                        log_file=run_log,
                    )
                else:
                    print("Skipping teardown due to --no-teardown.")
                    append_log_line(run_log, "Skipping teardown due to --no-teardown.")

    # final summary file in run directory
    summary_path = run_dir / "summary.txt"
    with summary_path.open("w") as f:
        f.write("LaissezCloud experiment run summary\n")
        f.write(f"Scheduler: {args.scheduler}\n")
        f.write(f"Project path: {project_root}\n")
        f.write(f"Cluster config: {cluster_conf}\n")
        f.write(f"Experiment config: {exp_conf}\n")
        f.write(f"Run plan config: {run_plan_conf}\n")
        f.write(f"Logs directory: {logs_dir}\n")
        f.write(f"Baselines: {len(baseline_runs)}\n")
        f.write(f"Colocated experiments: {total_exps}\n")
        f.write("Apps:\n")
        for app, counts in sorted(app_to_counts.items()):
            f.write(f"  {app}: {counts}\n")
        f.write("\n")
        f.write("-" * 80 + "\n")
        f.write("Dry-run of commands executed / planned:\n")
        for line in drylog:
            f.write(line + "\n")

    print(f"Done. Results in {run_dir}")
    if crashes:
        print(f"{len(crashes)} unit(s) ended in a process crash; not scored.")
        sys.exit(3)


if __name__ == "__main__":
    main()
