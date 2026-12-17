#!/usr/bin/env python3
import argparse
import os
import subprocess
import sys
from pathlib import Path
from typing import Optional

# --------------------------------------------------------------------
# Helpers
# --------------------------------------------------------------------


def run(cmd: list[str], check: bool = True) -> subprocess.CompletedProcess:
    print("+", " ".join(cmd))
    return subprocess.run(cmd, check=check)


def get_proj_dir() -> Path:
    # Maintain PROJ_DIR semantics, but fall back to repo root relative to this file.
    env = os.environ.get("PROJ_DIR")
    if env:
        return Path(env).resolve()
    return Path(__file__).resolve().parents[3]  # .../apps/client-econagent/scripts/run_agents.py


def default_state_dir(proj_dir: Path) -> Path:
    return proj_dir / "apps" / "client-econagent" / "appstate"


def env_state_dir(proj_dir: Path) -> Path:
    # Per-run isolation: a unit can point client state at its own workspace so
    # concurrent units on one host never share state files.
    override = os.environ.get("LC_CLIENT_STATE_DIR", "").strip()
    if override:
        return Path(override).resolve()
    return default_state_dir(proj_dir)


def env_client_net() -> str:
    # Per-run isolation: the unit bridge a client attaches to (default lcnet).
    return os.environ.get("LC_CLIENT_NET", "").strip() or "lcnet"


def env_name_prefix() -> str:
    # Per-run isolation: optional prefix for app container / per-instance net
    # names so two units' clients do not collide. Empty -> legacy <app>_<i>.
    p = os.environ.get("LC_CLIENT_NAME_PREFIX", "").strip()
    return p


def app_image_tag(app: str, target: str) -> str:
    """Explicit app-image mapping for econagent builds.

    Legacy (default): the node-global mutable tag `econagent:<app>` — this is
    what makes concurrent units from DIFFERENT candidates alias one image.

    Content-addressed (isolated runs over a staged snapshot): run_evals.py
    exports LC_ECONAGENT_IMAGE_PREFIX=<lc-app/<digest24>> and the tag becomes
    `<lc-app/<digest24>>:<app-target>` — a per-candidate immutable identity.
    The same env var also lets a caller pin an explicit full reference
    (registry/namespace form) when the prefix ends with a reference.
    """
    prefix = os.environ.get("LC_ECONAGENT_IMAGE_PREFIX", "").strip()
    if not prefix:
        return f"econagent:{app}"
    t = (target or app).strip()
    if t.startswith("cmd/"):
        t = t[len("cmd/"):]
    t = t.strip("/") or app
    return f"{prefix}:{t}"


def load_sidecar_module(app: str) -> Optional[object]:
    """
    Look for sidecars/<APP>-sc.py next to this script and import it if present.

    Expected path:
        apps/client-econagent/scripts/sidecars/<app>-sc.py
    """
    scripts_dir = Path(__file__).resolve().parent
    sidecars_dir = scripts_dir / "sidecars"
    candidate = sidecars_dir / f"{app}-sc.py"
    if not candidate.is_file():
        return None

    import importlib.util

    spec = importlib.util.spec_from_file_location(f"sidecars.{app}_sc", candidate)
    if spec is None or spec.loader is None:
        return None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


# --------------------------------------------------------------------
# Core operations
# --------------------------------------------------------------------


def build_images(count: int, app: str, state_dir: str, target: str) -> None:
    proj_dir = get_proj_dir()
    state_dir_path = Path(state_dir) if state_dir else default_state_dir(proj_dir)

    image_tag = app_image_tag(app, target)

    # 1) Build main econagent image
    context = proj_dir / "apps" / "client-econagent"
    run([
        "docker", "build",
        "-t", image_tag,
        "--build-arg", f"TARGET={target}",
        str(context),
    ])

    # 2) Sidecar-specific build (if any)
    sidecar = load_sidecar_module(app)
    if sidecar and hasattr(sidecar, "build"):
        print(f"[INFO] Running sidecar build for app={app}")
        sidecar.build(
            app=app,
            count=count,
            proj_dir=str(proj_dir),
            state_dir=str(state_dir_path),
            target=target,
        )


def up_agents(count: int, app: str, state_dir: str, target: str) -> None:
    proj_dir = get_proj_dir()
    state_dir_path = Path(state_dir) if state_dir else env_state_dir(proj_dir)
    state_dir_path.mkdir(parents=True, exist_ok=True)
    client_net = env_client_net()
    name_prefix = env_name_prefix()
    prefix_str = f"{name_prefix}_" if name_prefix else ""

    image_tag = app_image_tag(app, target)
    seed_base_raw = os.environ.get("LFC_APP_SEED_BASE")
    seed_base = int(seed_base_raw) if seed_base_raw not in (None, "") else None
    infer_trace_path = os.environ.get("LFC_INFER_TRACE_PATH", "").strip()
    batch_miss_penalty_coeff = os.environ.get("BATCH_SLO_MISS_PENALTY_COEFF", "").strip()
    reconfig_runtime_scale = os.environ.get("LFC_RECONFIG_RUNTIME_SCALE", "").strip()
    reconfig_pricing_scale = os.environ.get("LFC_RECONFIG_PRICING_SCALE", "").strip()
    train_topology_aware = os.environ.get("LFC_TRAIN_TOPOLOGY_AWARE", "").strip()
    batch_max_nodes = os.environ.get("BATCH_APP_MAX_NODES", "").strip()
    infer_min_nodes = os.environ.get("INFER_APP_MIN_NODES", "").strip()
    # Knobs for the llm-*-app workloads (policyadapter.RunLLMApp); unset for
    # every other app, so their launch command is unchanged.
    llm_app_env = [
        f"{key}={os.environ[key].strip()}"
        for key in ("LLM_MAX_BID", "LLM_MIN_BID", "LLM_STRICT_SEQUENCE", "LLM_METRIC_INTERVAL", "LLM_BUDGET_HORIZON", "LLM_SHADOW_IMPERATIVE")
        if app.startswith("llm-") and os.environ.get(key, "").strip()
    ]
    # The simulator tick length goes to every app: a run that mixes llm-* and
    # handwritten apps must put them all on the same clock. Unset by default, so
    # runs that do not ask for it are unchanged.
    sim_tick = os.environ.get("LFC_SIM_TICK", "").strip()
    if sim_tick:
        llm_app_env.append(f"LFC_SIM_TICK={sim_tick}")
    if not infer_trace_path and app in ("infer-app", "llm-infer-app"):
        default_cached = state_dir_path / "AzureLLMInferenceTrace_code_1week.csv"
        if default_cached.is_file():
            infer_trace_path = f"/src/{default_cached.name}"

    # Load sidecar module once
    sidecar = load_sidecar_module(app)

    for i in range(1, count + 1):
        state_file = state_dir_path / f"{app}{i}_ea_state.json"
        name = f"{prefix_str}{app}_{i}"

        # 1) Start sidecar for this instance (if defined)
        if sidecar:
            # Prefer per-instance hook if available
            if hasattr(sidecar, "up"):
                # new per-instance API
                sidecar.up(
                    app=app,
                    idx=i,
                    proj_dir=str(proj_dir),
                    state_dir=str(state_dir_path),
                    target=target,
                )
            # Fallback: legacy bulk up() – only call once to avoid duplicates
            elif i == 1 and hasattr(sidecar, "up"):
                print(f"[INFO] Starting sidecars for app={app} (bulk)")
                sidecar.up(
                    app=app,
                    count=count,
                    proj_dir=str(proj_dir),
                    state_dir=str(state_dir_path),
                    target=target,
                )

        # 2) Start main EA container for this instance
        appnet = f"{name}_lfc-deploy-net"
        appnet_exists = subprocess.run(
            ["docker", "network", "inspect", appnet],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        if appnet_exists.returncode != 0:
            # create it
            run([
                "docker", "network", "create", appnet,
            ])

        run([
            "docker", "run", "-d",
            "--name", name,
            "--network", client_net,
            "-v", f"{state_dir_path}:/src",
            "-e", f"OTEL_SERVICE_NAME={name}",
            "-e", f"LC_RUN_ID={os.environ.get('LC_RUN_ID', 'unassigned')}",
            "-e", f"LC_DASHBOARD_URL={os.environ.get('LC_DASHBOARD_URL', 'http://finance_dashboard:8088')}",
            "-e", f"OTEL_RESOURCE_ATTRIBUTES=run.id={os.environ.get('LC_RUN_ID', 'unassigned')}",
            "-e", f"LFC_APP_IDX={i}",
            *([] if seed_base is None else ["-e", f"LFC_APP_SEED={seed_base + i - 1}"]),
            *([] if not infer_trace_path else ["-e", f"LFC_INFER_TRACE_PATH={infer_trace_path}"]),
            *([] if not batch_miss_penalty_coeff else ["-e", f"BATCH_SLO_MISS_PENALTY_COEFF={batch_miss_penalty_coeff}"]),
            *([] if not reconfig_runtime_scale else ["-e", f"LFC_RECONFIG_RUNTIME_SCALE={reconfig_runtime_scale}"]),
            *([] if not reconfig_pricing_scale else ["-e", f"LFC_RECONFIG_PRICING_SCALE={reconfig_pricing_scale}"]),
            *([] if not train_topology_aware else ["-e", f"LFC_TRAIN_TOPOLOGY_AWARE={train_topology_aware}"]),
            *([] if not batch_max_nodes else ["-e", f"BATCH_APP_MAX_NODES={batch_max_nodes}"]),
            *([] if not infer_min_nodes else ["-e", f"INFER_APP_MIN_NODES={infer_min_nodes}"]),
            *[arg for kv in llm_app_env for arg in ("-e", kv)],
            # The client joins the unit's private Docker network, so it talks
            # to the Compose service alias on the container-internal port.
            # LC_EXCHANGE_HOST_PORT is only the host-side publish/probe port;
            # using it here makes the client exit before evidence is emitted.
            image_tag,
            "-market", "exchange_app:4000",
            "-app", name,
            "-state", f"/src/{state_file.name}",
        ])
        run([
            "docker", "network", "connect", appnet, name,
        ])

def down_agents(app: str, state_dir: str, target: str) -> None:
    proj_dir = get_proj_dir()
    state_dir_path = Path(state_dir) if state_dir else env_state_dir(proj_dir)
    name_prefix = env_name_prefix()
    prefix_str = f"{name_prefix}_" if name_prefix else ""

    # 1) Stop and remove main EA containers
    # Equivalent of: docker ps -a | grep "^${PREFIX}${APP}_" | docker rm -f ...
    ps = subprocess.run(
        ["docker", "ps", "-a", "--format", "{{.Names}}"],
        check=True,
        capture_output=True,
        text=True,
    )
    names = [line.strip() for line in ps.stdout.splitlines() if line.startswith(f"{prefix_str}{app}_")]
    if names:
        print("Force removing containers:", " ".join(names))
        run(["docker", "rm", "-f", *names])

    # 2) Sidecar teardown
    sidecar = load_sidecar_module(app)
    if sidecar and hasattr(sidecar, "down"):
        print(f"[INFO] Stopping sidecars for app={app}")
        sidecar.down(
            app=app,
            proj_dir=str(proj_dir),
            state_dir=str(state_dir_path),
            target=target,
        )

    # 3) Remove ONLY this unit's per-instance client networks
    #    (<prefix><app>_<i>_lfc-deploy-net). Never remove the shared lcnet or the
    #    unit bridge lcnet-<ns> — those are owned by the allocation/runner.
    ps = subprocess.run(
        ["docker", "network", "ls", "-q", "--filter",
         f"name={prefix_str}{app}_", "--filter", "name=_lfc-deploy-net"],
        check=True,
        capture_output=True,
        text=True,
    )
    names = [line.strip() for line in ps.stdout.splitlines() if line]
    if names:
        print("Force removing networks:", " ".join(names))
        run(["docker", "network", "rm", *names])

    # 4) Remove state files
    for f in state_dir_path.glob(f"{prefix_str}{app}*"):
        try:
            print("Removing state file", f)
            f.unlink()
        except FileNotFoundError:
            pass


# --------------------------------------------------------------------
# CLI
# --------------------------------------------------------------------


def parse_args(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Build, run, and stop econagent containers (and optional sidecars).",
    )

    sub = parser.add_subparsers(dest="command", required=True)

    common = argparse.ArgumentParser(add_help=False)
    common.add_argument("count", type=int, nargs="?", default=1, help="Number of EA containers")
    common.add_argument("app", nargs="?", default="demo-app", help="App name (e.g. demo-app, batch-app)")
    common.add_argument(
        "state_dir",
        nargs="?",
        default="",
        help="State dir (defaults to $PROJ_DIR/apps/client-econagent/appstate)",
    )
    common.add_argument(
        "target",
        nargs="?",
        default="cmd/demo-app",
        help="Go build target (e.g. cmd/demo-app, cmd/batch-app)",
    )

    # For compatibility with your current 4-arg usage, all subcommands reuse the same positional args
    sub.add_parser("build", parents=[common], help="Build images for app (and its sidecars)")
    sub.add_parser("up", parents=[common], help="Start containers for app (and its sidecars)")
    sub.add_parser("down", parents=[common], help="Stop containers for app (and its sidecars)")

    return parser.parse_args(argv)


def main(argv: list[str]) -> None:
    args = parse_args(argv)

    # For Makefile compatibility: allow calls like
    #   ./scripts/run_agents.py up 10 batch-app "" cmd/batch-app
    count = getattr(args, "count", 1)
    app = getattr(args, "app", "demo-app")
    state_dir = getattr(args, "state_dir", "")
    target = getattr(args, "target", "cmd/demo-app")

    if args.command == "build":
        build_images(count=count, app=app, state_dir=state_dir, target=target)
    elif args.command == "up":
        up_agents(count=count, app=app, state_dir=state_dir, target=target)
    elif args.command == "down":
        down_agents(app=app, state_dir=state_dir, target=target)
    else:
        raise SystemExit(f"Unknown command {args.command!r}")


if __name__ == "__main__":
    main(sys.argv[1:])
