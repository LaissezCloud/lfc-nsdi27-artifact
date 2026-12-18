#!/usr/bin/env python3
import argparse
import json
import os
import re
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


_SLOT_KEY = re.compile(r"^(?P<name>[A-Z0-9_]+?)__SLOT(?P<slot>[0-9]+)$")


def slot_overrides(slot: int, environ=None) -> dict:
    """Per-slot tenant settings: an env var NAME__SLOT<k> sets NAME for the
    tenant in slot k only (e.g. TRAIN_APP_START_TICK__SLOT3=50). Slots count
    from 1 per app type, as the containers do; an alone run of slot k passes
    LC_SLOT_OFFSET=k-1 so its single instance gets slot k's values. The same
    env reaches every arm of a unit, so the override applies to all arms."""
    environ = os.environ if environ is None else environ
    out = {}
    for key, val in environ.items():
        m = _SLOT_KEY.match(key)
        if m and int(m.group("slot")) == slot and str(val).strip() != "":
            out[m.group("name")] = str(val).strip()
    return out


def get_proj_dir() -> Path:
    # PROJ_DIR, else the repository root relative to this file.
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
    # names so two units' clients do not collide. Empty -> <app>_<i>.
    p = os.environ.get("LC_CLIENT_NAME_PREFIX", "").strip()
    return p


def app_image_tag(app: str, target: str) -> str:
    """Image tag of an econagent build.

    LC_ECONAGENT_IMAGE_MAP (JSON, target -> digest-pinned image) wins; else
    LC_ECONAGENT_IMAGE_PREFIX=<prefix> gives `<prefix>:<app-target>`; unset,
    the tag is `econagent:<app>`.
    """
    normalized = (target or app).removeprefix("cmd/").strip("/") or app
    image_map = os.environ.get("LC_ECONAGENT_IMAGE_MAP", "").strip()
    if image_map:
        try:
            mapped = json.loads(image_map).get(normalized)
        except json.JSONDecodeError as exc:
            raise RuntimeError("invalid LC_ECONAGENT_IMAGE_MAP") from exc
        if not isinstance(mapped, str) or "@sha256:" not in mapped:
            raise RuntimeError(f"registry mode has no digest-pinned image for {normalized}")
        return mapped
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

    # 1) Build main econagent image (context: the repository root, as the image
    #    needs ../laissezcloud/econadapter too)
    context = proj_dir.parent
    run([
        "docker", "build",
        "-t", image_tag,
        "--build-arg", f"TARGET={target}",
        "-f", str(proj_dir / "apps" / "client-econagent" / "Dockerfile"),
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
    train_max_nodes = os.environ.get("TRAIN_APP_MAX_NODES", "").strip()
    train_work_pepo = os.environ.get("TRAIN_APP_WORK_PER_EPOCH", "").strip()
    batch_work_total = os.environ.get("BATCH_APP_WORK_TOTAL", "").strip()
    simulation_start_barrier = os.environ.get("LFC_SIMULATION_START_BARRIER", "").strip()
    # The cluster file the market is built from describes the hardware; the
    # simulators' data path reads it for physical placement (train locality
    # law). Tenant planning does not read it.
    cluster_json = os.environ.get("LC_CLUSTER_JSON", "").strip() or str(proj_dir / "cluster.json")
    topology_args = (["-v", f"{cluster_json}:/lc-cluster.json:ro", "-e", "LFC_CLUSTER_TOPOLOGY=/lc-cluster.json"]
                     if Path(cluster_json).is_file() else [])
    if not topology_args:
        print(f"[WARN] cluster file {cluster_json} not found: tenants run without physical placement")
    # Bidding knobs (pricing mode / budget / SLO penalty / deadline). Generic
    # passthrough so adding a knob needs one name here, not a new -e line.
    _bid_knob_names = (
        "BATCH_APP_PRICING", "BATCH_APP_SPOT_BID_FRAC", "BATCH_APP_SPOT_SELL_MARGIN",
        "BATCH_APP_BUDGET", "BATCH_APP_SLO_PENALTY", "BATCH_APP_DEADLINE",
        "TRAIN_APP_BUDGET", "TRAIN_APP_SLO_PENALTY", "TRAIN_APP_SLO_WINDOW_TICKS",
        "TRAIN_APP_MISS_PENALTY_COEFF", "TRAIN_APP_MAX_TICKS",
        # Locality factor of a peer in another scale-up domain (fttrain_fsm.go).
        "TRAIN_APP_SCALEOUT_FACTOR",
        "TRAIN_APP_RUN_TO_COMPLETION",
        "TRAIN_APP_OUTBID_NEIGHBOR",
        "INFER_APP_BUDGET", "INFER_APP_VALUE", "INFER_APP_PACE_MIN_FRAC", "INFER_APP_PACE_HOLD", "INFER_APP_SLO_PENALTY", "INFER_APP_DEADLINE",
        "INFER_APP_MISS_PENALTY_COEFF", "INFER_APP_MAX_TICKS",
        "INFER_APP_TPUT_H100", "INFER_APP_TPUT_A100", "INFER_APP_RATE_SCALE",
        "INFER_APP_TRACE_SEC_PER_TICK", "INFER_APP_LATENCY_TICKS",
        # Service class on the inference / training tenants, same three modes as
        # batch (cmd/infer-app, cmd/train-app selectPricing).
        "INFER_APP_PRICING", "INFER_APP_SPOT_BID_FRAC", "INFER_APP_SPOT_SELL_MARGIN",
        "TRAIN_APP_PRICING", "TRAIN_APP_SPOT_BID_FRAC", "TRAIN_APP_SPOT_SELL_MARGIN",
        # Late start, off by default (fsms/simulator.go appStartDelay).
        "BATCH_APP_START_TICK", "TRAIN_APP_START_TICK", "INFER_APP_START_TICK",
        # GPU types the training job can run on (fsms trainAllowedTypes); unset = all.
        "TRAIN_APP_TYPES",
    )
    bid_knob_env = []
    for _n in _bid_knob_names:
        _v = os.environ.get(_n, "").strip()
        if _v:
            bid_knob_env += ["-e", f"{_n}={_v}"]
    # EA main-loop period (reprice open bids, auto-shrink check). The Go default
    # is 3 s = 30 FSM ticks of market latency at 100 ms/tick; runners set
    # LFC_EA_TICK=1s (10 ticks) so the market reacts within one cold start.
    ea_tick = os.environ.get("LFC_EA_TICK", "").strip()
    ea_tick_args = ["-tick", ea_tick] if ea_tick else []
    if not infer_trace_path and app == "infer-app":
        default_cached = state_dir_path / "AzureLLMInferenceTrace_code_1week.csv"
        if default_cached.is_file():
            infer_trace_path = f"/src/{default_cached.name}"

    # Load sidecar module once
    sidecar = load_sidecar_module(app)

    try:
        slot_offset = int(os.environ.get("LC_SLOT_OFFSET", "0") or 0)
    except ValueError:
        slot_offset = 0
    # Knobs passed as -e NAME=value; per-slot overrides replace or add values.
    fixed_knobs = [
        ("BATCH_SLO_MISS_PENALTY_COEFF", batch_miss_penalty_coeff),
        ("LFC_RECONFIG_RUNTIME_SCALE", reconfig_runtime_scale),
        ("LFC_RECONFIG_PRICING_SCALE", reconfig_pricing_scale),
        ("LFC_APP_GROW", os.environ.get("LFC_APP_GROW", "").strip()),
        ("BATCH_APP_SCALEOUT_FACTOR", os.environ.get("BATCH_APP_SCALEOUT_FACTOR", "").strip()),
        ("LFC_TRAIN_TOPOLOGY_AWARE", train_topology_aware),
        ("BATCH_APP_MAX_NODES", batch_max_nodes),
        ("INFER_APP_MIN_NODES", infer_min_nodes),
        ("TRAIN_APP_MAX_NODES", train_max_nodes),
        ("TRAIN_APP_WORK_PER_EPOCH", train_work_pepo),
        ("BATCH_APP_WORK_TOTAL", batch_work_total),
    ] + [(_n, os.environ.get(_n, "").strip()) for _n in _bid_knob_names]

    for i in range(1, count + 1):
        state_file = state_dir_path / f"{app}{i}_ea_state.json"
        name = f"{prefix_str}{app}_{i}"
        ov = slot_overrides(i + slot_offset)
        knob_env = []
        for _n, _v in fixed_knobs:
            _v = ov.pop(_n, _v)
            if _v:
                knob_env += ["-e", f"{_n}={_v}"]
        for _n in sorted(ov):
            knob_env += ["-e", f"{_n}={ov[_n]}"]
        if ov or slot_offset:
            print(f"[INFO] {name}: slot {i + slot_offset}, per-slot settings {sorted(ov)}")

        # 1) Start sidecar for this instance (if defined)
        if sidecar:
            # Prefer per-instance hook if available
            if hasattr(sidecar, "up"):
                sidecar.up(
                    app=app,
                    idx=i,
                    proj_dir=str(proj_dir),
                    state_dir=str(state_dir_path),
                    target=target,
                )
            # Fallback: bulk up() – only call once to avoid duplicates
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
            # Mount the cached infer trace at the same absolute path it has on
            # the host so LFC_INFER_TRACE_PATH resolves inside the container
            # (unset: the app downloads the ~693MB trace from Azure).
            *([] if not infer_trace_path else ["-v", f"{infer_trace_path}:{infer_trace_path}:ro"]),
            "-e", f"OTEL_SERVICE_NAME={name}",
            "-e", f"LC_RUN_ID={os.environ.get('LC_RUN_ID', 'unassigned')}",
            "-e", f"LC_DASHBOARD_URL={os.environ.get('LC_DASHBOARD_URL', 'http://finance_dashboard:8088')}",
            "-e", f"OTEL_RESOURCE_ATTRIBUTES=run.id={os.environ.get('LC_RUN_ID', 'unassigned')}",
            "-e", f"LFC_APP_IDX={i}",
            *([] if seed_base is None else ["-e", f"LFC_APP_SEED={seed_base + i - 1}"]),
            *([] if not infer_trace_path else ["-e", f"LFC_INFER_TRACE_PATH={infer_trace_path}"]),
            *knob_env,
            *([] if not simulation_start_barrier else ["-e", f"LFC_SIMULATION_START_BARRIER={simulation_start_barrier}"]),
            *topology_args,
            # The client joins the unit's private Docker network, so it talks
            # to the Compose service alias on the container-internal port.
            # LC_EXCHANGE_HOST_PORT is only the host-side publish/probe port.
            image_tag,
            "-market", "exchange_app:4000",
            "-app", name,
            "-state", f"/src/{state_file.name}",
            *ea_tick_args,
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
        # One anchored pattern: Docker ORs repeated name filters, which would
        # also match the networks of other units running on this host.
        ["docker", "network", "ls", "-q", "--filter",
         f"name=^{re.escape(prefix_str + app)}_.*_lfc-deploy-net$"],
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
    common.add_argument("app", nargs="?", default="batch-app", help="App name (e.g. batch-app)")
    common.add_argument(
        "state_dir",
        nargs="?",
        default="",
        help="State dir (defaults to $PROJ_DIR/apps/client-econagent/appstate)",
    )
    common.add_argument(
        "target",
        nargs="?",
        default="cmd/batch-app",
        help="Go build target (e.g. cmd/batch-app)",
    )

    # All subcommands take the same positional args
    sub.add_parser("build", parents=[common], help="Build images for app (and its sidecars)")
    sub.add_parser("up", parents=[common], help="Start containers for app (and its sidecars)")
    sub.add_parser("down", parents=[common], help="Stop containers for app (and its sidecars)")

    return parser.parse_args(argv)


def main(argv: list[str]) -> None:
    args = parse_args(argv)

    # Called by the Makefile as
    #   ./scripts/run_agents.py up 10 batch-app "" cmd/batch-app
    count = getattr(args, "count", 1)
    app = getattr(args, "app", "batch-app")
    state_dir = getattr(args, "state_dir", "")
    target = getattr(args, "target", "cmd/batch-app")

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
