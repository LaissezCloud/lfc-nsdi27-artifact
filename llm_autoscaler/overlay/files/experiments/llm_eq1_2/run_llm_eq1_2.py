#!/usr/bin/env python3
"""Run eq1_2 (subscription ratio) with LLM-over-OpenTelemetry autoscalers.

The handwritten batch-app / infer-app / train-app are replaced by
llm-batch-app / llm-infer-app / llm-train-app: the same FSMs, with every
grow/shrink/bid decision made by one llm-otel-agent sidecar per app instance.

Safety contract (the shared laissezcloud / laissezcloud-evals repos are in use):
  * Nothing is written under --evals-root. Its harness is copied into the
    campaign directory once and run from there (PYTHONDONTWRITEBYTECODE=1).
  * --project-root is this isolated clone; workspaces live in the campaign dir.
  * Image tags, compose projects, networks, container names and host ports are
    all campaign-specific (see campaign_env).
  * Seeds are derived exactly as the handwritten eq1_2 (plan generated with the
    original app names, then renamed), so workloads are directly comparable.
"""

from __future__ import annotations

import argparse
import hashlib
import importlib
import json
import os
import re
import shutil
import subprocess
import sys
import time
from pathlib import Path

CLONE_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_EVALS_ROOT = CLONE_ROOT.parent / "laissezcloud-evals"
SCHEDULERS = ("fcfs", "fcfs-preempt", "lfc")
NON_PREEMPT_PRICE_FACTOR = 0.6  # as in harness/scripts/eval/fig_common.py
RENAME = {"batch-app": "llm-batch-app", "infer-app": "llm-infer-app", "train-app": "llm-train-app"}
APP_TOKEN = re.compile(r"(?<![A-Za-z0-9-])(batch-app|infer-app|train-app)(?![A-Za-z0-9-])")
LLM_APP_KNOBS = ("LLM_MAX_BID", "LLM_MIN_BID", "LLM_STRICT_SEQUENCE", "LLM_METRIC_INTERVAL", "LLM_BUDGET_HORIZON", "LLM_SHADOW_IMPERATIVE", "LFC_SIM_TICK")
TRACE_NAME = "AzureLLMInferenceTrace_code_1week.csv"


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--campaign-root", required=True, type=Path, help="New or resumable output directory for this campaign.")
    p.add_argument("--evals-root", type=Path, default=DEFAULT_EVALS_ROOT, help="laissezcloud-evals checkout (read only).")
    p.add_argument("--project-root", type=Path, default=CLONE_ROOT, help="Isolated laissezcloud clone with the llm-* apps.")
    src = p.add_mutually_exclusive_group()
    src.add_argument("--from-run-plan", type=Path, help="Mirror an existing handwritten eq1_2 run plan (same names, seeds, cluster).")
    p.add_argument("--cluster-config", type=Path, help="Cluster config when generating a plan (default: the plan's, else cluster.micro.json).")
    p.add_argument("--app-demand-profile", type=Path, help="Demand profile when generating (default: evals eq1_2_app_demand.json).")
    p.add_argument("--master-seed", type=int, default=20260314)
    p.add_argument("--schedulers", default=",".join(SCHEDULERS))
    p.add_argument("--ratios", default="", help="Comma-separated ratio labels to keep, e.g. 2.0 (default: all).")
    p.add_argument("--reps", default="", help="Comma-separated rep numbers or ranges, e.g. 1-3,7 (default: all).")
    p.add_argument("--include-runs", default="", help="Regex on run names applied after selection (smoke tests; may drop all experiments).")
    p.add_argument("--timeout-seconds", type=int, default=600)
    p.add_argument("--port-base", type=int, default=52000, help="Host port base; each scheduler gets its own 4096-port band.")
    p.add_argument("--serial", action="store_true", help="Run schedulers one after another instead of concurrently.")
    p.add_argument("--model-net", default=os.environ.get("LLM_MODEL_NET", ""), help="Docker network of the model server.")
    p.add_argument("--model-endpoint", default=os.environ.get("LLM_MODEL_ENDPOINT", ""), help="Model base URL on --model-net.")
    p.add_argument("--agent-args", default=os.environ.get("LLM_AGENT_ARGS", ""), help="Extra llm-otel-agent flags.")
    p.add_argument("--infer-trace", type=Path, default=None, help=f"Local {TRACE_NAME} (default: first *.csv in $LC_INFER_TRACE_CACHE_DIR).")
    p.add_argument("--handwritten-root", type=Path, help="Optional handwritten eq1_2 results dir (with lfc/fcfs/fcfs-preempt) to overlay.")
    p.add_argument("--keep-images", action="store_true", help="Keep this campaign's lc-llm-app/<token> and lc-llm-exchange/<token> images afterwards.")
    p.add_argument("--dry-run", action="store_true", help="Generate inputs and run run_evals.py --dry-run only.")
    p.add_argument("--plot-only", action="store_true", help="Only regenerate plots for an existing campaign.")
    p.add_argument("--merge-shards", nargs="+", type=Path, default=None,
                   help="Shard campaign roots (same plan, disjoint reps) to link into --campaign-root/eq1_2/<scheduler>/, then plot.")
    p.add_argument("--prepare-only", action="store_true",
                   help="Snapshot the harness and write the plan, then exit. Later invocations (e.g. one Slurm job per "
                        "scheduler) reuse exactly these inputs instead of regenerating them.")
    return p.parse_args()


# ---------------------------------------------------------------- snapshot ----

def git(repo: Path, *args: str) -> str:
    out = subprocess.run(["git", "--no-optional-locks", "-C", str(repo), *args], capture_output=True, text=True)
    return out.stdout.strip() if out.returncode == 0 else ""


def repo_identity(repo: Path) -> dict:
    return {
        "path": str(repo),
        "head": git(repo, "rev-parse", "HEAD"),
        "branch": git(repo, "rev-parse", "--abbrev-ref", "HEAD"),
        "status_sha256": hashlib.sha256(git(repo, "status", "--porcelain=v1", "--untracked-files=all").encode()).hexdigest(),
        "diff_sha256": hashlib.sha256(git(repo, "diff", "HEAD").encode()).hexdigest(),
    }


def snapshot_evals(evals_root: Path, dest: Path) -> Path:
    """Copy (read-only on the source) the harness pieces eq1_2 needs."""
    if (dest / ".complete").exists():
        return dest
    if dest.exists():
        shutil.rmtree(dest)
    dest.mkdir(parents=True)
    ignore = shutil.ignore_patterns("__pycache__", "*.pyc", ".pytest_cache")
    for rel in ("scripts", "cluster_configs", "preempt_lists", "plots"):
        shutil.copytree(evals_root / rel, dest / rel, ignore=ignore, symlinks=True)
    (dest / "experiment_configs").mkdir()
    shutil.copy2(evals_root / "experiment_configs" / "eq1_2_app_demand.json", dest / "experiment_configs")
    (dest / "identity.json").write_text(json.dumps(repo_identity(evals_root), indent=2) + "\n")
    (dest / ".complete").write_text(time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()) + "\n")
    return dest


# -------------------------------------------------------------------- plan ----

def parse_reps(raw: str) -> set[int] | None:
    if not raw:
        return None
    reps: set[int] = set()
    for part in raw.split(","):
        lo, _, hi = part.partition("-")
        reps.update(range(int(lo), int(hi or lo) + 1))
    return reps


def rename_token(text: str) -> str:
    return APP_TOKEN.sub(lambda m: RENAME[m.group(1)], text)


def rename_run(run: dict) -> dict:
    run = json.loads(json.dumps(run))
    run["name"] = rename_token(run["name"])
    run["mapping"] = {RENAME.get(a, a): c for a, c in run["mapping"].items()}
    run["seed_bases"] = {RENAME.get(a, a): s for a, s in run.get("seed_bases", {}).items()}
    meta = run.get("metadata") or {}
    if "app" in meta:
        meta["app"] = RENAME.get(meta["app"], meta["app"])
    for key in ("mapping", "weighted_demands"):
        if isinstance(meta.get(key), dict):
            meta[key] = {RENAME.get(a, a): v for a, v in meta[key].items()}
    meta["autoscaler"] = "llm-otel"
    run["metadata"] = meta
    return run


def generate_handwritten_plan(snapshot: Path, out_dir: Path, seed: int, cluster: Path, profile: Path) -> dict:
    sys.path[:0] = [str(snapshot / "scripts" / "eval"), str(snapshot / "scripts")]
    run_eq1_2 = importlib.import_module("run_eq1_2")
    _, plan_path, *_ = run_eq1_2.build_eq1_2_inputs(out_dir, seed, cluster, profile)
    return json.loads(Path(plan_path).read_text())


def select_runs(plan: dict, ratios: set[str] | None, reps: set[int] | None) -> dict:
    experiments = [r for r in plan["experiment_runs"]
                   if (ratios is None or str(r["metadata"].get("ratio_label")) in ratios)
                   and (reps is None or int(r["metadata"]["rep_run"]) in reps)]
    needed = {(int(r["metadata"]["rep_run"]), app, slot)
              for r in experiments for app, count in r["mapping"].items() for slot in range(1, int(count) + 1)}
    baselines = [b for b in plan["baseline_runs"]
                 if (int(b["metadata"]["rep_run"]), b["metadata"]["app"], int(b["metadata"]["app_slot"])) in needed]
    if not experiments:
        raise SystemExit("selection kept no experiment runs")
    return {**plan, "baseline_runs": baselines, "experiment_runs": experiments}


def build_inputs(args: argparse.Namespace, snapshot: Path, eq_root: Path) -> tuple[Path, Path, Path, dict]:
    inputs = eq_root / "inputs"
    prepared = inputs / "prepared.json"
    if prepared.exists():
        meta = json.loads(prepared.read_text())
        plan_path, config_path = inputs / "eq1_2_run_plan.json", inputs / "eq1_2_experiment_config.json"
        print(f"[llm-eq1_2] reusing prepared inputs from {meta['prepared_at']} (selection flags ignored)")
        return plan_path, config_path, Path(meta["cluster_config"]), json.loads(plan_path.read_text())
    inputs.mkdir(parents=True, exist_ok=True)
    if args.from_run_plan:
        handwritten = json.loads(args.from_run_plan.read_text())
        shutil.copy2(args.from_run_plan, inputs / "handwritten_run_plan.json")
    else:
        cluster = (args.cluster_config or snapshot / "cluster_configs" / "cluster.micro.json").resolve()
        profile = (args.app_demand_profile or snapshot / "experiment_configs" / "eq1_2_app_demand.json").resolve()
        handwritten = generate_handwritten_plan(snapshot, eq_root / "handwritten", args.master_seed, cluster, profile)
    ratios = {r.strip() for r in args.ratios.split(",") if r.strip()} or None
    selected = select_runs(handwritten, ratios, parse_reps(args.reps))
    if args.include_runs:
        keep = re.compile(args.include_runs)
        selected = {**selected, **{k: [r for r in selected[k] if keep.search(rename_token(r["name"]))] for k in ("baseline_runs", "experiment_runs")}}
        if not selected["baseline_runs"] and not selected["experiment_runs"]:
            raise SystemExit("--include-runs matched nothing")
    plan = {
        "plan_metadata": {**selected.get("plan_metadata", {}), "autoscaler": "llm-otel", "renamed_apps": RENAME,
                          "selection": {"ratios": sorted(ratios) if ratios else "all", "reps": args.reps or "all"}},
        "baseline_runs": [rename_run(r) for r in selected["baseline_runs"]],
        "experiment_runs": [rename_run(r) for r in selected["experiment_runs"]],
    }
    counts: dict[str, set[int]] = {}
    for run in plan["baseline_runs"] + plan["experiment_runs"]:
        for app, count in run["mapping"].items():
            counts.setdefault(app, set()).add(int(count))
    experiment_config = {app: ",".join(str(c) for c in sorted(v)) for app, v in sorted(counts.items())}
    plan_path = inputs / "eq1_2_run_plan.json"
    config_path = inputs / "eq1_2_experiment_config.json"
    plan_path.write_text(json.dumps(plan, indent=2) + "\n")
    config_path.write_text(json.dumps(experiment_config, indent=2) + "\n")
    cluster_path = Path(plan["plan_metadata"].get("cluster_config") or snapshot / "cluster_configs" / "cluster.micro.json")
    if args.cluster_config:
        cluster_path = args.cluster_config
    elif str(cluster_path).startswith(str(args.evals_root.resolve())):
        cluster_path = snapshot / Path(cluster_path).relative_to(args.evals_root.resolve())
    if args.prepare_only:
        prepared.write_text(json.dumps({"prepared_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                                        "cluster_config": str(cluster_path.resolve())}, indent=2) + "\n")
    return plan_path, config_path, cluster_path.resolve(), plan


# --------------------------------------------------------------------- run ----

def docker_token(text: str) -> str:
    token = re.sub(r"[^a-z0-9-]", "-", text.lower()).strip("-")[:24] or "campaign"
    return f"{token}-{hashlib.sha256(text.encode()).hexdigest()[:6]}"


def run_namespace(run_id: str) -> str:
    """run_evals.py's namespace for an isolated run id (namespace_from_run_id)."""
    return hashlib.sha256(run_id.encode()).hexdigest()[:8]


def campaign_env(args: argparse.Namespace, token: str, eq_root: Path, scheduler: str, run_id: str) -> dict[str, str]:
    env = dict(os.environ)
    ns = run_namespace(run_id)
    make_sched = "fcfs" if scheduler == "fcfs-preempt" else scheduler
    env.update({
        "PYTHONDONTWRITEBYTECODE": "1",
        "LC_ECONAGENT_IMAGE_PREFIX": f"lc-llm-app/{token}",
        "LC_EXCHANGE_IMAGE": f"lc-llm-exchange/{token}:{make_sched}",
        "LC_WORKSPACE_BASE": str(eq_root.parent / "workspace"),
        "LLM_MODEL_NET": args.model_net,
        "LLM_MODEL_ENDPOINT": args.model_endpoint,
        "LLM_DECISIONS_DIR": str(eq_root / "decisions" / scheduler),
        "LLM_AGENT_ARGS": args.agent_args,
        # run_evals.py namespaces every compose container name except the
        # dashboard; without this, concurrent units collide on "finance_dashboard".
        "LC_DASHBOARD_NAME": f"{ns}_finance_dashboard",
    })
    for key in ("LC_CLOUD_MADCIM_IMAGE",):
        env.pop(key, None)
    return env


def seed_infer_trace(args: argparse.Namespace, workspace: Path, run_id: str, plan: dict) -> None:
    if not any("llm-infer-app" in r["mapping"] for r in plan["baseline_runs"] + plan["experiment_runs"]):
        return
    src = args.infer_trace
    cache_dir = os.environ.get("LC_INFER_TRACE_CACHE_DIR", "")
    if src is None and cache_dir:
        src = next(iter(sorted(Path(cache_dir).glob("*.csv"))), None)
    if src is None or not Path(src).is_file():
        raise SystemExit(f"llm-infer-app needs a local {TRACE_NAME}: pass --infer-trace or set LC_INFER_TRACE_CACHE_DIR")
    dst = workspace / "lc-ws" / run_id / "client-state" / TRACE_NAME
    if dst.exists():
        return
    dst.parent.mkdir(parents=True, exist_ok=True)
    try:
        os.link(src, dst)  # a hard link never modifies the shared cache
    except OSError:
        shutil.copy2(src, dst)


def run_evals_cmd(args, snapshot, scheduler, index, token, eq_root, plan_path, config_path, cluster_path) -> tuple[list[str], str]:
    run_id = f"llmeq12-{token}-{scheduler}"[:64]
    cmd = [
        sys.executable, str(snapshot / "scripts" / "run_evals.py"),
        "--scheduler", scheduler,
        "--project-path", str(args.project_root.resolve()),
        "--num-reps", "1",
        "--preempt-file", str(snapshot / "preempt_lists" / "preempt.lst"),
        "--cluster-config", str(cluster_path),
        "--experiment-config", str(config_path),
        "--run-plan-config", str(plan_path),
        "--results-dir", str(eq_root / scheduler),
        "--timeout-seconds", str(args.timeout_seconds),
        "--run-id", run_id,
        "--workspace-base", str(eq_root.parent / "workspace"),
        "--port-base", str(args.port_base + SCHEDULERS.index(scheduler) * 4096),
    ]
    if scheduler == "fcfs-preempt":
        cmd += ["--non-preempt-price-factor", str(NON_PREEMPT_PRICE_FACTOR)]
    if args.dry_run:
        cmd.append("--dry-run")
    return cmd, run_id


def cleanup_namespace(run_id: str) -> None:
    """Remove leftovers of one isolated run (e.g. after run_evals crashed mid-setup).

    Every name matched here is derived from this campaign's run id, so nothing
    belonging to other runs or the legacy stack can match.
    """
    ns = run_namespace(run_id)
    ps = subprocess.run(["docker", "ps", "-a", "--format", "{{.Names}}\t{{.Label \"com.docker.compose.project\"}}"], capture_output=True, text=True)
    names = [line.split("\t")[0] for line in ps.stdout.splitlines()
             if line.startswith(f"{ns}_") or line.endswith(f"\tlc-{ns}")]
    if names:
        print(f"[llm-eq1_2] removing leftovers of {run_id}: {names}")
        subprocess.run(["docker", "rm", "-f", *names], check=False, capture_output=True)
    nets = subprocess.run(["docker", "network", "ls", "--format", "{{.Name}}"], capture_output=True, text=True).stdout.split()
    stale = [n for n in nets if n == f"lcnet-{ns}" or (n.startswith(f"{ns}_") and n.endswith("_lfc-deploy-net"))]
    if stale:
        subprocess.run(["docker", "network", "rm", *stale], check=False, capture_output=True)


def remove_campaign_images(token: str) -> None:
    """Remove only images tagged with this campaign's token."""
    listing = subprocess.run(["docker", "images", "--format", "{{.Repository}}:{{.Tag}}"], capture_output=True, text=True).stdout.split()
    mine = [ref for ref in listing if ref.startswith((f"lc-llm-app/{token}:", f"lc-llm-exchange/{token}:"))]
    if mine:
        subprocess.run(["docker", "rmi", *mine], check=False, capture_output=True)


def merge_shards(root: Path, shards: list[Path]) -> None:
    """Link every run directory of the shard campaigns into one eq1_2 tree.

    Shards run the same plan with disjoint reps, so run directory names never
    collide; a collision means overlapping shards and is refused.
    """
    eq_root = root / "eq1_2"
    for shard in shards:
        shard = shard.resolve()
        if not (root / "snapshot").exists():
            (root).mkdir(parents=True, exist_ok=True)
            os.symlink(shard / "snapshot", root / "snapshot")
        for sched_dir in sorted(p for p in (shard / "eq1_2").iterdir() if p.is_dir() and p.name in SCHEDULERS):
            dest = eq_root / sched_dir.name
            dest.mkdir(parents=True, exist_ok=True)
            for run in sorted(p for p in sched_dir.iterdir() if p.is_dir() and p.name.startswith(("baseline_", "exp_"))):
                link = dest / run.name
                if link.is_symlink() and link.resolve() == run:
                    continue
                if link.exists() or link.is_symlink():
                    raise SystemExit(f"run {run.name} exists in more than one shard ({link.resolve()} and {run})")
                os.symlink(run, link)
    (root / "merged_shards.json").write_text(json.dumps([str(s.resolve()) for s in shards], indent=2) + "\n")


def plot(snapshot: Path, eq_root: Path, schedulers: list[str], handwritten_root: Path | None) -> None:
    plots = eq_root / "plots"
    plots.mkdir(parents=True, exist_ok=True)
    env = {**os.environ, "PYTHONDONTWRITEBYTECODE": "1"}
    if set(schedulers) == set(SCHEDULERS):
        official = subprocess.run([sys.executable, str(snapshot / "scripts" / "eval" / "genPlot_eq1_2_subscriptionRatio.py"), "--plots-dir", str(plots)], env=env)
        if official.returncode != 0:
            print("[llm-eq1_2] genPlot rejected the results (e.g. a zero baseline); rendering the tolerant variant")
        subprocess.run([sys.executable, str(Path(__file__).with_name("plot_eq1_2_tolerant.py")), "--snapshot", str(snapshot), "--plots-dir", str(plots)], check=True, env=env)
    else:
        print(f"[llm-eq1_2] genPlot needs all of {SCHEDULERS}; skipping the figure for subset {schedulers}")
    if handwritten_root:
        overlay = Path(__file__).with_name("plot_llm_vs_handwritten.py")
        subprocess.run([sys.executable, str(overlay), "--snapshot", str(snapshot), "--llm-root", str(eq_root),
                        "--handwritten-root", str(handwritten_root), "--out", str(plots / "llm_vs_handwritten.csv")], check=True, env=env)


def main() -> None:
    args = parse_args()
    root = args.campaign_root.resolve()
    evals_root = args.evals_root.resolve()
    shared_project = (CLONE_ROOT.parent / "laissezcloud").resolve()
    for protected in (evals_root, shared_project):
        if protected == root or protected in root.parents:
            raise SystemExit(f"--campaign-root must not be inside {protected} (shared, in use)")
    if root == CLONE_ROOT:
        raise SystemExit("--campaign-root must be a dedicated directory, not the clone root")
    schedulers = [s for s in args.schedulers.split(",") if s]
    if unknown := set(schedulers) - set(SCHEDULERS):
        raise SystemExit(f"unknown schedulers: {sorted(unknown)}")
    eq_root = root / "eq1_2"
    snapshot = root / "snapshot" / "laissezcloud-evals"
    token = docker_token(root.name)

    if args.merge_shards:
        merge_shards(root, args.merge_shards)
        plot(root / "snapshot" / "laissezcloud-evals", eq_root, schedulers, args.handwritten_root)
        return
    if args.plot_only:
        plot(snapshot, eq_root, schedulers, args.handwritten_root)
        return
    if not args.dry_run and not args.prepare_only and (not args.model_net or not args.model_endpoint):
        raise SystemExit("--model-net and --model-endpoint (or LLM_MODEL_NET/LLM_MODEL_ENDPOINT) are required")

    root.mkdir(parents=True, exist_ok=True)
    snapshot_evals(evals_root, snapshot)
    plan_path, config_path, cluster_path, plan = build_inputs(args, snapshot, eq_root)
    manifest = {
        "created": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "docker_token": token,
        "evals": json.loads((snapshot / "identity.json").read_text()),
        "project": repo_identity(args.project_root.resolve()),
        "cluster_config": str(cluster_path),
        "schedulers": schedulers,
        "baseline_runs": len(plan["baseline_runs"]),
        "experiment_runs": len(plan["experiment_runs"]),
        "images": {"apps": f"lc-llm-app/{token}:<target>", "exchange": f"lc-llm-exchange/{token}:<scheduler>"},
        "model": {"net": args.model_net, "endpoint": args.model_endpoint, "sha256": os.environ.get("LLM_MODEL_SHA256", "")},
        "agent_args": args.agent_args,
        "app_knobs": {k: os.environ[k] for k in LLM_APP_KNOBS if os.environ.get(k)},
        "dry_run": args.dry_run,
    }
    manifest_name = "campaign_manifest.json" if set(schedulers) == set(SCHEDULERS) else f"campaign_manifest.{'_'.join(schedulers)}.json"
    (root / manifest_name).write_text(json.dumps(manifest, indent=2) + "\n")
    if args.prepare_only:
        print(f"[llm-eq1_2] prepared {eq_root / 'inputs'}; {len(plan['experiment_runs'])} experiment + {len(plan['baseline_runs'])} baseline runs")
        return
    print(f"[llm-eq1_2] {len(plan['experiment_runs'])} experiment + {len(plan['baseline_runs'])} baseline runs x {schedulers}; token={token}")

    procs = []
    for index, scheduler in enumerate(schedulers):
        cmd, run_id = run_evals_cmd(args, snapshot, scheduler, index, token, eq_root, plan_path, config_path, cluster_path)
        if not args.dry_run:
            seed_infer_trace(args, eq_root.parent / "workspace", run_id, plan)
        log_path = eq_root / f"{scheduler}.run_evals.log"
        log_path.parent.mkdir(parents=True, exist_ok=True)
        print(f"[llm-eq1_2] {scheduler}: {' '.join(cmd)}\n            log: {log_path}")
        log = log_path.open("w")
        proc = subprocess.Popen(cmd, cwd=str(args.project_root.resolve()), env=campaign_env(args, token, eq_root, scheduler, run_id), stdout=log, stderr=subprocess.STDOUT)
        procs.append((scheduler, run_id, proc, log))
        if args.serial:
            proc.wait()
    failed = []
    for scheduler, run_id, proc, log in procs:
        if proc.wait() != 0:
            failed.append(scheduler)
        log.close()
        if not args.dry_run:
            cleanup_namespace(run_id)
    if not args.dry_run and not args.keep_images:
        remove_campaign_images(token)
    if failed:
        raise SystemExit(f"run_evals.py failed for {failed}; see {eq_root}/<scheduler>.run_evals.log")
    if not args.dry_run:
        plot(snapshot, eq_root, schedulers, args.handwritten_root)


if __name__ == "__main__":
    main()
