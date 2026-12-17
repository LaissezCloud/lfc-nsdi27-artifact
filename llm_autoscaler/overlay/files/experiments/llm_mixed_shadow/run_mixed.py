#!/usr/bin/env python3
"""One LFC scenario, run twice: LLM-controlled infer vs the imperative infer.

Both runs are the same colocated scenario on the same cluster with the same
seeds (batch and train always use their own handwritten autoscalers):

  llm       batch-app + train-app + llm-infer-app
            infer is driven by the LLM agent, while the workload's own
            (imperative) autoscaler runs as a shadow: its grow/shrink requests
            are recorded and never executed (LLM_SHADOW_IMPERATIVE=1).
  imperative batch-app + train-app + infer-app
            the stock infer app; no model server, no agent.

Everything else is shared with the eq1_2 harness (isolation, image tags,
cleanup). OTel spans from every container are written by the collector to
<run>/traces.jsonl.
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import subprocess
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
CLONE_ROOT = HERE.parents[1]
sys.path.insert(0, str(HERE.parent / "llm_eq1_2"))
import run_llm_eq1_2 as eq  # noqa: E402  (shared campaign plumbing)

# eq1_2 rep 1 seeds, so these workloads match the sweep and the handwritten runs.
SEEDS = {"batch-app": 358957225, "infer-app": 167300460, "train-app": 245182868}
VARIANTS = {
    "llm": {"batch-app": 1, "train-app": 1, "llm-infer-app": 1},
    "imperative": {"batch-app": 1, "train-app": 1, "infer-app": 1},
}


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--campaign-root", required=True, type=Path)
    p.add_argument("--evals-root", type=Path, default=eq.DEFAULT_EVALS_ROOT)
    p.add_argument("--project-root", type=Path, default=CLONE_ROOT)
    p.add_argument("--cluster-config", type=Path, default=None, help="default: the snapshot's cluster.micro.json")
    p.add_argument("--scheduler", default="lfc", choices=eq.SCHEDULERS)
    p.add_argument("--variants", default="llm,imperative")
    p.add_argument("--timeout-seconds", type=int, default=1800)
    p.add_argument("--port-base", type=int, default=52000)
    p.add_argument("--model-net", default=os.environ.get("LLM_MODEL_NET", ""))
    p.add_argument("--model-endpoint", default=os.environ.get("LLM_MODEL_ENDPOINT", ""))
    p.add_argument("--agent-args", default=os.environ.get("LLM_AGENT_ARGS", "-decision-timeout 6s -log-windows -log-thinking -thinking adaptive -thinking-budget 3072 -thinking-timeout 45s"))
    p.add_argument("--infer-trace", type=Path, default=None)
    p.add_argument("--sim-tick", default=os.environ.get("LFC_SIM_TICK", "1s"),
                   help="wall-clock length of one simulator tick, for every app in both variants")
    p.add_argument("--no-shadow", action="store_true",
                   help="llm variant without the shadowed imperative policy (plain external-policy infer app)")
    p.add_argument("--dry-run", action="store_true")
    return p.parse_args()


def write_plan(inputs: Path, variant: str) -> tuple[Path, Path]:
    mapping = VARIANTS[variant]
    seeds = {app: SEEDS[app.replace("llm-", "")] for app in mapping}
    run = {
        "name": f"mixed_{variant}_run_001",
        "mapping": mapping,
        "seed_bases": seeds,
        "metadata": {"run_kind": "experiment", "variant": variant, "mapping": mapping, "rep_run": 1,
                     "ratio_label": "1.0", "ratio_group": 1, "autoscaler": "llm-otel" if variant == "llm" else "handwritten"},
    }
    plan_path = inputs / f"{variant}_run_plan.json"
    config_path = inputs / f"{variant}_experiment_config.json"
    plan_path.write_text(json.dumps({"plan_metadata": {"variant": variant}, "baseline_runs": [], "experiment_runs": [run]}, indent=2) + "\n")
    config_path.write_text(json.dumps({app: str(count) for app, count in mapping.items()}, indent=2) + "\n")
    return plan_path, config_path


def main() -> None:
    args = parse_args()
    root = args.campaign_root.resolve()
    evals_root = args.evals_root.resolve()
    for protected in (evals_root, (CLONE_ROOT.parent / "laissezcloud").resolve()):
        if protected == root or protected in root.parents:
            raise SystemExit(f"--campaign-root must not be inside {protected}")
    variants = [v for v in args.variants.split(",") if v]
    if unknown := set(variants) - set(VARIANTS):
        raise SystemExit(f"unknown variants: {sorted(unknown)}")
    if "llm" in variants and not args.dry_run and not (args.model_net and args.model_endpoint):
        raise SystemExit("the llm variant needs --model-net and --model-endpoint")

    root.mkdir(parents=True, exist_ok=True)
    snapshot = eq.snapshot_evals(evals_root, root / "snapshot" / "laissezcloud-evals")
    cluster = (args.cluster_config or snapshot / "cluster_configs" / "cluster.micro.json").resolve()
    inputs = root / "inputs"
    inputs.mkdir(parents=True, exist_ok=True)
    token = eq.docker_token(root.name)
    workspace = root / "workspace"
    results: dict[str, dict] = {}

    for variant in variants:
        plan_path, config_path = write_plan(inputs, variant)
        run_id = f"mixed-{token}-{variant}"[:64]
        out_dir = root / variant
        env = {**os.environ,
               "PYTHONDONTWRITEBYTECODE": "1",
               "LC_ECONAGENT_IMAGE_PREFIX": f"lc-llm-app/{token}",
               "LC_EXCHANGE_IMAGE": f"lc-llm-exchange/{token}:{args.scheduler if args.scheduler != 'fcfs-preempt' else 'fcfs'}",
               "LC_WORKSPACE_BASE": str(workspace),
               "LC_DASHBOARD_NAME": f"{eq.run_namespace(run_id)}_finance_dashboard",
               # every span to <run>/traces.jsonl
               "LC_COLLECTOR_CONFIG": str(HERE / "collector.traces.yaml"),
               "LLM_DECISIONS_DIR": str(out_dir / "decisions"),
               # Both variants run on the same clock: run_agents.py forwards
               # LFC_SIM_TICK to every app, handwritten ones included, so the
               # LLM's infer app never runs faster or slower than its
               # competitors or than the imperative run it is compared with.
               "LFC_SIM_TICK": args.sim_tick,
               "LLM_AGENT_ARGS": args.agent_args}
        if variant == "llm":
            env.update({"LLM_MODEL_NET": args.model_net, "LLM_MODEL_ENDPOINT": args.model_endpoint})
            if args.no_shadow:
                env.pop("LLM_SHADOW_IMPERATIVE", None)
            else:
                env["LLM_SHADOW_IMPERATIVE"] = "true"
        else:
            for key in ("LLM_MODEL_NET", "LLM_MODEL_ENDPOINT", "LLM_SHADOW_IMPERATIVE"):
                env.pop(key, None)

        # The collector runs as its own uid inside the container; make sure it
        # can write traces.jsonl into this run's workspace output directory.
        ws_out = workspace / "lc-ws" / run_id / "output"
        if not args.dry_run:
            ws_out.mkdir(parents=True, exist_ok=True)
            os.chmod(ws_out, 0o777)
            # Both variants run an infer app (llm-infer-app or infer-app); seed the
            # cached Azure trace either way, since the upstream URL is blocked.
            eq.seed_infer_trace(args, workspace, run_id, {"baseline_runs": [], "experiment_runs": [{"mapping": {"llm-infer-app": 1}}]})
        cmd = [sys.executable, str(snapshot / "scripts" / "run_evals.py"),
               "--scheduler", args.scheduler, "--project-path", str(args.project_root.resolve()),
               "--num-reps", "1", "--preempt-file", str(snapshot / "preempt_lists" / "preempt.lst"),
               "--cluster-config", str(cluster), "--experiment-config", str(config_path),
               "--run-plan-config", str(plan_path), "--results-dir", str(out_dir),
               "--timeout-seconds", str(args.timeout_seconds), "--run-id", run_id,
               "--workspace-base", str(workspace), "--port-base", str(args.port_base + 4096 * variants.index(variant))]
        if args.scheduler == "fcfs-preempt":
            cmd += ["--non-preempt-price-factor", str(eq.NON_PREEMPT_PRICE_FACTOR)]
        if args.dry_run:
            cmd.append("--dry-run")
        log_path = root / f"{variant}.run_evals.log"
        print(f"[mixed] {variant}: {' '.join(cmd)}\n        log: {log_path}", flush=True)
        with log_path.open("w") as log:
            rc = subprocess.run(cmd, cwd=str(args.project_root.resolve()), env=env, stdout=log, stderr=subprocess.STDOUT).returncode
        if not args.dry_run:
            collect(variant, out_dir, ws_out, workspace / "lc-ws" / run_id / "client-state")
            eq.cleanup_namespace(run_id)
        results[variant] = {"run_id": run_id, "returncode": rc, "results_dir": str(out_dir)}
        if rc != 0:
            print(f"[mixed] {variant} run_evals exited {rc}; see {log_path}", flush=True)

    (root / "mixed_manifest.json").write_text(json.dumps(
        {"created": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "scheduler": args.scheduler, "cluster_config": str(cluster),
         "seeds": SEEDS, "variants": {v: VARIANTS[v] for v in variants}, "agent_args": args.agent_args,
         "sim_tick": args.sim_tick, "shadow": not args.no_shadow,
         "project": eq.repo_identity(args.project_root.resolve()), "evals": json.loads((snapshot / "identity.json").read_text()),
         "runs": results}, indent=2) + "\n")
    print("\n[mixed] artifacts:")
    for variant in variants:
        base = root / variant
        print(f"  {variant}: {base}")
        for label, path in (("traces", base / "traces.jsonl"), ("stats", next(iter(base.glob('*/stats.csv')), None)),
                            ("decisions", base / "decisions"), ("shadow intents", next(iter(base.glob('shadow-intents-*.jsonl')), None))):
            if path and Path(path).exists():
                print(f"      {label:15s} {path}")
    print(f"  manifest: {root / 'mixed_manifest.json'}")
    # [artifact] a failed run makes the script fail (the run's version exited 0)
    if any(r["returncode"] != 0 for r in results.values()):
        sys.exit(1)


def collect(variant: str, out_dir: Path, ws_out: Path, client_state: Path) -> None:
    """Copy this run's traces and shadow intents next to its results."""
    out_dir.mkdir(parents=True, exist_ok=True)
    for name in ("traces.jsonl", "holding_spans.json"):
        src = ws_out / name
        if src.exists():
            shutil.copy2(src, out_dir / name)
    for src in client_state.glob("shadow-intents-*.jsonl"):
        shutil.copy2(src, out_dir / src.name)


if __name__ == "__main__":
    main()
