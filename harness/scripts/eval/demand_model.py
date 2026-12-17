#!/usr/bin/env python3
"""demand_model.py — principled cluster demand/supply ratio for LaissezCloud.

Capacity is measured in
H100-equivalent throughput, but throughput is APP-SPECIFIC: an A100 delivers
0.6 of an H100 to the batch (Parabricks) workload, 0.45 to training (MLPerf),
and ~0.40 to inference (published vLLM Llama-3.1-8B; AIConfigurator DB pending).
So each app sees its own supply

    S_app = sum over cluster nodes of tput_app(type)

Solo time INCLUDES the app's cold start C (checkpoint-restart / model load),
which the emulator charges before a newly acquired node is productive:

    batch : solo = C_b + W/tput_H100      deadline D = slack * solo
            d = min(max_nodes, W / (D - C_b))       (sustained rate to finish by D)
    train : solo = C_t + E/tput_H100      window  Wn = slack * solo   (per epoch)
            d = min(max_nodes, E / (Wn - C_t))
    infer : d = rate*ISL/tput_prefill + rate*OSL/tput_decode  (Dynamo SLA planner)

The cluster oversubscription ratio is the total fraction of capacity demanded:

    ratio = sum over app instances of d_app / S_app

Subcommands:
  supply  --cluster <c> [--app batch|train|infer]
  ratio   --cluster <c> [--batch N --infer N --train N] [--slack s] [knob overrides]
  solve   --cluster <c> --target 1.5 --vary slack|batch-count|train-count|infer-count
  env     --cluster <c> [--slack s] [knob overrides]   -> `export K=V` lines: every
          demand / budget / horizon / market knob a run needs (eval it in a runner)
  budgets --cluster <c> [--slack s]                    -> the comparable-budget rule
"""
from __future__ import annotations

import argparse
import json
import math
from pathlib import Path

# Per-app node throughput relative to H100.
TPUT = {
    "batch": {"H100": 1.0, "A100": 0.6, "L4": 0.25, "A10": 0.25},
    "train": {"H100": 1.0, "A100": 0.45, "V100": 0.2},
    # infer A100/H100 = 0.40 (range 0.36-0.44) from published vLLM Llama-3.1-8B
    # measurements (Microsoft/Azure across-GPU study); NOT yet from the
    # AIConfigurator Parquet DB, which was not fetchable over the web.
    "infer": {"H100": 1.0, "A100": 0.40},
}

# Cold-start / reconfiguration cost in ticks (1 tick = 6 s): batch 8 min
# (Can't Be Late, Parabricks 4-12), train 2.5 min (Universal Checkpointing),
# infer 60 s (ServerlessLLM). Must match the FSMs' Cold_start_time().
COLD_START = {"batch": 80.0, "train": 25.0, "infer": 10.0}

SLACK = 1.5          # deadline / window = slack x solo time (paper: satisfiable alone)
TRACE_NATIVE_RATE = 21.0  # req/s of the Azure code trace (200 s windows)
DEFAULTS = {
    "batch_work": 400.0,   # W (≈ one genome at 6 s/tick; the 80-tick cold start is ~17% of the job)
    "batch_max_nodes": 2,
    "train_work": 40.0,    # E per epoch
    "train_max_nodes": 2,
    # inference planner inputs (Azure code trace, 200 s window, scaled to cluster)
    "infer_rate": TRACE_NATIVE_RATE,  # req/s
    "infer_isl": 2560.0,   # prompt tokens / request
    "infer_osl": 23.0,     # generated tokens / request
    # per-GPU H100 throughput, tokens/s, Llama-3.1-8B FP16 vLLM TP1 (published
    # Microsoft/Azure measurements). Prefill ~22.3k tok/s is a fair TTFT<=300 ms
    # rate (2,560-token prompt ~ 0.115 s). CAVEAT: the decode figure is an
    # unconstrained aggregate, so the true ITL<=10 ms rate is lower -- to be
    # replaced by AIConfigurator DB / Dynamo profile_sla values.
    "infer_tput_prefill": 22269.0,
    "infer_tput_decode": 6067.0,
    # The infer FSM has no footprint cap (it grows while required > committed),
    # so the cap here is the cluster size.
    "infer_max_nodes": 4,
}


# ---- Money model --------------------------------------------------------------
# The market charges a holder the best outstanding bid on each held node EVERY
# TICK, so bids are per-tick rates and budgets are money-per-node-tick x ticks.
# LIST_RATE is TODAY'S on-demand price of an H100 per tick -- cluster.json's
# `price` (cluster.micro_v2: H100 1.43, A100 0.86). FCFS sells at exactly that
# fixed price (on-demand today), FCFS-P sells at it with preemption (spot
# today), and both reject any bid below it. LFC's operator (cloud-madcim) opens
# below list (1.0) and floors at FLOOR_RATE (0.5) because tenants bid the price
# up themselves. Tenants derive the value of hardware from the budget they were
# given for their task (v = B_rem / W_rem, fsms/ratebid.go), and the comparable
# budget follows the paper: 1.3 x the solo cost of the task at today's
# on-demand list -- which is also what makes every tenant's bid clear the FCFS
# price. Budget is the free variable eq2_2 sweeps for the measured batch tenant;
# the control tenants always get the rule's value.
LIST_RATE = 1.43          # today's on-demand list per H100-tick; budgets are anchored on it
# Spot is the same hardware at a published discount, preemptible. AWS and Azure
# advertise "up to 90%" off on-demand and GCP a fixed 60-91%, so the posted spot price
# sits in 0.10-0.40 x list; 0.35 (a conservative 65% discount) is the value every arm
# uses, and it is exactly cloud-madcim's standing reserve (0.5 = 0.35 x 1.43), so no
# operator code has to change. Three contracts, one published number:
#   FCFS   = on-demand: posts LIST_RATE.
#   FCFS-P = spot: the priority (preemptor) tenant pays LIST_RATE, everyone else pays
#            SPOT_DISCOUNT x list and can be preempted (scheduler PriceForCaller /
#            --non-preempt-price-factor; priority set by preempt_lists/preempt.lst).
#   LFC    = reserve at the spot price, no preemption, price floats up with demand.
SPOT_DISCOUNT = 0.35
FLOOR_RATE = round(LIST_RATE * SPOT_DISCOUNT, 2)   # 0.5: LFC's reserve == today's spot price
BUDGET_MULT = 1.3
TRAIN_EPOCHS = 20         # fttrain_fsm epochsTotal: the cold start is amortised over these
HORIZON_MARGIN = 30       # ticks the control tenants outlive the batch deadline
EA_TICK = "1s"            # EA loop period = 10 FSM ticks of market latency (Go default 3s = 30)
SPOT_BID_FRAC = SPOT_DISCOUNT  # eq2_2's spot tenant buys at the published spot discount
SPOT_SELL_MARGIN = 1.0         # ... and sells at this multiple of its own limit
BATCH_BUDGET_SWEEP = (0.5, 0.75, 1.0, 1.3, 1.6, 2.0, 3.0)   # x list solo cost (eq2_2 x-axis)


def posted_price_ceiling() -> float:
    """Highest posted price at which tenants still transact: their first-node bid is
    budget / solo-horizon = BUDGET_MULT x LIST_RATE (batch 892/480, train 76.7/40 x
    725/750), and FCFS refuses any bid below the posted price. A price-sensitivity
    sweep must stay under this or the arm sells nothing at all."""
    return BUDGET_MULT * LIST_RATE


def check_list_rate(cluster: Path) -> None:
    """Every arm posts today's on-demand list; spot is applied per caller by the
    scheduler (--non-preempt-price-factor), not by a second cluster file."""
    prices = {n["type"]: float(n.get("price", 0)) for n in json.loads(Path(cluster).read_text())}
    h100 = prices.get("H100", 0.0)
    if abs(h100 - LIST_RATE) > 1e-9:
        raise SystemExit(f"{cluster} prices H100 at {h100}, not the on-demand list {LIST_RATE} that the "
                         "budgets are anchored on. For a price-sensitivity sweep pass the swept cluster "
                         f"explicitly and keep it under the ceiling {posted_price_ceiling():.2f}.")


def batch_solo_ticks(k: dict) -> float:
    """Ticks to finish W alone on one H100, including the cold start."""
    return COLD_START["batch"] + k["batch_work"] / TPUT["batch"]["H100"]


def batch_budget(k: dict, mult: float = BUDGET_MULT) -> float:
    """mult x the list-rate cost of finishing W alone on one H100 (1.3x = comparable)."""
    return mult * LIST_RATE * batch_solo_ticks(k)


def train_budget_per_epoch(k: dict) -> float:
    """1.3 x an epoch alone on one H100 at list, the cold start amortised over the run."""
    return BUDGET_MULT * LIST_RATE * (k["train_work"] / TPUT["train"]["H100"] + COLD_START["train"] / TRAIN_EPOCHS)


def horizon_ticks(k: dict, slack: float) -> int:
    """Run horizon for the control tenants: the batch deadline plus a margin."""
    return round(batch_deadline(k, slack)) + HORIZON_MARGIN


def infer_replicas(k: dict, slack: float) -> int:
    """Whole H100 replicas the trace's required throughput needs (nodes are indivisible)."""
    return max(1, math.ceil(d_infer(k, slack) - 1e-9))


def infer_budget(k: dict, slack: float) -> float:
    """1.3 x the replicas the trace needs, held for the whole horizon, at list."""
    return BUDGET_MULT * LIST_RATE * infer_replicas(k, slack) * horizon_ticks(k, slack)


PROFILES = Path(__file__).resolve().parents[2] / "experiment_configs" / "infer_profiles.json"


def _blend_tok_s(g: dict, isl: float, osl: float) -> float:
    """Planner-consistent effective tok/s for the trace mix: harmonic blend of
    prefill and decode throughput, (ISL+OSL) / (ISL/tp + OSL/td)."""
    return (isl + osl) / (isl / g["prefill_tok_s"] + osl / g["decode_tok_s"])


def load_infer_profiles() -> dict | None:
    """Override infer TPUT ratios and DEFAULTS from infer_profiles.json (the
    single source of truth for the four per-GPU numbers). Returns the profile
    or None if the file is absent."""
    if not PROFILES.is_file():
        return None
    p = json.loads(PROFILES.read_text())
    isl, osl = p["trace"]["isl_tokens"], p["trace"]["osl_tokens"]
    h = p["gpus"]["H100"]
    DEFAULTS["infer_tput_prefill"] = float(h["prefill_tok_s"])
    DEFAULTS["infer_tput_decode"] = float(h["decode_tok_s"])
    DEFAULTS["infer_isl"], DEFAULTS["infer_osl"] = float(isl), float(osl)
    DEFAULTS["infer_rate"] = float(p["trace"]["rate_req_s"])
    base = _blend_tok_s(h, isl, osl)
    for gpu, g in p["gpus"].items():
        TPUT["infer"][gpu] = round(_blend_tok_s(g, isl, osl) / base, 4)
    return p


def infer_units_per_tick(p: dict, gpu: str) -> float:
    """FSM tput map value: effective tok/s x tick_seconds / work_unit_tokens."""
    isl, osl = p["trace"]["isl_tokens"], p["trace"]["osl_tokens"]
    return _blend_tok_s(p["gpus"][gpu], isl, osl) * p["tick_seconds"] / p["work_unit_tokens"]


_PROFILE = load_infer_profiles()


def supply(cluster: Path, app: str) -> float:
    nodes = json.loads(Path(cluster).read_text())
    m = TPUT[app]
    tot = 0.0
    for n in nodes:
        t = n["type"]
        if t not in m:
            raise SystemExit(f"no {app} tput for node type {t!r}; extend TPUT")
        tot += m[t]
    return tot


def batch_deadline(k: dict, slack: float) -> float:
    return slack * (COLD_START["batch"] + k["batch_work"] / TPUT["batch"]["H100"])


def train_window(k: dict, slack: float) -> float:
    return slack * (COLD_START["train"] + k["train_work"] / TPUT["train"]["H100"])


def d_batch(k: dict, slack: float) -> float:
    D = batch_deadline(k, slack)
    return min(k["batch_max_nodes"], k["batch_work"] / max(D - COLD_START["batch"], 1e-9))


def d_train(k: dict, slack: float) -> float:
    Wn = train_window(k, slack)
    return min(k["train_max_nodes"], k["train_work"] / max(Wn - COLD_START["train"], 1e-9))


def d_infer(k: dict, slack: float) -> float:
    prefill = k["infer_rate"] * k["infer_isl"] / k["infer_tput_prefill"]
    decode = k["infer_rate"] * k["infer_osl"] / k["infer_tput_decode"]
    return min(k["infer_max_nodes"], prefill + decode)


D_FUNC = {"batch": d_batch, "train": d_train, "infer": d_infer}


def ratio(cluster: Path, counts: dict, k: dict, slack: float, verbose: bool = True) -> float:
    total = 0.0
    for app, n in counts.items():
        if n <= 0:
            continue
        S = supply(cluster, app)
        d = D_FUNC[app](k, slack)
        frac = n * d / S
        total += frac
        if verbose:
            print(f"  {app:6}: x{n}  d={d:.3f} H100-eq  S_app={S:.2f}  fraction={frac:.4f}")
    if verbose:
        print(f"RATIO (sum of demanded fractions) = {total:.4f}   [slack={slack:g}]")
    return total


def env_dict(k: dict, slack: float) -> dict:
    """Every knob a run needs to realise this demand + money model, as the env
    the app FSMs read. Runners eval `env` output or
    merge this dict so no experiment script carries its own copy of a number."""
    env = {
        "BATCH_APP_WORK_TOTAL": f"{k['batch_work']:g}",
        "BATCH_APP_DEADLINE": str(round(batch_deadline(k, slack))),
        "BATCH_APP_MAX_NODES": str(k["batch_max_nodes"]),
        "BATCH_APP_BUDGET": f"{batch_budget(k):.0f}",
        "TRAIN_APP_WORK_PER_EPOCH": f"{k['train_work']:g}",
        "TRAIN_APP_SLO_WINDOW_TICKS": str(round(train_window(k, slack))),
        "TRAIN_APP_MAX_NODES": str(k["train_max_nodes"]),
        "TRAIN_APP_BUDGET": f"{train_budget_per_epoch(k):.1f}",
        "TRAIN_APP_MAX_TICKS": str(horizon_ticks(k, slack)),
        # demand is trace-driven in the FSM (floor of one replica); the request
        # rate is scaled to the cluster via RATE_SCALE relative to the trace's
        # native ~21 req/s (Lever B; Lever A leaves it at 1.0).
        "INFER_APP_MIN_NODES": "1",
        "INFER_APP_RATE_SCALE": f"{k['infer_rate'] / TRACE_NATIVE_RATE:.4f}",
        "INFER_APP_TRACE_SEC_PER_TICK": "6",
        "INFER_APP_BUDGET": f"{infer_budget(k, slack):.0f}",
        "INFER_APP_MAX_TICKS": str(horizon_ticks(k, slack)),
        # market latency and the spot service class (cmd/batch-app selectPricing)
        "LFC_EA_TICK": EA_TICK,
        "BATCH_APP_SPOT_BID_FRAC": f"{SPOT_BID_FRAC:g}",
        "BATCH_APP_SPOT_SELL_MARGIN": f"{SPOT_SELL_MARGIN:g}",
    }
    if _PROFILE:
        # FSM per-GPU throughput in work-units/tick, derived from the cached
        # profile so the emulator and the demand model use the same numbers.
        env["INFER_APP_TPUT_H100"] = f"{infer_units_per_tick(_PROFILE, 'H100'):.2f}"
        env["INFER_APP_TPUT_A100"] = f"{infer_units_per_tick(_PROFILE, 'A100'):.2f}"
    return env


def env_block(k: dict, slack: float, export: bool = False) -> str:
    pre = "export " if export else ""
    return "\n".join(f"{pre}{key}={val}" for key, val in env_dict(k, slack).items())


def budgets_report(k: dict, slack: float) -> str:
    solo = batch_solo_ticks(k)
    return "\n".join([
        f"on-demand list {LIST_RATE:g}/H100-tick (budget anchor) | spot {FLOOR_RATE:g} "
        f"({SPOT_DISCOUNT:g}x list) = FCFS-P's non-priority price AND LFC's reserve | "
        f"posted-price ceiling {posted_price_ceiling():.2f} (tenants' sustainable rate)",
        f"batch alone = {solo:g} ticks on one H100",
        f"  batch : comparable budget {batch_budget(k):.0f} = {BUDGET_MULT:g} x list solo cost {LIST_RATE * solo:.0f}"
        f"  (floor-rent solo cost {FLOOR_RATE * solo:.0f})",
        "          eq2_2 sweep: " + " ".join(f"{m:g}x={batch_budget(k, m):.0f}" for m in BATCH_BUDGET_SWEEP),
        f"  train : {train_budget_per_epoch(k):.1f} per epoch (window {round(train_window(k, slack))} ticks, "
        f"{TRAIN_EPOCHS} epochs, horizon {horizon_ticks(k, slack)})",
        f"  infer : {infer_budget(k, slack):.0f} over the {horizon_ticks(k, slack)}-tick horizon "
        f"({infer_replicas(k, slack)} replica(s) for d_infer={d_infer(k, slack):.3f} H100-eq)",
    ])


def add_common(p):
    p.add_argument("--cluster", required=True)
    p.add_argument("--batch", type=int, default=1)
    p.add_argument("--infer", type=int, default=1)
    p.add_argument("--train", type=int, default=1)
    p.add_argument("--slack", type=float, default=SLACK)
    for name in DEFAULTS:
        p.add_argument("--" + name.replace("_", "-"), dest=name, type=float)


def knobs(a) -> dict:
    k = dict(DEFAULTS)
    for name in DEFAULTS:
        v = getattr(a, name, None)
        if v is not None:
            k[name] = v
    for n in ("batch_max_nodes", "train_max_nodes", "infer_max_nodes"):
        k[n] = int(k[n])
    return k


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    ps = sub.add_parser("supply"); ps.add_argument("--cluster", required=True)
    ps.add_argument("--app", default=None, choices=list(TPUT))
    pr = sub.add_parser("ratio"); add_common(pr)
    pv = sub.add_parser("solve"); add_common(pv)
    pv.add_argument("--target", type=float, required=True)
    pv.add_argument("--vary", default="slack", choices=["slack", "batch-count", "train-count", "infer-count"])
    pe = sub.add_parser("env"); add_common(pe)
    pb = sub.add_parser("budgets"); add_common(pb)
    a = ap.parse_args()
    cluster = Path(a.cluster)

    if a.cmd == "supply":
        for app in ([a.app] if a.app else list(TPUT)):
            print(f"{app:6}: S = {supply(cluster, app):.3f} H100-eq")
        return

    counts = {"batch": a.batch, "infer": a.infer, "train": a.train}
    k = knobs(a)
    if a.cmd == "env":
        check_list_rate(cluster)
        print(env_block(k, a.slack, export=True))
        return
    if a.cmd == "budgets":
        check_list_rate(cluster)
        print(budgets_report(k, a.slack))
        return
    if a.cmd == "ratio":
        ratio(cluster, counts, k, a.slack)
        print("\n# env block:\n" + env_block(k, a.slack))
        return

    if a.vary == "slack":
        # ratio is monotone decreasing in slack (batch/train only); bisect. Slack
        # below 1.0 would mean a deadline shorter than solo time -- refused.
        lo, hi = 1.0, 20.0
        if ratio(cluster, counts, k, lo, verbose=False) < a.target:
            raise SystemExit(f"infeasible at slack>=1.0: max ratio {ratio(cluster, counts, k, lo, False):.3f} < target {a.target} (add instances instead)")
        for _ in range(60):
            mid = (lo + hi) / 2
            if ratio(cluster, counts, k, mid, verbose=False) > a.target:
                lo = mid
            else:
                hi = mid
        slack = (lo + hi) / 2
        print(f"# solved slack = {slack:.4f} for target {a.target}")
        ratio(cluster, counts, k, slack)
        print("\n# env block:\n" + env_block(k, slack))
        return

    app = a.vary.split("-")[0]
    others = sum(counts[o] * D_FUNC[o](k, a.slack) / supply(cluster, o) for o in counts if o != app)
    per = D_FUNC[app](k, a.slack) / supply(cluster, app)
    need = a.target - others
    if need <= 0:
        raise SystemExit(f"infeasible: other apps already demand fraction {others:.3f} >= target {a.target}")
    n = need / per
    counts[app] = max(1, round(n))
    print(f"# solved {app} count ≈ {n:.2f} -> {counts[app]} for target {a.target} (achieved below)")
    ratio(cluster, counts, k, a.slack)
    print("\n# env block:\n" + env_block(k, a.slack))


if __name__ == "__main__":
    main()
