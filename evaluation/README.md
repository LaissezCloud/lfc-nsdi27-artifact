# LaissezCloud evaluation source

The code that the evaluation needs besides the system in `laissezcloud/`.
Build it with `./lc build` from the repository root.

| path | component |
|---|---|
| `apps/fcfs-scheduler/` | FCFS baseline; with a preempt list (`PREEMPT_FILE`: priority tenants and `victim:` patterns of preemptible tenants) and `NON_PREEMPT_PRICE_FACTOR` it is the FCFS-P baseline |
| `apps/cloud-madcim/` | operator agent: sells idle capacity at a floor rent (`MADCIM_FLOOR_RATE`, default 0.5 per H100-tick, scaled by GPU type), optional power-based pricing (`MADCIM_POWER_*`); uses `laissezcloud/inframap/` |
| `apps/client-econagent/` | reconfiguration-cost pricing (`pricing/`), tenant simulators (`autoscaling-fwks/fsms/`: `batchslo_fsm.go`, `fttrain_fsm.go`, `llminfer_fsm.go`) and their binaries `cmd/{batch,train,infer}-app`, which embed the EconAgent of `laissezcloud/econadapter/`; `scripts/run_agents.py` starts tenants |
| `apps/finance-dashboard/` | run ledger UI (not needed for results) |
| `deploy/compose.yaml`, `Makefile` | per-unit stack: dashboard, OpenTelemetry collector, Jaeger, Prometheus, market (`exchange_app`), cloud-madcim (LaissezCloud only) |

An inference tenant bids its remaining budget per unit of remaining work, but at most at the rate that spreads its
initial budget evenly over the run.
