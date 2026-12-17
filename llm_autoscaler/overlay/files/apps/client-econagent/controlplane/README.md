# Client economic-agent control-plane contract

This package is the stable v1 boundary for autoscaler experiments. It does not
replace the existing FSM implementations yet; adapters will wrap those FSMs in
follow-up work.

Important invariants:

- `Autoscaler.Decide` and `ValuationPolicy.Quote` are replayable and perform no
  I/O.
- autoscalers return absolute desired allocations;
- scaling and valuation are independent candidate components;
- every physical resource operation is idempotent;
- submitted or market-matched capacity is not ready until the provider reports
  it ready;
- workload-specific drain/checkpoint behavior lives behind `WorkloadAdapter`;
- simulated inventory, a Slurm pilot allocation, and Slurm jobs implement
  `ResourceProvider` without changing policy code.

The corresponding experiment contracts live in the sibling
`laissezcloud-evals/contracts/` tree.
