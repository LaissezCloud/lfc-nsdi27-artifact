"""Seed derivation shared by the run-plan generators.

stable_seed of the harness's Slurm tooling (scripts/slurm/lcslurm/common.py, not
shipped). It must match run_evals.stable_seed so seeds are reproducible across paths.
"""
import hashlib


def stable_seed(*parts) -> int:
    """Must match run_evals.py stable_seed so seeds are reproducible across paths."""
    h = hashlib.sha256()
    for part in parts:
        h.update(str(part).encode("utf-8"))
        h.update(b"\0")
    return int.from_bytes(h.digest()[:8], "big") & 0x7FFFFFFF
