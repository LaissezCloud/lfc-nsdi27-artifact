#!/usr/bin/env python3
"""Create the portable manifest consumed by the finance dashboard."""
import hashlib, json, os, sys
from datetime import datetime, timezone
from pathlib import Path

out = Path(sys.argv[1] if len(sys.argv) > 1 else os.environ.get("LC_OUTPUT_DIR", "../output"))
rid = sys.argv[2] if len(sys.argv) > 2 else os.environ.get("LC_RUN_ID")
if not rid:
    rid = datetime.now(timezone.utc).strftime("run-%Y%m%dT%H%M%SZ")
out.mkdir(parents=True, exist_ok=True)
cluster = os.environ.get("LC_CLUSTER_JSON", "../cluster.json")
try: fingerprint = hashlib.sha256(Path(cluster).read_bytes()).hexdigest()
except OSError: fingerprint = None
manifest = {
    "run_id": rid, "started_at": datetime.now(timezone.utc).isoformat(),
    "scheduler": os.environ.get("SCHEDULER", "lfc"),
    "cluster_config": cluster, "cluster_fingerprint": fingerprint,
    "policy_versions": {},
    "launch_parameters": {k:v for k,v in os.environ.items() if k.startswith(("LC_", "MADCIM_", "LFC_")) and k != "LC_LEDGER_PATH"},
}
(out / "run-manifest.json").write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n")
print(rid)
