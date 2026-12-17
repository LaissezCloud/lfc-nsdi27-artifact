#!/usr/bin/env python3
import json, os, sys, sqlite3
from datetime import datetime, timezone
from pathlib import Path
p=Path(sys.argv[1] if len(sys.argv)>1 else os.environ.get("LC_OUTPUT_DIR","../output"))/"run-manifest.json"
if p.exists():
    data=json.loads(p.read_text()); data["ended_at"]=datetime.now(timezone.utc).isoformat(); p.write_text(json.dumps(data,indent=2,sort_keys=True)+"\n")
    db=p.parent/"run-ledger.sqlite3"
    if db.exists():
        with sqlite3.connect(db) as c: c.execute("UPDATE runs SET ended_at=? WHERE run_id=?", (data["ended_at"], data.get("run_id"))); c.commit()
