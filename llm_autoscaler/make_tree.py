#!/usr/bin/env python3
"""Build the source tree of the LLM-autoscaler runs from laissezcloud/ + evaluation/ + overlay/.

  python3 llm_autoscaler/make_tree.py DEST

Copies laissezcloud/ and evaluation/ to DEST in the layout of the runs' tree
(laissezcloud/econadapter/ as apps/client-econagent/ea/, laissezcloud/inframap/ as
apps/cloud-madcim/madcim/, without their own go.mod and go.sum), removes the files in
overlay/DELETED.txt, copies overlay/files/ over it (also the runs' go.work and the
go.mod files of the runs' modules), and checks every file against overlay/TREE.sha256 and
overlay/HTTP.sha256.
Exits non-zero if the result differs. Python 3 standard library only.
"""
import hashlib
import os
import shutil
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
SYSTEM = HERE.parent / "laissezcloud"
EVAL = HERE.parent / "evaluation"
# the system's packages that were directories of the runs' modules
MOVED = {"econadapter": "apps/client-econagent/ea", "inframap": "apps/cloud-madcim/madcim"}
OVL = HERE / "overlay"
BASE_ONLY = {"README.md", "LICENSE", "NOTICE"}  # artifact docs (LICENSE, NOTICE: in the published laissezcloud repository), not part of the run's tree
SKIP = shutil.ignore_patterns("output", "__pycache__", "appstate", ".git")


def main() -> int:
    if len(sys.argv) != 2:
        print(__doc__)
        return 2
    dest = Path(sys.argv[1]).resolve()
    if dest.exists():
        sys.exit(f"{dest} exists; give a new directory")
    top = lambda d, names: set(SKIP(d, names)) | (set(MOVED) if Path(d) == SYSTEM else set())
    shutil.copytree(SYSTEM, dest, ignore=top)
    for src, dst in MOVED.items():
        shutil.copytree(SYSTEM / src, dest / dst, ignore=lambda d, names: set(SKIP(d, names))
                        | ({"go.mod", "go.sum"} if Path(d) == SYSTEM / src else set()))
    shutil.copytree(EVAL, dest, ignore=SKIP, dirs_exist_ok=True)
    for name in BASE_ONLY:
        (dest / name).unlink(missing_ok=True)
    for rel in (OVL / "DELETED.txt").read_text().split():
        (dest / rel).unlink()
    shutil.copytree(OVL / "files", dest, dirs_exist_ok=True)
    want = {}
    for line in (OVL / "TREE.sha256").read_text().splitlines():
        digest, rel = line.split("  ", 1)
        want[rel] = digest
    for line in (OVL / "HTTP.sha256").read_text().splitlines():
        digest, rel = line.split("  ", 1)
        want[rel] = digest
    have = {}
    for dp, dns, fns in os.walk(dest):
        dns[:] = [d for d in dns if d not in ("output", "__pycache__", "appstate")]
        for f in fns:
            p = Path(dp) / f
            have[p.relative_to(dest).as_posix()] = hashlib.sha256(p.read_bytes()).hexdigest()
    bad = sorted(r for r in set(want) | set(have) if want.get(r) != have.get(r))
    if bad:
        print(f"{len(bad)} file(s) differ from the expected hashes:")
        print("\n".join("  " + r for r in bad[:50]))
        return 1
    print(f"{dest}: {len(have)} files, verified")
    return 0


if __name__ == "__main__":
    sys.exit(main())
