#!/usr/bin/env python3
"""lcimage — content-addressed Docker image identity for LaissezCloud runs.

Motivation
----------
Docker image tags are node-global mutable pointers.  Two concurrent run units
on one node that build "exchange_app:fcfs" from *different* source trees would
alias the same tag, so one unit could silently run the other unit's binary.
Runtime identity (LC_RUN_ID, namespace, ports, workspace, per-run build lock)
already isolates everything *except* images; this module closes the gap.

Design
------
An image identity is a pure function of the sealed source identity:

    source identity  =  {repos: {name: {head_sha, worktree_digest}}, scheduler}

and yields a short content token:

    digest24 = sha256(canonical_json(source identity))[:24]   (lowercase hex)

Image references:

    scheduler image:  lc-cand/<digest24>:<scheduler>     (exchange_app / fcfs, lfc)
    app image:        lc-app/<digest24>:<app-target>     (econagent build targets,
                                                          e.g. cmd/batch-app -> batch-app)

Identical inputs -> identical token -> one immutable image reused.
Different inputs -> different token -> the mutable legacy tags are never
shared; the legacy names (exchange_app:fcfs, econagent:batch-app) are only
used when this module is not in play (direct-shell / plain compose).

After a build, the *resolved* digest (`docker image inspect ... ImageDigest`,
i.e. `sha256:...`) is recorded next to the tag so provenance (plan.json,
run_manifest.json, Result v1) pins the exact bytes that ran.  The token is
derived (cheap, pre-build); the resolved digest is observed (post-build).
They are different things and both are recorded.

This module is pure: no Docker, no I/O (except the explicit helpers that call
docker for resolve/gc, which are separate and never used for identity).
"""
from __future__ import annotations

import argparse
import hashlib
import json
import re
import subprocess
import sys
from typing import Any, Mapping, Sequence

# ---------------------------------------------------------------------------
# Identity derivation (pure)
# ---------------------------------------------------------------------------

CANDIDATE_IMAGE_PREFIX = "lc-cand"
APP_IMAGE_PREFIX = "lc-app"


def canonical_json_bytes(value: Mapping[str, Any]) -> bytes:
    """Deterministic canonical JSON (sorted keys, no whitespace, no NaN)."""
    return json.dumps(
        value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False
    ).encode("utf-8")


def source_identity(repos: Mapping[str, Mapping[str, Any]], scheduler: str) -> dict:
    """Normalize a repos mapping (as recorded in plan.json by `lcslurm stage`)
    into the canonical source-identity document used for hashing.

    repos: {name: {head_sha, worktree_digest ("sha256:<64hex>" or bare hex),
                   branch?, dirty?}} — unknown keys are ignored so a reader
    can always re-derive the same identity from the staged snapshot digest.
    """
    normalized: dict[str, dict[str, str]] = {}
    for name in sorted(repos):
        st = dict(repos[name] or {})
        digest = str(st.get("worktree_digest") or "")
        if digest.startswith("sha256:"):
            digest = digest[len("sha256:"):]
        if len(digest) != 64 or any(c not in "0123456789abcdef" for c in digest):
            raise ValueError(
                f"repo {name!r}: worktree_digest must be sha256:<64 lowercase hex>, got {digest!r}"
            )
        normalized[name] = {
            "head_sha": str(st.get("head_sha") or "unknown"),
            "worktree_digest": digest,
        }
    if not normalized:
        raise ValueError("source identity requires at least one repository")
    return {
        "kind": "lc-source-identity",
        "version": 1,
        "scheduler": str(scheduler),
        "repositories": normalized,
    }


def identity_token(repos: Mapping[str, Mapping[str, Any]], scheduler: str, length: int = 24) -> str:
    """24-hex content token for a source identity (default)."""
    if length not in (8, 12, 16, 24, 40, 64):
        raise ValueError(f"unsupported token length {length}")
    doc = source_identity(repos, scheduler)
    return hashlib.sha256(canonical_json_bytes(doc)).hexdigest()[:length]


def identity_token_from_digest24(digest24: str) -> str:
    """Validate a precomputed digest24 (e.g. read from plan.json)."""
    if len(digest24) != 24 or any(c not in "0123456789abcdef" for c in digest24):
        raise ValueError(f"digest24 must be 24 lowercase hex chars, got {digest24!r}")
    return digest24


ALLOWED_BUILD_SCHEDULERS = frozenset({"fcfs", "lfc"})


def scheduler_image_ref(digest24: str, scheduler: str) -> str:
    """Content tag for the scheduler (exchange) image.

    scheduler must be a *build* scheduler (fcfs, lfc) — fcfs-preempt builds
    and runs the fcfs scheduler, so callers pass `scheduler_make_value()`'s
    output, never the raw run scheduler.
    """
    identity_token_from_digest24(digest24)
    if scheduler not in ALLOWED_BUILD_SCHEDULERS:
        raise ValueError(
            f"invalid build scheduler {scheduler!r} (expected one of "
            f"{sorted(ALLOWED_BUILD_SCHEDULERS)}; map run schedulers via "
            f"scheduler_make_value first)")
    return f"{CANDIDATE_IMAGE_PREFIX}/{digest24}:{scheduler}"


def app_image_target(app: str, target: str | None = None) -> str:
    """Normalize an app image target: 'cmd/batch-app' or 'batch-app' -> 'batch-app'."""
    t = (target or app).strip()
    if t.startswith("cmd/"):
        t = t[len("cmd/"):]
    t = t.strip("/")
    if not t or "/" in t or ":" in t:
        raise ValueError(f"invalid app image target {target or app!r}")
    return t


def app_image_ref(digest24: str, app: str, target: str | None = None) -> str:
    """Content tag for an econagent app image."""
    identity_token_from_digest24(digest24)
    return f"{APP_IMAGE_PREFIX}/{digest24}:{app_image_target(app, target)}"


def image_prefixes(digest24: str) -> tuple[str, str]:
    """(scheduler image prefix, app image prefix) for a token."""
    return (f"{CANDIDATE_IMAGE_PREFIX}/{digest24}", f"{APP_IMAGE_PREFIX}/{digest24}")


def scheduler_make_value(scheduler: str) -> str:
    """Map a run scheduler to its BUILD scheduler (fcfs-preempt builds fcfs).

    Shared by run_evals.py, runner_body.sh (via import), and the lcslurm
    pipeline so the mapping never drifts.
    """
    if scheduler == "fcfs-preempt":
        return "fcfs"
    return scheduler


# ---------------------------------------------------------------------------
# Digest resolution / recording (touches Docker; never part of identity)
# ---------------------------------------------------------------------------

def resolve_image_digest(ref: str) -> str:
    """Return `sha256:<64hex>` for a locally present image reference.

    Uses the image config `Id` (the local content digest), NOT
    `{{.ImageDigest}}` — the latter is the *registry manifest* digest and is
    empty/absent for locally built images that were never pushed.  `docker
    image inspect {{.Id}}` is stable for a locally built image and is the
    value `docker image ls` shows, so it is the correct identity to record.
    """
    out = subprocess.run(
        ["docker", "image", "inspect", "--format", "{{.Id}}", ref],
        check=True, capture_output=True, text=True,
    ).stdout.strip()
    if not out.startswith("sha256:"):
        raise RuntimeError(f"unexpected image Id for {ref}: {out!r}")
    return out


def list_local_images(prefix: str) -> list[str]:
    """Tags of locally present images whose repository starts with `prefix`."""
    out = subprocess.run(
        ["docker", "image", "ls", "--format", "{{.Repository}}:{{.Tag}}"],
        check=False, capture_output=True, text=True,
    ).stdout
    return [ln.strip() for ln in out.splitlines()
            if ln.strip() and (ln.strip().startswith(prefix + ":")
                               or ln.strip().startswith(prefix + "/"))]


def record_image_provenance(path: str, entries: Mapping[str, str]) -> None:
    """Atomically write {image_ref: sha256:<digest>} to `path` (idempotent)."""
    payload = json.dumps(dict(sorted(entries.items())), indent=2, sort_keys=True) + "\n"
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        f.write(payload)
    import os
    os.replace(tmp, path)


def load_image_provenance(path: str) -> dict[str, str]:
    with open(path, encoding="utf-8") as f:
        data = json.load(f)
    for ref, digest in data.items():
        if not digest.startswith("sha256:"):
            raise ValueError(f"{path}: {ref} has non-digest value {digest!r}")
    return data


# ---------------------------------------------------------------------------
# Safe explicit garbage collection (opt-in; never a broad docker prune)
# ---------------------------------------------------------------------------

def gc_unreferenced_images(
    keep_prefixes: Sequence[str],
    keep_digests: Sequence[str],
    *,
    dry_run: bool = False,
) -> dict[str, Any]:
    """Prune ONLY lc-cand/lc-app images that are unreferenced.

    An image is KEPT when its repository starts with any of `keep_prefixes`
    (the content prefixes of every run still alive on this node) or its
    digest24 appears in `keep_digests`.  Everything else that starts with
    lc-cand/ or lc-app/ is removed by explicit `docker rmi` — no
    `docker system prune`, no dangling-image sweep, no other repositories.

    Returns {"kept": [...], "removed": [...], "failed": [...]} (dry_run
    lists what would be removed without removing it).
    """
    keep_prefixes = tuple(keep_prefixes)
    keep_digests = set(keep_digests)
    out = subprocess.run(
        ["docker", "image", "ls", "-a", "--format", "{{.Repository}}:{{.Tag}}"],
        capture_output=True, text=True,
    ).stdout  # check=False: a listing hiccup must not abort the whole GC sweep
    all_refs = [ln.strip() for ln in out.splitlines() if ln.strip()]
    kept: list[str] = []
    removable: list[str] = []
    for ref in all_refs:
        if not (ref.startswith(CANDIDATE_IMAGE_PREFIX + "/") or ref.startswith(APP_IMAGE_PREFIX + "/")):
            continue  # never touch any other repository
        digest24 = ref.split("/", 1)[1].split(":", 1)[0]
        if digest24 in keep_digests or ref.startswith(keep_prefixes):
            kept.append(ref)
        else:
            removable.append(ref)
    removed, failed = [], []
    for ref in removable:
        if dry_run:
            removed.append(ref)
            continue
        rc = subprocess.run(["docker", "rmi", ref],
                            capture_output=True, text=True).returncode
        (removed if rc == 0 else failed).append(ref)
    return {"kept": kept, "removed": removed, "failed": failed}


# ---------------------------------------------------------------------------
# CLI: python3 -m lcimage {token,scheduler-image,app-image,gc}
# ---------------------------------------------------------------------------

def _repos_from_file(path: str) -> dict:
    with open(path, encoding="utf-8") as f:
        data = json.load(f)
    repos = data.get("repos")
    if not isinstance(repos, dict) or not repos:
        raise ValueError(f"{path}: no 'repos' mapping found")
    return repos


def main(argv: Sequence[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = p.add_subparsers(dest="cmd", required=True)

    pt = sub.add_parser("token", help="derive the 24-hex content token from a plan.json")
    pt.add_argument("--plan", required=True, help="plan.json (with 'repos' from `lcslurm stage`)")
    pt.add_argument("--scheduler", required=True)

    ps = sub.add_parser("scheduler-image", help="scheduler image reference")
    ps.add_argument("--digest24", required=True)
    ps.add_argument("--scheduler", required=True)

    pa = sub.add_parser("app-image", help="app image reference")
    pa.add_argument("--digest24", required=True)
    pa.add_argument("--app", required=True)
    pa.add_argument("--target", default=None)

    pg = sub.add_parser("gc", help="prune unreferenced content images (explicit; --dry-run default)")
    pg.add_argument("--keep-prefix", action="append", default=[],
                    help="repository prefix to keep (repeatable)")
    pg.add_argument("--keep-digest", action="append", default=[],
                    help="digest24 token to keep (repeatable)")
    pg.add_argument("--apply", action="store_true", help="actually remove (default: dry run)")

    args = p.parse_args(list(argv) if argv is not None else None)
    try:
        if args.cmd == "token":
            repos = _repos_from_file(args.plan)
            print(identity_token(repos, args.scheduler))
        elif args.cmd == "scheduler-image":
            print(scheduler_image_ref(args.digest24, args.scheduler))
        elif args.cmd == "app-image":
            print(app_image_ref(args.digest24, args.app, args.target))
        elif args.cmd == "gc":
            result = gc_unreferenced_images(
                args.keep_prefix, args.keep_digest, dry_run=not args.apply)
            print(json.dumps(result, indent=2, sort_keys=True))
            if result["failed"]:
                return 1
        return 0
    except (OSError, ValueError, RuntimeError, subprocess.CalledProcessError) as e:
        sys.stderr.write(f"lcimage: {e}\n")
        return 1


if __name__ == "__main__":
    sys.exit(main())
