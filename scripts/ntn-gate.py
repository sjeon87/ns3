#!/usr/bin/env python3
"""Deterministic verification gate for 3GPP standards alignment of ns-3 NTN repos.

Non-LLM gate enforcing:
  - Submodule lockstep (cleanliness, forbidden main branch, remote SHA reachability)
  - Immutable Test Lock (SHA-256 manifest preventing Green Agent from editing test/)
  - TDD Red verification (build passes, target regression test fails before fix)
  - Atomic Module Gate (build, baseline + extra test suites, ASCII-only check,
    clang-format check, compiler warning check, optional NR standalone matrix)
  - Layer 3 Integration Gate (full build + all 13 suites + lockfile generation)
  - Spec ledger progress & DAG-ready item query
"""

from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Any

try:
    import yaml
except ModuleNotFoundError:
    for _cand in (
        "/Library/Frameworks/Python.framework/Versions/3.11/bin/python3",
        "/opt/homebrew/bin/python3",
        "/usr/local/bin/python3",
    ):
        if _cand != sys.executable and Path(_cand).is_file():
            os.execv(_cand, [_cand, *sys.argv])
    raise

DEFAULT_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_LEDGER = DEFAULT_ROOT / "spec-ledger.yaml"

# Non-ASCII check applies to C++ source/header files per AGENTS.md.
CPP_EXTENSIONS = {".h", ".hh", ".hpp", ".cc", ".cpp", ".cxx"}


def now_iso() -> str:
    return dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


_CCACHE_WRITABLE: bool | None = None


def _is_ccache_dir_writable() -> bool:
    global _CCACHE_WRITABLE
    if _CCACHE_WRITABLE is not None:
        return _CCACHE_WRITABLE
    cache_dir = Path(
        os.environ.get("CCACHE_DIR")
        or (
            Path.home() / "Library" / "Caches" / "ccache"
            if sys.platform == "darwin"
            else Path.home() / ".cache" / "ccache"
        )
    )
    try:
        cache_dir.mkdir(parents=True, exist_ok=True)
        probe = cache_dir / f".ntn_gate_probe_{os.getpid()}"
        probe.write_text("ok", encoding="utf-8")
        probe.unlink(missing_ok=True)
        _CCACHE_WRITABLE = True
    except OSError:
        _CCACHE_WRITABLE = False
    return _CCACHE_WRITABLE


def run_cmd(
    cmd: list[str],
    cwd: Path,
    timeout: int = 1800,
    env: dict[str, str] | None = None,
) -> dict[str, Any]:
    t0 = time.monotonic()
    merged_env = os.environ.copy()
    # Maximize ccache hit rate across /Users/jeon/sw-projects/ns3 and /tmp/wt-ns3-ntn/*
    merged_env.setdefault("CCACHE_NOHASHDIR", "1")
    merged_env.setdefault("CCACHE_BASEDIR", "/")
    if not _is_ccache_dir_writable():
        tmp_cc = Path("/tmp/ns3-ccache-tmp")
        tmp_cc.mkdir(parents=True, exist_ok=True)
        merged_env.setdefault("CCACHE_TEMPDIR", str(tmp_cc))
        merged_env.setdefault("CCACHE_READONLY", "1")
    if env:
        merged_env.update(env)
    try:
        proc = subprocess.run(
            cmd,
            cwd=str(cwd),
            capture_output=True,
            text=True,
            timeout=timeout,
            env=merged_env,
        )
        return {
            "cmd": cmd,
            "cwd": str(cwd),
            "rc": proc.returncode,
            "stdout": proc.stdout,
            "stderr": proc.stderr,
            "elapsed_s": round(time.monotonic() - t0, 2),
            "timed_out": False,
        }
    except subprocess.TimeoutExpired as exc:
        return {
            "cmd": cmd,
            "cwd": str(cwd),
            "rc": 124,
            "stdout": exc.stdout.decode(errors="replace") if isinstance(exc.stdout, bytes) else (exc.stdout or ""),
            "stderr": exc.stderr.decode(errors="replace") if isinstance(exc.stderr, bytes) else (exc.stderr or ""),
            "elapsed_s": round(time.monotonic() - t0, 2),
            "timed_out": True,
        }


def git(args: list[str], cwd: Path) -> tuple[int, str, str]:
    res = run_cmd(["git", *args], cwd=cwd, timeout=60)
    return res["rc"], res["stdout"].strip(), res["stderr"].strip()


def load_ledger(ledger_path: Path) -> dict[str, Any]:
    with ledger_path.open("r", encoding="utf-8") as fh:
        data = yaml.safe_load(fh)
    if not isinstance(data, dict):
        raise ValueError(f"Invalid ledger YAML: {ledger_path}")
    return data


def repo_dir(workdir: Path, ledger: dict[str, Any], repo_name: str) -> Path:
    repos = ledger.get("repos", {})
    if repo_name not in repos:
        raise ValueError(f"Unknown repo '{repo_name}'. Valid: {sorted(repos.keys())}")
    rel = repos[repo_name]["path"]
    return (workdir / rel).resolve()


def tail_lines(text: str, max_lines: int = 80) -> str:
    lines = text.splitlines()
    if len(lines) <= max_lines:
        return text
    return "\n".join([f"... ({len(lines) - max_lines} lines omitted) ..."] + lines[-max_lines:])


def find_clang_format() -> str | None:
    for candidate in [
        shutil.which("clang-format"),
        "/opt/homebrew/opt/llvm/bin/clang-format",
        "/usr/local/opt/llvm/bin/clang-format",
    ]:
        if candidate and Path(candidate).is_file():
            return candidate
    return None


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def collect_test_files(target_repo_dir: Path, repo_name: str) -> dict[str, str]:
    files: dict[str, str] = {}
    if repo_name == "ns3":
        src_dir = target_repo_dir / "src"
        if src_dir.is_dir():
            for test_dir in sorted(src_dir.glob("*/test")):
                for f in sorted(test_dir.rglob("*")):
                    if f.is_file():
                        rel = f.relative_to(target_repo_dir).as_posix()
                        files[rel] = sha256_file(f)
    else:
        test_dir = target_repo_dir / "test"
        if test_dir.is_dir():
            for f in sorted(test_dir.rglob("*")):
                if f.is_file():
                    rel = f.relative_to(target_repo_dir).as_posix()
                    files[rel] = sha256_file(f)
    return files


def check_ascii_diff(target_repo_dir: Path, base_ref: str) -> dict[str, Any]:
    """Check added lines in C++ files vs base_ref for non-ASCII characters (AGENTS.md)."""
    rc, diff_out, err = git(["diff", "--unified=0", base_ref, "--", "*.h", "*.hh", "*.hpp", "*.cc", "*.cpp", "*.cxx"], target_repo_dir)
    if rc != 0:
        # Fallback to working tree diff if base_ref doesn't exist locally
        rc, diff_out, err = git(["diff", "--unified=0", "HEAD", "--", "*.h", "*.hh", "*.hpp", "*.cc", "*.cpp", "*.cxx"], target_repo_dir)
    if rc != 0:
        return {"pass": False, "error": err, "violations": []}

    violations: list[dict[str, Any]] = []
    cur_file = ""
    cur_line = 0
    for raw in diff_out.splitlines():
        if raw.startswith("+++ b/"):
            cur_file = raw[6:]
            continue
        if raw.startswith("@@ "):
            m = re.search(r"\+(\d+)", raw)
            cur_line = int(m.group(1)) if m else 0
            continue
        if raw.startswith("+") and not raw.startswith("+++"):
            content = raw[1:]
            non_ascii = [(idx, ch) for idx, ch in enumerate(content) if ord(ch) > 127]
            if non_ascii:
                violations.append(
                    {
                        "file": cur_file,
                        "line": cur_line,
                        "chars": [c for _, c in non_ascii[:8]],
                        "snippet": content[:120],
                    }
                )
            cur_line += 1
    return {"pass": len(violations) == 0, "violations": violations}


def check_clang_format_diff(target_repo_dir: Path, base_ref: str) -> dict[str, Any]:
    cf = find_clang_format()
    if not cf:
        return {"pass": True, "skipped": True, "reason": "clang-format not installed"}
    rc, out, _ = git(["diff", "--name-only", "--diff-filter=ACMR", base_ref], target_repo_dir)
    if rc != 0:
        rc, out, _ = git(["diff", "--name-only", "--diff-filter=ACMR", "HEAD"], target_repo_dir)
    changed_cpp = [
        target_repo_dir / p
        for p in out.splitlines()
        if p and Path(p).suffix in CPP_EXTENSIONS and (target_repo_dir / p).is_file()
    ]
    unformatted: list[str] = []
    for f in changed_cpp:
        r = run_cmd([cf, "--dry-run", "--Werror", str(f)], cwd=target_repo_dir, timeout=30)
        if r["rc"] != 0:
            unformatted.append(f.relative_to(target_repo_dir).as_posix())
    return {
        "pass": len(unformatted) == 0,
        "skipped": False,
        "checked_files": len(changed_cpp),
        "unformatted_files": unformatted,
    }


def ensure_configured(
    workdir: Path,
    configure_args: list[str] | None = None,
    force: bool = False,
    required_modules: list[str] | None = None,
) -> dict[str, Any]:
    lock_files = list(workdir.glob(".lock-ns3_*"))
    cmake_cache = workdir / "cmake-cache" / "CMakeCache.txt"
    missing_mods: list[str] = []
    if not force and lock_files and cmake_cache.is_file():
        if required_modules:
            cache_text = cmake_cache.read_text(encoding="utf-8", errors="replace")
            m = re.search(r"^ns3-all-enabled-modules:INTERNAL=(.*)$", cache_text, re.MULTILINE)
            enabled = set(m.group(1).split(";")) if m else set()
            missing_mods = [mod for mod in required_modules if mod not in enabled]
        if not missing_mods:
            return {"pass": True, "skipped": True, "elapsed_s": 0.0}
    args = configure_args or ["--enable-examples", "--enable-tests"]
    res = run_cmd(["./ns3", "configure", *args], cwd=workdir, timeout=600)
    return {
        "pass": res["rc"] == 0,
        "skipped": False,
        "reconfigured_for_missing": missing_mods,
        "rc": res["rc"],
        "elapsed_s": res["elapsed_s"],
        "output_tail": tail_lines(res["stdout"] + "\n" + res["stderr"], 60),
    }


def build_targets(workdir: Path, targets: list[str] | None = None, repo_filter: str | None = None) -> dict[str, Any]:
    cmd = ["./ns3", "build"]
    if targets:
        cmd.extend(targets)
    res = run_cmd(cmd, cwd=workdir, timeout=1800)
    combined = res["stdout"] + "\n" + res["stderr"]
    warnings: list[str] = []
    for line in combined.splitlines():
        if ": warning:" in line:
            if not repo_filter or f"contrib/{repo_filter}/" in line:
                warnings.append(line.strip())
    return {
        "pass": res["rc"] == 0,
        "cmd": cmd,
        "rc": res["rc"],
        "elapsed_s": res["elapsed_s"],
        "warning_count": len(warnings),
        "warnings": warnings[:30],
        "output_tail": tail_lines(combined, 80) if res["rc"] != 0 else "",
    }


def run_suite(workdir: Path, suite: str, timeout: int = 600) -> dict[str, Any]:
    res = run_cmd(["./ns3", "run", "--no-build", f"test-runner --suite={suite}"], cwd=workdir, timeout=timeout)
    combined = (res["stdout"] + "\n" + res["stderr"]).strip()
    passed = res["rc"] == 0 and f"PASS {suite}" in combined
    return {
        "suite": suite,
        "pass": passed,
        "rc": res["rc"],
        "elapsed_s": res["elapsed_s"],
        "timed_out": res["timed_out"],
        "output_tail": "" if passed else tail_lines(combined, 60),
    }


# ---------------------------------------------------------------------------
# Subcommand: ledger-status
# ---------------------------------------------------------------------------
def cmd_ledger_status(args: argparse.Namespace) -> dict[str, Any]:
    ledger = load_ledger(Path(args.ledger))
    items = ledger.get("items", [])
    status_by_id = {it["id"]: it.get("status", "open") for it in items}

    filtered = [
        it
        for it in items
        if (not args.milestone or it.get("milestone") == args.milestone)
        and (not args.repo or it.get("repo") == args.repo)
    ]

    counts: dict[str, int] = {"open": 0, "in_progress": 0, "verified": 0, "needs_human": 0}
    by_milestone: dict[str, dict[str, int]] = {}
    ready: list[dict[str, Any]] = []

    for it in filtered:
        st = it.get("status", "open")
        counts[st] = counts.get(st, 0) + 1
        ms = it.get("milestone", "unknown")
        by_milestone.setdefault(ms, {"open": 0, "in_progress": 0, "verified": 0, "needs_human": 0})
        by_milestone[ms][st] = by_milestone[ms].get(st, 0) + 1

        deps = it.get("depends_on") or []
        if st == "open" and all(status_by_id.get(d) == "verified" for d in deps):
            ready.append(
                {
                    "id": it["id"],
                    "milestone": ms,
                    "severity": it.get("severity"),
                    "layer": it.get("layer"),
                    "repo": it.get("repo"),
                    "issue": it.get("issue"),
                    "issue_item": it.get("issue_item"),
                    "title": it.get("title"),
                }
            )

    ready.sort(key=lambda x: (x["layer"], x["milestone"], x["repo"], x["id"]))
    return {
        "command": "ledger-status",
        "timestamp": now_iso(),
        "pass": True,
        "total_items": len(filtered),
        "counts": counts,
        "by_milestone": by_milestone,
        "ready_count": len(ready),
        "ready_items": ready,
    }


def cmd_ledger_export(args: argparse.Namespace) -> dict[str, Any]:
    ledger = load_ledger(Path(args.ledger))
    return {"command": "ledger-export", "timestamp": now_iso(), "pass": True, "ledger": ledger}


def cmd_ledger_update(args: argparse.Namespace) -> dict[str, Any]:
    ledger_path = Path(args.ledger)
    ledger = load_ledger(ledger_path)
    found = False
    for it in ledger.get("items", []):
        if it.get("id") == args.item_id:
            if args.status is not None:
                it["status"] = args.status
            if args.commit is not None:
                it["commit"] = None if args.commit == "null" else args.commit
            if args.audit_status is not None:
                it["audit_status"] = args.audit_status
            found = True
            break
    if not found:
        return {"command": "ledger-update", "pass": False, "error": f"Item not found: {args.item_id}"}
    ledger["updated_at"] = dt.datetime.now().strftime("%Y-%m-%d")
    ledger_path.write_text(yaml.safe_dump(ledger, sort_keys=False, allow_unicode=True), encoding="utf-8")
    return {
        "command": "ledger-update",
        "timestamp": now_iso(),
        "pass": True,
        "item_id": args.item_id,
        "status": args.status,
        "commit": args.commit,
        "audit_status": args.audit_status,
    }


def cmd_ledger_append(args: argparse.Namespace) -> dict[str, Any]:
    ledger_path = Path(args.ledger)
    ledger = load_ledger(ledger_path)
    raw = Path(args.item_file).read_text(encoding="utf-8") if args.item_file else args.item_json
    if not raw:
        return {"command": "ledger-append", "pass": False, "error": "Provide --item-json or --item-file"}
    item = json.loads(raw)
    required = ["id", "milestone", "severity", "layer", "repo", "issue", "title", "spec_refs", "files", "test_suites"]
    missing = [k for k in required if k not in item]
    if missing:
        return {"command": "ledger-append", "pass": False, "error": f"Missing required keys: {missing}"}
    items = ledger.setdefault("items", [])
    if any(it.get("id") == item["id"] for it in items):
        return {
            "command": "ledger-append",
            "timestamp": now_iso(),
            "pass": True,
            "item_id": item["id"],
            "already_exists": True,
        }
    normalized = {
        "id": str(item["id"]),
        "milestone": str(item["milestone"]),
        "severity": str(item["severity"]),
        "layer": int(item["layer"]),
        "repo": str(item["repo"]),
        "issue": str(item["issue"]),
        "issue_item": item.get("issue_item"),
        "title": str(item["title"]),
        "spec_refs": list(item["spec_refs"]),
        "files": list(item["files"]),
        "test_suites": list(item["test_suites"]),
        "depends_on": list(item.get("depends_on") or []),
        "status": "open",
        "commit": None,
        "audit_status": "pending",
    }
    if item.get("rationale"):
        normalized["rationale"] = str(item["rationale"]).strip()
    items.append(normalized)
    ledger["updated_at"] = dt.datetime.now().strftime("%Y-%m-%d")
    ledger_path.write_text(yaml.safe_dump(ledger, sort_keys=False, allow_unicode=True), encoding="utf-8")
    return {
        "command": "ledger-append",
        "timestamp": now_iso(),
        "pass": True,
        "item_id": normalized["id"],
        "already_exists": False,
    }


def cmd_promote_submodule(args: argparse.Namespace) -> dict[str, Any]:
    workdir = Path(args.workdir).resolve()
    ledger = load_ledger(Path(args.ledger))
    if args.repo == "ns3":
        return {"command": "promote-submodule", "pass": False, "error": "Use sync-root for ns3 root"}
    tdir = repo_dir(workdir, ledger, args.repo)
    target_branch = ledger["repos"][args.repo].get("integration_branch", "develop")
    if target_branch == "main":
        return {"command": "promote-submodule", "pass": False, "error": "Refusing to promote directly to main"}

    # Verify agent branch exists and is ahead of target_branch
    rc_ref, branch_sha, _ = git(["rev-parse", "--verify", f"refs/heads/{args.branch}"], tdir)
    if rc_ref != 0:
        return {"command": "promote-submodule", "pass": False, "error": f"Branch not found: {args.branch}"}
    _, ahead_out, _ = git(["rev-list", "--count", f"{target_branch}..{args.branch}"], tdir)
    ahead_count = int(ahead_out) if ahead_out.isdigit() else 0
    if ahead_count == 0:
        return {
            "command": "promote-submodule",
            "pass": False,
            "error": f"Branch {args.branch} has 0 commits ahead of {target_branch}",
        }

    # Verify clean working tree and switch to target_branch (develop)
    _, dirty_out, _ = git(["status", "--porcelain"], tdir)
    if dirty_out:
        return {"command": "promote-submodule", "pass": False, "error": f"Submodule {args.repo} working tree is dirty"}
    rc_co, _, err_co = git(["checkout", target_branch], tdir)
    if rc_co != 0:
        return {"command": "promote-submodule", "pass": False, "error": f"Failed checkout {target_branch}: {err_co}"}

    msg = args.message or f"{args.repo}: Merge {args.branch}"
    if len(msg) > 72:
        msg = msg[:72]
    rc_m, m_out, m_err = git(["merge", "--no-ff", args.branch, "-m", msg], tdir)
    if rc_m != 0:
        git(["merge", "--abort"], tdir)
        return {
            "command": "promote-submodule",
            "repo": args.repo,
            "branch": args.branch,
            "pass": False,
            "error": f"Merge conflict into {target_branch} (aborted cleanly): {m_err or m_out}",
        }

    _, merge_sha, _ = git(["rev-parse", "HEAD"], tdir)
    pushed = False
    if args.push:
        rc_p, _, err_p = git(["push", "origin", target_branch], tdir)
        if rc_p != 0:
            return {
                "command": "promote-submodule",
                "repo": args.repo,
                "branch": args.branch,
                "merge_sha": merge_sha,
                "pushed": False,
                "pass": False,
                "error": f"Merged locally ({merge_sha[:10]}) but push failed: {err_p}",
            }
        pushed = True

    deleted_branch = False
    if args.delete_branch and (pushed or not args.push):
        rc_d, _, _ = git(["branch", "-d", args.branch], tdir)
        deleted_branch = rc_d == 0

    return {
        "command": "promote-submodule",
        "timestamp": now_iso(),
        "repo": args.repo,
        "branch": args.branch,
        "branch_sha": branch_sha,
        "target_branch": target_branch,
        "merge_sha": merge_sha,
        "pushed": pushed,
        "deleted_branch": deleted_branch,
        "pass": True,
    }


def cmd_sync_root(args: argparse.Namespace) -> dict[str, Any]:
    workdir = Path(args.workdir).resolve()
    ledger_path = Path(args.ledger).resolve()
    ledger = load_ledger(ledger_path)

    _, root_branch, _ = git(["rev-parse", "--abbrev-ref", "HEAD"], workdir)
    if root_branch != "develop":
        return {
            "command": "sync-root",
            "pass": False,
            "error": f"Root must be on 'develop' (currently '{root_branch}'); refusing to sync on main/other branch",
        }

    # 1. Verify submodules are clean, on develop, and pushed (when --push is requested)
    ls_ns = argparse.Namespace(
        workdir=str(workdir),
        ledger=str(ledger_path),
        allow_main=False,
        allow_dirty=True,  # root itself has pending submodule pointer / ledger updates
        allow_agent_branch=False,
        skip_remote_check=not args.push,
        strict_root_sync=False,
    )
    lockstep = cmd_submodule_lockstep(ls_ns)
    # Enforce clean submodules even though root itself is allowed dirty
    sub_dirty = [
        name for name, info in lockstep.get("repos", {}).items() if name != "ns3" and info.get("dirty")
    ]
    if not lockstep["pass"] or sub_dirty:
        return {
            "command": "sync-root",
            "timestamp": now_iso(),
            "pass": False,
            "stage": "submodule-lockstep",
            "dirty_submodules": sub_dirty,
            "lockstep": lockstep,
        }

    # 2. Run Layer 3 integration gate BEFORE advancing root develop
    pre_untracked_txt = {
        line[3:].strip()
        for line in git(["status", "--porcelain", "--untracked-files=all", "--", "*.txt"], workdir)[1].splitlines()
        if line.startswith("?? ")
    }
    ig_ns = argparse.Namespace(
        workdir=str(workdir),
        ledger=str(ledger_path),
        skip_lockstep=True,
        allow_dirty=True,
        allow_agent_branch=False,
        skip_remote_check=not args.push,
        strict_root_sync=False,
        skip_build=args.skip_build,
        reconfigure=False,
        build_targets=args.build_targets,
        with_nr_standalone=args.with_nr_standalone,
        write_manifest=args.write_manifest,
        timeout=args.timeout,
    )
    ig = cmd_integration_gate(ig_ns)
    # Clean newly generated untracked root-level *.txt simulation trace dumps
    post_untracked_txt = {
        line[3:].strip()
        for line in git(["status", "--porcelain", "--untracked-files=all", "--", "*.txt"], workdir)[1].splitlines()
        if line.startswith("?? ")
    }
    for rel_txt in post_untracked_txt - pre_untracked_txt:
        cand = workdir / rel_txt
        if cand.parent == workdir and cand.suffix == ".txt" and cand.is_file():
            cand.unlink(missing_ok=True)
    if not ig["pass"]:
        return {
            "command": "sync-root",
            "timestamp": now_iso(),
            "pass": False,
            "stage": "integration-gate",
            "integration_gate": ig,
        }

    # 3. Stage updated submodule pointers + ledger (+ manifest if written)
    stage_paths = [
        cfg["path"] for name, cfg in ledger["repos"].items() if name != "ns3"
    ]
    if (workdir / "spec-ledger.yaml").is_file():
        stage_paths.append("spec-ledger.yaml")
    if args.write_manifest:
        mpath = Path(args.write_manifest)
        rel_m = mpath.relative_to(workdir).as_posix() if mpath.is_absolute() else args.write_manifest
        if (workdir / rel_m).is_file():
            stage_paths.append(rel_m)

    git(["add", *stage_paths], workdir)
    rc_diff, _, _ = git(["diff", "--cached", "--quiet"], workdir)
    committed = False
    if rc_diff != 0:
        msg = args.message or "contrib: Sync verified submodule pointers and spec ledger"
        if len(msg) > 72:
            msg = msg[:72]
        rc_c, _, err_c = git(["commit", "-m", msg], workdir)
        if rc_c != 0:
            return {"command": "sync-root", "pass": False, "stage": "commit", "error": err_c}
        committed = True

    _, root_sha, _ = git(["rev-parse", "HEAD"], workdir)

    # 4. Optional milestone tagging (submodules first, then root)
    tags_created: dict[str, str] = {}
    if args.sub_tag:
        for name, cfg in ledger["repos"].items():
            if name == "ns3":
                continue
            sdir = workdir / cfg["path"]
            rc_t, _, _ = git(["tag", "-a", args.sub_tag, "-m", f"{name}: Milestone {args.sub_tag}"], sdir)
            if rc_t == 0:
                tags_created[name] = args.sub_tag
                if args.push:
                    git(["push", "origin", args.sub_tag], sdir)
    if args.tag:
        rc_rt, _, _ = git(["tag", "-a", args.tag, "-m", f"ns3: Verified milestone {args.tag}"], workdir)
        if rc_rt == 0:
            tags_created["ns3"] = args.tag

    pushed = False
    if args.push:
        rc_p, _, err_p = git(["push", "origin", "develop"], workdir)
        if rc_p != 0:
            return {
                "command": "sync-root",
                "pass": False,
                "stage": "push",
                "root_sha": root_sha,
                "error": err_p,
            }
        if args.tag and "ns3" in tags_created:
            git(["push", "origin", args.tag], workdir)
        pushed = True

    return {
        "command": "sync-root",
        "timestamp": now_iso(),
        "pass": True,
        "committed": committed,
        "root_sha": root_sha,
        "pushed": pushed,
        "tags_created": tags_created,
        "tests_passed": ig["checks"]["tests"]["passed"],
        "tests_total": ig["checks"]["tests"]["total"],
    }


# ---------------------------------------------------------------------------
# Subcommand: submodule-lockstep
# ---------------------------------------------------------------------------
def cmd_submodule_lockstep(args: argparse.Namespace) -> dict[str, Any]:
    workdir = Path(args.workdir).resolve()
    ledger = load_ledger(Path(args.ledger))
    repos_cfg = ledger.get("repos", {})
    results: dict[str, Any] = {}
    all_pass = True

    # Check root first
    rc, root_branch, _ = git(["rev-parse", "--abbrev-ref", "HEAD"], workdir)
    _, root_sha, _ = git(["rev-parse", "HEAD"], workdir)
    _, root_dirty_out, _ = git(["status", "--porcelain", "--ignore-submodules=all"], workdir)
    root_violations: list[str] = []
    if rc != 0:
        root_violations.append("not a git repository")
    if not args.allow_main and root_branch == "main":
        root_violations.append("root is on forbidden branch 'main'")
    if not args.allow_dirty and root_dirty_out:
        root_violations.append("root working tree is dirty")
    results["ns3"] = {
        "branch": root_branch,
        "sha": root_sha,
        "dirty": bool(root_dirty_out),
        "violations": root_violations,
        "pass": len(root_violations) == 0,
    }
    if root_violations:
        all_pass = False

    # Check each submodule
    for name, cfg in repos_cfg.items():
        if name == "ns3":
            continue
        rel_path = cfg["path"]
        sub_dir = workdir / rel_path
        violations: list[str] = []
        if not sub_dir.is_dir():
            violations.append(f"submodule directory missing: {rel_path}")
            results[name] = {"pass": False, "violations": violations}
            all_pass = False
            continue

        _, branch, _ = git(["rev-parse", "--abbrev-ref", "HEAD"], sub_dir)
        _, sha, _ = git(["rev-parse", "HEAD"], sub_dir)
        _, dirty_out, _ = git(["status", "--porcelain"], sub_dir)
        _, remote_branches, _ = git(["branch", "-r", "--contains", sha], sub_dir)
        _, ls_tree, _ = git(["ls-tree", "HEAD", rel_path], workdir)
        root_gitlink = ls_tree.split()[2] if len(ls_tree.split()) >= 3 else ""

        if not args.allow_main and branch == "main":
            violations.append("submodule is on forbidden branch 'main'")
        expected = cfg.get("integration_branch", "develop")
        if branch != expected:
            if not (args.allow_agent_branch and branch.startswith("agent/")):
                violations.append(f"branch '{branch}' != expected '{expected}'")
        if not args.allow_dirty and dirty_out:
            violations.append("submodule working tree is dirty")
        if not args.skip_remote_check and not remote_branches:
            violations.append(f"commit {sha[:10]} is not pushed to any remote branch")
        root_synced = bool(root_gitlink and root_gitlink == sha)
        if args.strict_root_sync and not root_synced:
            violations.append(f"root gitlink {root_gitlink[:10]} != submodule HEAD {sha[:10]}")

        sub_pass = len(violations) == 0
        if not sub_pass:
            all_pass = False
        results[name] = {
            "path": rel_path,
            "branch": branch,
            "sha": sha,
            "root_gitlink": root_gitlink,
            "root_pointer_synced": root_synced,
            "dirty": bool(dirty_out),
            "pushed_to_remote": bool(remote_branches),
            "remote_branches": [b.strip() for b in remote_branches.splitlines() if b.strip()],
            "violations": violations,
            "pass": sub_pass,
        }

    return {
        "command": "submodule-lockstep",
        "timestamp": now_iso(),
        "workdir": str(workdir),
        "pass": all_pass,
        "repos": results,
    }


# ---------------------------------------------------------------------------
# Subcommand: test-lock
# ---------------------------------------------------------------------------
def cmd_test_lock(args: argparse.Namespace) -> dict[str, Any]:
    workdir = Path(args.workdir).resolve()
    ledger = load_ledger(Path(args.ledger))
    tdir = repo_dir(workdir, ledger, args.repo)
    manifest_path = Path(args.manifest).resolve()
    current_files = collect_test_files(tdir, args.repo)

    if args.mode == "record":
        _, sha, _ = git(["rev-parse", "HEAD"], tdir)
        payload = {
            "repo": args.repo,
            "recorded_at": now_iso(),
            "head_sha": sha,
            "file_count": len(current_files),
            "files": current_files,
        }
        manifest_path.parent.mkdir(parents=True, exist_ok=True)
        manifest_path.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
        return {
            "command": "test-lock",
            "mode": "record",
            "repo": args.repo,
            "manifest": str(manifest_path),
            "file_count": len(current_files),
            "pass": True,
        }

    # verify mode
    if not manifest_path.is_file():
        return {
            "command": "test-lock",
            "mode": "verify",
            "repo": args.repo,
            "pass": False,
            "error": f"Manifest not found: {manifest_path}",
        }
    expected = json.loads(manifest_path.read_text(encoding="utf-8")).get("files", {})
    modified = [p for p, h in expected.items() if p in current_files and current_files[p] != h]
    deleted = [p for p in expected if p not in current_files]
    added = [p for p in current_files if p not in expected]
    violations = bool(modified or deleted or (added and not args.allow_new_tests))
    return {
        "command": "test-lock",
        "mode": "verify",
        "repo": args.repo,
        "manifest": str(manifest_path),
        "modified": modified,
        "deleted": deleted,
        "added": added,
        "pass": not violations,
    }


def worktree_configure_args(workdir: Path, repo_name: str) -> list[str]:
    if workdir.resolve() == DEFAULT_ROOT.resolve() or repo_name == "ns3":
        return ["--enable-examples", "--enable-tests"]
    mods = "nr,aerospace" if repo_name == "nr" else repo_name
    return ["--enable-tests", f"--enable-modules={mods}"]


# ---------------------------------------------------------------------------
# Subcommand: red-verify
# ---------------------------------------------------------------------------
def cmd_red_verify(args: argparse.Namespace) -> dict[str, Any]:
    workdir = Path(args.workdir).resolve()
    ledger = load_ledger(Path(args.ledger))
    req_mods = ["nr", "aerospace"] if args.repo == "nr" else ([args.repo] if args.repo != "ns3" else [])
    cfg = ensure_configured(
        workdir,
        configure_args=worktree_configure_args(workdir, args.repo),
        required_modules=req_mods,
    )
    if not cfg["pass"]:
        return {"command": "red-verify", "pass": False, "configure": cfg}

    targets = [args.repo, "test-runner"] if args.repo != "ns3" else ["test-runner"]
    bld = build_targets(workdir, targets=targets, repo_filter=args.repo if args.repo != "ns3" else None)
    if not bld["pass"]:
        return {
            "command": "red-verify",
            "repo": args.repo,
            "suite": args.suite,
            "pass": False,
            "reason": "Build failed during Red verification",
            "build": bld,
        }

    suite_res = run_suite(workdir, args.suite, timeout=args.timeout)
    # TDD Red succeeds ONLY if build passed and the target test FAILED
    red_ok = not suite_res["pass"] and not suite_res["timed_out"]
    return {
        "command": "red-verify",
        "timestamp": now_iso(),
        "repo": args.repo,
        "suite": args.suite,
        "pass": red_ok,
        "reason": "Confirmed TDD Red (build PASS, target test FAIL)"
        if red_ok
        else ("Target test timed out" if suite_res["timed_out"] else "Target test already PASSED; tighten Red test"),
        "build": bld,
        "test": suite_res,
    }


# ---------------------------------------------------------------------------
# Helper: NR standalone matrix in ephemeral worktree
# ---------------------------------------------------------------------------
def run_nr_standalone_matrix(workdir: Path, ledger: dict[str, Any]) -> dict[str, Any]:
    """Verify root + nr builds and passes standalone suites without aerospace."""
    tmp_base = Path(tempfile.mkdtemp(prefix="ns3-nr-matrix-"))
    wt_dir = tmp_base / "wt"
    nr_src = workdir / "contrib" / "nr"
    matrix_cfg = ledger["build_matrix"]["nr_standalone"]
    try:
        # Shared local clone from DEFAULT_ROOT into /tmp (avoids chained alternates and parent .git writes)
        rc, _, err = git(["clone", "--shared", "--no-tags", str(DEFAULT_ROOT), str(wt_dir)], tmp_base)
        if rc != 0:
            return {"pass": False, "error": f"Failed to create matrix clone: {err}"}

        # Copy current contrib/nr tree (including uncommitted edits if any) into wt/contrib/nr
        wt_nr = wt_dir / "contrib" / "nr"
        if wt_nr.exists():
            shutil.rmtree(wt_nr)
        shutil.copytree(
            nr_src,
            wt_nr,
            symlinks=True,
            ignore=shutil.ignore_patterns(".git", "__pycache__", "*.pyc"),
        )

        # Configure standalone root + nr without aerospace
        cmake_cmd = [
            "cmake",
            "-S",
            str(wt_dir),
            "-B",
            str(wt_dir / "cmake-cache"),
            "-G",
            "Ninja",
            "-DNS3_CCACHE=ON",
            *matrix_cfg["cmake_args"],
        ]
        cfg = run_cmd(cmake_cmd, cwd=wt_dir, timeout=600)
        if cfg["rc"] != 0:
            return {
                "pass": False,
                "stage": "configure",
                "output_tail": tail_lines(cfg["stdout"] + "\n" + cfg["stderr"], 60),
            }

        bld = run_cmd(["cmake", "--build", str(wt_dir / "cmake-cache"), "--target", "nr", "test-runner"], cwd=wt_dir, timeout=1800)
        if bld["rc"] != 0:
            return {
                "pass": False,
                "stage": "build",
                "output_tail": tail_lines(bld["stdout"] + "\n" + bld["stderr"], 60),
            }

        test_runner = next((wt_dir / "build" / "utils").glob("ns3*-test-runner*"), None)
        if not test_runner:
            return {"pass": False, "stage": "test", "error": "test-runner binary not found in matrix build"}

        suite_results: list[dict[str, Any]] = []
        all_ok = True
        for suite in matrix_cfg["suites"]:
            r = run_cmd([str(test_runner), f"--suite={suite}"], cwd=wt_dir, timeout=600)
            combined = (r["stdout"] + "\n" + r["stderr"]).strip()
            ok = r["rc"] == 0 and f"PASS {suite}" in combined
            if not ok:
                all_ok = False
            suite_results.append(
                {
                    "suite": suite,
                    "pass": ok,
                    "rc": r["rc"],
                    "elapsed_s": r["elapsed_s"],
                    "output_tail": "" if ok else tail_lines(combined, 40),
                }
            )
        return {
            "pass": all_ok,
            "configure_s": cfg["elapsed_s"],
            "build_s": bld["elapsed_s"],
            "suites": suite_results,
        }
    finally:
        shutil.rmtree(tmp_base, ignore_errors=True)


# ---------------------------------------------------------------------------
# Subcommand: module-gate
# ---------------------------------------------------------------------------
def cmd_module_gate(args: argparse.Namespace) -> dict[str, Any]:
    workdir = Path(args.workdir).resolve()
    ledger = load_ledger(Path(args.ledger))
    tdir = repo_dir(workdir, ledger, args.repo)
    repo_cfg = ledger["repos"][args.repo]

    checks: dict[str, Any] = {}
    all_pass = True

    # 1. Forbid main branch
    _, branch, _ = git(["rev-parse", "--abbrev-ref", "HEAD"], tdir)
    branch_ok = args.allow_main or branch != "main"
    checks["branch"] = {"current": branch, "pass": branch_ok}
    if not branch_ok:
        all_pass = False

    # 2. Immutable Test Lock (if manifest provided)
    if args.test_lock:
        tl_ns = argparse.Namespace(
            workdir=str(workdir),
            ledger=str(args.ledger),
            repo=args.repo,
            manifest=args.test_lock,
            mode="verify",
            allow_new_tests=args.allow_new_tests,
        )
        tl = cmd_test_lock(tl_ns)
        checks["test_lock"] = tl
        if not tl["pass"]:
            all_pass = False

    # 3. ASCII-only check on changed C++ lines
    if args.check_ascii:
        asc = check_ascii_diff(tdir, args.base_ref)
        checks["ascii"] = asc
        if not asc["pass"]:
            all_pass = False

    # 4. clang-format check (non-fatal skip if binary absent)
    if args.check_format:
        fmt = check_clang_format_diff(tdir, args.base_ref)
        checks["clang_format"] = fmt
        if not fmt["pass"]:
            all_pass = False

    # 5. Configure + Build
    if not args.skip_build:
        req_mods = ["nr", "aerospace"] if args.repo == "nr" else ([args.repo] if args.repo != "ns3" else [])
        cfg = ensure_configured(
            workdir,
            configure_args=worktree_configure_args(workdir, args.repo),
            force=args.reconfigure,
            required_modules=req_mods,
        )
        checks["configure"] = cfg
        if not cfg["pass"]:
            all_pass = False
            return {
                "command": "module-gate",
                "timestamp": now_iso(),
                "repo": args.repo,
                "workdir": str(workdir),
                "pass": False,
                "checks": checks,
            }
        targets = [args.repo, "test-runner"] if args.repo != "ns3" else ["test-runner"]
        bld = build_targets(workdir, targets=targets, repo_filter=args.repo if args.repo != "ns3" else None)
        checks["build"] = bld
        if not bld["pass"]:
            all_pass = False
            return {
                "command": "module-gate",
                "timestamp": now_iso(),
                "repo": args.repo,
                "workdir": str(workdir),
                "pass": False,
                "checks": checks,
            }

    # 6. Differential Test Run (baseline + extra suites)
    suites: list[str] = []
    if args.suites:
        suites = [s.strip() for s in args.suites.split(",") if s.strip()]
    else:
        suites = list(repo_cfg.get("baseline_suites", []))
    if args.extra_suites:
        for s in args.extra_suites.split(","):
            s = s.strip()
            if s and s not in suites:
                suites.append(s)

    suite_results: list[dict[str, Any]] = []
    failed_suites: list[str] = []
    for s in suites:
        sr = run_suite(workdir, s, timeout=args.timeout)
        suite_results.append(sr)
        if not sr["pass"]:
            failed_suites.append(s)
            all_pass = False
    checks["tests"] = {
        "pass": len(failed_suites) == 0,
        "total": len(suites),
        "passed": len(suites) - len(failed_suites),
        "failed": failed_suites,
        "results": suite_results,
    }

    # 7. Optional NR standalone build matrix check
    if args.check_matrix and args.repo == "nr":
        mtx = run_nr_standalone_matrix(workdir, ledger)
        checks["nr_standalone_matrix"] = mtx
        if not mtx["pass"]:
            all_pass = False

    return {
        "command": "module-gate",
        "timestamp": now_iso(),
        "repo": args.repo,
        "workdir": str(workdir),
        "pass": all_pass,
        "checks": checks,
    }


# ---------------------------------------------------------------------------
# Subcommand: integration-gate (Layer 3)
# ---------------------------------------------------------------------------
def cmd_integration_gate(args: argparse.Namespace) -> dict[str, Any]:
    workdir = Path(args.workdir).resolve()
    ledger_path = Path(args.ledger).resolve()
    ledger = load_ledger(ledger_path)
    full_cfg = ledger["build_matrix"]["full"]

    checks: dict[str, Any] = {}
    all_pass = True

    # 1. Submodule Lockstep
    if not args.skip_lockstep:
        ls_ns = argparse.Namespace(
            workdir=str(workdir),
            ledger=str(ledger_path),
            allow_main=False,
            allow_dirty=args.allow_dirty,
            allow_agent_branch=args.allow_agent_branch,
            skip_remote_check=args.skip_remote_check,
            strict_root_sync=args.strict_root_sync,
        )
        lockstep = cmd_submodule_lockstep(ls_ns)
        checks["submodule_lockstep"] = lockstep
        if not lockstep["pass"]:
            all_pass = False

    # 2. Configure + Full Build (ensure all 4 contrib modules are configured)
    if not args.skip_build:
        req_mods = [k for k in ledger.get("repos", {}) if k != "ns3"]
        cfg = ensure_configured(
            workdir,
            configure_args=full_cfg["configure_args"],
            force=args.reconfigure,
            required_modules=req_mods,
        )
        checks["configure"] = cfg
        if not cfg["pass"]:
            all_pass = False
            return {
                "command": "integration-gate",
                "timestamp": now_iso(),
                "workdir": str(workdir),
                "pass": False,
                "checks": checks,
            }
        targets = args.build_targets.split(",") if args.build_targets else None
        bld = build_targets(workdir, targets=targets)
        checks["build"] = bld
        if not bld["pass"]:
            all_pass = False
            return {
                "command": "integration-gate",
                "timestamp": now_iso(),
                "workdir": str(workdir),
                "pass": False,
                "checks": checks,
            }

    # 3. Run all 13 baseline suites across all 4 submodules
    suites = full_cfg["suites"]
    suite_results: list[dict[str, Any]] = []
    failed_suites: list[str] = []
    for s in suites:
        sr = run_suite(workdir, s, timeout=args.timeout)
        suite_results.append(sr)
        if not sr["pass"]:
            failed_suites.append(s)
            all_pass = False
    checks["tests"] = {
        "pass": len(failed_suites) == 0,
        "total": len(suites),
        "passed": len(suites) - len(failed_suites),
        "failed": failed_suites,
        "results": suite_results,
    }

    # 4. Optional NR standalone matrix check
    if args.with_nr_standalone:
        mtx = run_nr_standalone_matrix(workdir, ledger)
        checks["nr_standalone_matrix"] = mtx
        if not mtx["pass"]:
            all_pass = False

    # 5. Optional spec-manifest.lock generation
    if args.write_manifest and all_pass:
        _, root_sha, _ = git(["rev-parse", "HEAD"], workdir)
        sub_shas: dict[str, str] = {}
        for name, cfg_repo in ledger["repos"].items():
            if name == "ns3":
                continue
            _, s_sha, _ = git(["rev-parse", "HEAD"], workdir / cfg_repo["path"])
            sub_shas[name] = s_sha
        lstat = cmd_ledger_status(argparse.Namespace(ledger=str(ledger_path), milestone=None, repo=None))
        manifest = {
            "generated_at": now_iso(),
            "root_sha": root_sha,
            "submodules": sub_shas,
            "passed_suites": [r["suite"] for r in suite_results if r["pass"]],
            "nr_standalone_verified": bool(args.with_nr_standalone),
            "ledger_counts": lstat["counts"],
            "ledger_by_milestone": lstat["by_milestone"],
        }
        mpath = Path(args.write_manifest)
        if not mpath.is_absolute():
            mpath = workdir / mpath
        mpath.write_text(yaml.safe_dump(manifest, sort_keys=False), encoding="utf-8")
        checks["manifest_written"] = str(mpath)

    return {
        "command": "integration-gate",
        "timestamp": now_iso(),
        "workdir": str(workdir),
        "pass": all_pass,
        "checks": checks,
    }


def print_human(result: dict[str, Any]) -> None:
    status = "PASS" if result.get("pass") else "FAIL"
    print(f"[{status}] {result.get('command')} ({result.get('timestamp', '')})")
    cmd = result.get("command")
    if cmd == "ledger-status":
        print(f"  Total: {result['total_items']} | Counts: {result['counts']} | Ready now: {result['ready_count']}")
        for ms, c in result["by_milestone"].items():
            print(f"    {ms}: {c}")
    elif cmd == "submodule-lockstep":
        for name, info in result["repos"].items():
            mark = "OK" if info["pass"] else "FAIL"
            sha = info.get("sha", "")[:10]
            br = info.get("branch", "?")
            print(f"  [{mark}] {name:10s} branch={br:12s} sha={sha} violations={info.get('violations', [])}")
    elif cmd in ("module-gate", "integration-gate"):
        checks = result.get("checks", {})
        if "build" in checks:
            b = checks["build"]
            print(f"  Build: {'OK' if b['pass'] else 'FAIL'} ({b['elapsed_s']}s, warnings={b['warning_count']})")
        if "tests" in checks:
            t = checks["tests"]
            print(f"  Tests: {t['passed']}/{t['total']} PASS (failed={t['failed']})")
            for sr in t["results"]:
                print(f"    [{'PASS' if sr['pass'] else 'FAIL'}] {sr['suite']} ({sr['elapsed_s']}s)")
        if "nr_standalone_matrix" in checks:
            m = checks["nr_standalone_matrix"]
            print(f"  NR Standalone Matrix: {'OK' if m['pass'] else 'FAIL'}")
        if "ascii" in checks:
            a = checks["ascii"]
            print(f"  ASCII Check: {'OK' if a['pass'] else 'FAIL'} (violations={len(a.get('violations', []))})")
        if "test_lock" in checks:
            tl = checks["test_lock"]
            print(f"  Test Lock: {'OK' if tl['pass'] else 'FAIL'}")
    else:
        print(json.dumps(result, indent=2, ensure_ascii=False))


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="Deterministic 3GPP alignment gate for ns-3 NTN.")
    p.add_argument("--ledger", default=str(DEFAULT_LEDGER), help="Path to spec-ledger.yaml")
    p.add_argument("--workdir", default=str(DEFAULT_ROOT), help="Path to ns-3 root or worktree")
    p.add_argument("--human", action="store_true", help="Print compact human-readable summary instead of JSON")

    sub = p.add_subparsers(dest="subcmd", required=True)

    p_ls = sub.add_parser("ledger-status", help="Show spec-ledger progress and DAG-ready items")
    p_ls.add_argument("--milestone", default=None)
    p_ls.add_argument("--repo", default=None)

    sub.add_parser("ledger-export", help="Export full spec-ledger.yaml as JSON")

    p_lu = sub.add_parser("ledger-update", help="Update a ledger item's status/commit/audit_status")
    p_lu.add_argument("--item-id", required=True)
    p_lu.add_argument("--status", choices=["open", "in_progress", "verified", "needs_human"], default=None)
    p_lu.add_argument("--commit", default=None)
    p_lu.add_argument("--audit-status", choices=["pending", "approved", "rejected"], default=None)

    p_la = sub.add_parser("ledger-append", help="Append a newly discovered defect item to spec-ledger.yaml")
    p_la.add_argument("--item-json", default=None)
    p_la.add_argument("--item-file", default=None)

    p_ps = sub.add_parser("promote-submodule", help="Merge verified agent/* branch into submodule develop (--no-ff)")
    p_ps.add_argument("--repo", required=True)
    p_ps.add_argument("--branch", required=True)
    p_ps.add_argument("--message", default=None)
    p_ps.add_argument("--push", action="store_true")
    p_ps.add_argument("--delete-branch", action="store_true")

    p_sr = sub.add_parser("sync-root", help="Run Layer 3 gate and sync root develop submodule pointers")
    p_sr.add_argument("--message", default=None)
    p_sr.add_argument("--push", action="store_true")
    p_sr.add_argument("--tag", default=None, help="Optional annotated tag for root ns3 (e.g. ns3-ntn-v0.1.0-m0)")
    p_sr.add_argument("--sub-tag", default=None, help="Optional annotated tag for submodules (e.g. v0.1.0-m0-p0fix)")
    p_sr.add_argument("--with-nr-standalone", action="store_true")
    p_sr.add_argument("--write-manifest", default=None)
    p_sr.add_argument("--build-targets", default="aerospace,nr,nb-iot,emtc,test-runner")
    p_sr.add_argument("--skip-build", action="store_true")
    p_sr.add_argument("--timeout", type=int, default=600)

    p_sl = sub.add_parser("submodule-lockstep", help="Verify submodule branch, cleanliness, and remote push state")
    p_sl.add_argument("--allow-main", action="store_true")
    p_sl.add_argument("--allow-dirty", action="store_true")
    p_sl.add_argument("--allow-agent-branch", action="store_true")
    p_sl.add_argument("--skip-remote-check", action="store_true")
    p_sl.add_argument("--strict-root-sync", action="store_true")

    p_tl = sub.add_parser("test-lock", help="Record or verify Immutable Test Lock SHA-256 manifest")
    p_tl.add_argument("--repo", required=True)
    p_tl.add_argument("--manifest", required=True)
    p_tl.add_argument("--mode", choices=["record", "verify"], required=True)
    p_tl.add_argument("--allow-new-tests", action="store_true")

    p_rv = sub.add_parser("red-verify", help="Verify TDD Red state (build PASS and target suite FAIL)")
    p_rv.add_argument("--repo", required=True)
    p_rv.add_argument("--suite", required=True)
    p_rv.add_argument("--timeout", type=int, default=600)

    p_mg = sub.add_parser("module-gate", help="Run Layer 1/2 atomic deterministic module gate")
    p_mg.add_argument("--repo", required=True)
    p_mg.add_argument("--suites", default=None, help="Comma-separated override suites (defaults to baseline_suites)")
    p_mg.add_argument("--extra-suites", default=None, help="Additional comma-separated suites appended to baseline")
    p_mg.add_argument("--test-lock", default=None, help="Path to test-lock manifest JSON to enforce")
    p_mg.add_argument("--allow-new-tests", action="store_true")
    p_mg.add_argument("--allow-main", action="store_true")
    p_mg.add_argument("--base-ref", default="origin/develop")
    p_mg.add_argument("--no-check-ascii", dest="check_ascii", action="store_false", default=True)
    p_mg.add_argument("--check-format", action="store_true")
    p_mg.add_argument("--check-matrix", action="store_true")
    p_mg.add_argument("--skip-build", action="store_true")
    p_mg.add_argument("--reconfigure", action="store_true")
    p_mg.add_argument("--timeout", type=int, default=600)

    p_ig = sub.add_parser("integration-gate", help="Run Layer 3 full root integration gate")
    p_ig.add_argument("--skip-lockstep", action="store_true")
    p_ig.add_argument("--allow-dirty", action="store_true")
    p_ig.add_argument("--allow-agent-branch", action="store_true")
    p_ig.add_argument("--skip-remote-check", action="store_true")
    p_ig.add_argument("--strict-root-sync", action="store_true")
    p_ig.add_argument("--skip-build", action="store_true")
    p_ig.add_argument("--reconfigure", action="store_true")
    p_ig.add_argument("--build-targets", default=None, help="Optional comma-separated build targets instead of full build")
    p_ig.add_argument("--with-nr-standalone", action="store_true")
    p_ig.add_argument("--write-manifest", default=None, help="Write verified lockfile (e.g. spec-manifest.lock)")
    p_ig.add_argument("--timeout", type=int, default=600)

    return p


def main() -> int:
    parser = build_parser()
    args = parser.parse_args()
    dispatch = {
        "ledger-status": cmd_ledger_status,
        "ledger-export": cmd_ledger_export,
        "ledger-update": cmd_ledger_update,
        "ledger-append": cmd_ledger_append,
        "promote-submodule": cmd_promote_submodule,
        "sync-root": cmd_sync_root,
        "submodule-lockstep": cmd_submodule_lockstep,
        "test-lock": cmd_test_lock,
        "red-verify": cmd_red_verify,
        "module-gate": cmd_module_gate,
        "integration-gate": cmd_integration_gate,
    }
    try:
        result = dispatch[args.subcmd](args)
    except Exception as exc:
        result = {"command": args.subcmd, "timestamp": now_iso(), "pass": False, "error": str(exc)}

    if args.human:
        print_human(result)
    else:
        print(json.dumps(result, indent=2, ensure_ascii=False))
    return 0 if result.get("pass") else 1


if __name__ == "__main__":
    sys.exit(main())
