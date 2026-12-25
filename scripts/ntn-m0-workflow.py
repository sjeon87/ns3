"""Autonomous M0 P0 3GPP Standards Alignment Loop for `run_workflow`.

Orchestrates parallel Layer 2 RAT modules (nr, nb-iot, emtc) in physically
isolated git worktrees so concurrent ns-3 CMake builds never collide on
`.lock-ns3_*`, enforcing:
  1. SPEC-LOCK (Red Agent): TDD failing test citing exact 3GPP clause
  2. Immutable Test Lock: SHA-256 manifest of test/ recorded by ntn-gate.py
  3. IMPLEMENT (Green Agent): production-only fix, up to K=3 deterministic gate retries
  4. ADVERSARIAL AUDIT: fresh-context Auditor Agent, up to R=2 review cycles
  5. PROMOTE or ESCALATE: preserve branch, update spec-ledger.yaml, never push to main

Usage via `run_workflow`:
  ScriptPath: "/Users/jeon/sw-projects/ns3/scripts/ntn-m0-workflow.py"
  Args (all optional):
    milestone: "M0"
    repos: ["nr", "nb-iot", "emtc"]
    item_ids: []                # optional explicit list of ledger item IDs
    max_items_per_repo: 1       # 0 = all open ready items in milestone
    max_gate_retries: 3         # K
    max_audit_retries: 2        # R
    max_tokens_per_item: 4000000
    max_seconds_per_item: 1800
    check_nr_matrix: true
    dry_run: false
"""

from __future__ import annotations

import asyncio
import json
import os
import shutil
import subprocess
import tempfile
from pathlib import Path

# ---------------------------------------------------------------------------
# Configuration from workflow Args
# ---------------------------------------------------------------------------
cfg_args = globals().get("args", {}) or {}
ROOT = Path(WORKSPACES[0]).resolve()
LEDGER_PATH = ROOT / "spec-ledger.yaml"
GATE_SCRIPT = ROOT / "scripts" / "ntn-gate.py"

MILESTONE = cfg_args.get("milestone", "M0")
TARGET_REPOS = cfg_args.get("repos", ["nr", "nb-iot", "emtc"])
EXPLICIT_ITEM_IDS = set(cfg_args.get("item_ids", []) or [])
MAX_ITEMS_PER_REPO = int(cfg_args.get("max_items_per_repo", 1))
MAX_GATE_RETRIES = int(cfg_args.get("max_gate_retries", 3))
MAX_AUDIT_RETRIES = int(cfg_args.get("max_audit_retries", 2))
MAX_TOKENS_PER_ITEM = int(cfg_args.get("max_tokens_per_item", 15_000_000))
MAX_SECONDS_PER_ITEM = int(cfg_args.get("max_seconds_per_item", 2400))
CHECK_NR_MATRIX = bool(cfg_args.get("check_nr_matrix", True))
RESUME_EXISTING = bool(cfg_args.get("resume_existing_branches", False))
INCLUDE_NEEDS_HUMAN = bool(cfg_args.get("include_needs_human", False))
DRY_RUN = bool(cfg_args.get("dry_run", False))

LEDGER_LOCK = asyncio.Lock()

# ---------------------------------------------------------------------------
# JSON Schemas for Structured Agent Responses
# ---------------------------------------------------------------------------
RED_SCHEMA = {
    "type": "object",
    "properties": {
        "status": {"type": "string", "enum": ["ready", "ambiguous", "blocked"]},
        "suite": {"type": "string"},
        "test_files": {"type": "array", "items": {"type": "string"}},
        "commit_sha": {"type": "string"},
        "summary": {"type": "string"},
    },
    "required": ["status", "suite", "test_files", "summary"],
}

GREEN_SCHEMA = {
    "type": "object",
    "properties": {
        "status": {"type": "string", "enum": ["implemented", "needs_human", "blocked"]},
        "modified_files": {"type": "array", "items": {"type": "string"}},
        "commit_sha": {"type": "string"},
        "summary": {"type": "string"},
    },
    "required": ["status", "modified_files", "summary"],
}

AUDIT_SCHEMA = {
    "type": "object",
    "properties": {
        "approved": {"type": "boolean"},
        "escalate_to_human": {"type": "boolean"},
        "cheating_or_shortcut_detected": {"type": "boolean"},
        "findings": {"type": "array", "items": {"type": "string"}},
        "feedback": {"type": "string"},
    },
    "required": ["approved", "escalate_to_human", "cheating_or_shortcut_detected", "findings", "feedback"],
}


# ---------------------------------------------------------------------------
# Synchronous Shell Helpers (run via asyncio.to_thread so parallel repos stay concurrent)
# ---------------------------------------------------------------------------
def _run_sync(cmd: list[str], cwd: Path, timeout: int = 1800) -> tuple[int, str, str]:
    proc = subprocess.run(cmd, cwd=str(cwd), capture_output=True, text=True, timeout=timeout)
    return proc.returncode, proc.stdout, proc.stderr


async def run_shell(cmd: list[str], cwd: Path, timeout: int = 1800) -> tuple[int, str, str]:
    return await asyncio.to_thread(_run_sync, cmd, cwd, timeout)


async def run_gate(gate_args: list[str], workdir: Path, timeout: int = 1800) -> dict:
    cmd = ["python3", str(GATE_SCRIPT), "--ledger", str(LEDGER_PATH), "--workdir", str(workdir), *gate_args]
    rc, out, err = await run_shell(cmd, cwd=workdir, timeout=timeout)
    try:
        data = json.loads(out)
    except Exception:
        data = {"pass": rc == 0, "rc": rc, "stdout": out[-4000:], "stderr": err[-4000:]}
    return data


async def load_ledger() -> dict:
    res = await run_gate(["ledger-export"], ROOT, timeout=60)
    if not res.get("pass") or "ledger" not in res:
        raise RuntimeError(f"Failed loading ledger via ntn-gate.py: {res}")
    return res["ledger"]


async def update_ledger_item(item_id: str, updates: dict) -> None:
    async with LEDGER_LOCK:
        cmd_args = ["ledger-update", "--item-id", item_id]
        if "status" in updates and updates["status"] is not None:
            cmd_args.extend(["--status", str(updates["status"])])
        if "commit" in updates:
            cmd_args.extend(["--commit", "null" if updates["commit"] is None else str(updates["commit"])])
        if "audit_status" in updates and updates["audit_status"] is not None:
            cmd_args.extend(["--audit-status", str(updates["audit_status"])])
        res = await run_gate(cmd_args, ROOT, timeout=60)
        if not res.get("pass"):
            raise RuntimeError(f"Failed updating ledger item {item_id}: {res}")


# ---------------------------------------------------------------------------
# Isolated Sandbox-Safe Workspace Lifecycle per Repo Worker (/tmp/wt-ns3-ntn)
# ---------------------------------------------------------------------------
async def setup_item_worktree(repo: str, item: dict, ledger: dict) -> tuple[Path, Path, str, str | None]:
    wt_cfg = ledger["convergence_policy"].get("worktree_root", "/tmp/wt-ns3-ntn")
    wt_base = Path(wt_cfg) if Path(wt_cfg).is_absolute() else (ROOT / wt_cfg).resolve()
    wt_base.mkdir(parents=True, exist_ok=True)
    wt_dir = wt_base / f"wt-{item['id']}"
    sub_rel = ledger["repos"][repo]["path"]
    sub_main = ROOT / sub_rel
    base_branch = ledger["repos"][repo]["integration_branch"]
    issue_num = item["issue"].split("#")[-1]
    branch_name = f"agent/{repo}-i{issue_num}-{item['id']}"

    if wt_dir.exists():
        shutil.rmtree(wt_dir, ignore_errors=True)

    # Check whether an existing agent branch has >=2 commits ahead of base_branch (Red + Green)
    resume_red_sha: str | None = None
    if RESUME_EXISTING:
        rc_ref, _, _ = await run_shell(["git", "-C", str(sub_main), "rev-parse", "--verify", f"refs/heads/{branch_name}"], ROOT)
        if rc_ref == 0:
            rc_list, rev_out, _ = await run_shell(
                ["git", "-C", str(sub_main), "rev-list", "--reverse", f"{base_branch}..{branch_name}"],
                ROOT,
            )
            commits = [c.strip() for c in rev_out.splitlines() if c.strip()] if rc_list == 0 else []
            if len(commits) >= 2:
                resume_red_sha = commits[0]

    # Local --shared clones under /tmp keep .git completely inside /tmp so sandboxed
    # workflow agents can build, test, and commit with zero parent .git/modules writes.
    rc, _, err = await run_shell(["git", "clone", "--shared", "--no-tags", str(ROOT), str(wt_dir)], wt_base)
    if rc != 0:
        raise RuntimeError(f"Failed creating isolated root clone {wt_dir}: {err}")

    target_sub_wt = wt_dir / sub_rel
    if target_sub_wt.exists():
        shutil.rmtree(target_sub_wt)
    clone_branch = branch_name if resume_red_sha else base_branch
    rc, _, err = await run_shell(
        ["git", "clone", "--shared", "--no-tags", "--branch", clone_branch, str(sub_main), str(target_sub_wt)],
        wt_dir,
    )
    if rc != 0:
        raise RuntimeError(f"Failed cloning submodule {sub_main} into {target_sub_wt}: {err}")

    if resume_red_sha:
        # Ensure base_branch ref also exists locally inside the resumed clone for git diff
        await run_shell(["git", "fetch", str(sub_main), f"{base_branch}:refs/heads/{base_branch}"], target_sub_wt)
    else:
        rc, _, err = await run_shell(["git", "checkout", "-B", branch_name], target_sub_wt)
        if rc != 0:
            raise RuntimeError(f"Failed creating branch {branch_name}: {err}")

    # NR requires contrib/aerospace present for full NTN tests
    if repo == "nr":
        aero_wt = wt_dir / "contrib" / "aerospace"
        if aero_wt.exists():
            shutil.rmtree(aero_wt)
        rc, _, err = await run_shell(
            ["git", "clone", "--shared", "--no-tags", "--branch", "develop", str(ROOT / "contrib/aerospace"), str(aero_wt)],
            wt_dir,
        )
        if rc != 0:
            raise RuntimeError(f"Failed cloning aerospace into {aero_wt}: {err}")

    return wt_dir, target_sub_wt, branch_name, resume_red_sha


async def sync_and_cleanup_worktree(repo: str, wt_dir: Path, sub_wt: Path, branch_name: str, ledger: dict) -> bool:
    """Fetch agent branch commits back into parent contrib/<repo>, then remove /tmp clone."""
    sub_main = ROOT / ledger["repos"][repo]["path"]
    fetched = False
    if sub_wt.is_dir():
        rc, _, err = await run_shell(
            ["git", "-C", str(sub_main), "fetch", str(sub_wt), f"{branch_name}:refs/heads/{branch_name}"],
            ROOT,
        )
        fetched = rc == 0
        if not fetched:
            log(f"[{repo}] Warning: failed fetching {branch_name} back into {sub_main}: {err}")
    if fetched:
        shutil.rmtree(wt_dir, ignore_errors=True)
    else:
        log(f"[{repo}] Preserving {wt_dir} because branch fetch failed")
    return fetched


# ---------------------------------------------------------------------------
# Atomic Inner Loop: SPEC-LOCK -> IMPLEMENT + GATE -> ADVERSARIAL AUDIT
# ---------------------------------------------------------------------------
async def run_atomic_item(item: dict, ledger: dict) -> dict:
    item_id = item["id"]
    repo = item["repo"]
    primary_suite = (item.get("test_suites") or ledger["repos"][repo]["baseline_suites"])[0]
    spec_refs_str = ", ".join(item.get("spec_refs", []))
    files_str = ", ".join(item.get("files", []))

    log(f"[{item_id}] Starting atomic loop ({repo} / {item['issue']} #{item.get('issue_item')})")
    await update_ledger_item(item_id, {"status": "in_progress"})

    wt_dir, sub_wt, branch_name, resume_red_sha = await setup_item_worktree(repo, item, ledger)
    manifest_dir = Path(tempfile.mkdtemp(prefix=f"ntn-lock-{item_id}-"))
    lock_manifest = manifest_dir / "test-lock.json"

    async def execute_inner(scope) -> dict:
        base_branch = ledger["repos"][repo]["integration_branch"]
        _, base_sha_out, _ = await run_shell(["git", "rev-parse", base_branch], sub_wt)
        base_sha = base_sha_out.strip()

        already_implemented = False
        if resume_red_sha:
            # Verify resumed branch respects Red test-only + Green no-test-edit invariants
            _, red_changed_out, _ = await run_shell(["git", "diff", "--name-only", f"{base_sha}..{resume_red_sha}"], sub_wt)
            illegal_red = [
                f for f in red_changed_out.splitlines() if f and not (f.startswith("test/") or f == "CMakeLists.txt")
            ]
            _, green_test_touch, _ = await run_shell(["git", "diff", "--name-only", f"{resume_red_sha}..HEAD", "--", "test/"], sub_wt)
            if illegal_red or green_test_touch.strip():
                return {
                    "outcome": "needs_human",
                    "reason": f"Resumed branch violated test boundaries (illegal_red={illegal_red}, green_test_touch={green_test_touch.strip()})",
                }
            red_sha = resume_red_sha
            red_suite = primary_suite
            lock_rec = await run_gate(
                ["test-lock", "--repo", repo, "--manifest", str(lock_manifest), "--mode", "record"],
                wt_dir,
            )
            if not lock_rec.get("pass"):
                return {"outcome": "needs_human", "reason": f"Failed to record resumed test lock: {lock_rec}"}
            already_implemented = True
            log(f"[{item_id}] Resuming existing branch {branch_name} at Gate + Auditor (red_sha={red_sha[:10]})")
        else:
            # 1. SPEC-LOCK (Red Agent)
            red_prompt = (
                f"SPEC-LOCK (TDD Red) for {item_id} in isolated worktree {wt_dir}.\n"
                f"Target submodule path: {sub_wt} (branch {branch_name}).\n"
                f"Issue: {item['issue']} item #{item.get('issue_item')}: {item['title']}\n"
                f"3GPP References: {spec_refs_str}\n"
                f"Affected production files (READ ONLY for you): {files_str}\n\n"
                "STRICT RULES:\n"
                "1. You may ONLY create or edit files under `test/` inside the target submodule.\n"
                "2. DO NOT edit any file under `model/`, `helper/`, or `CMakeLists.txt` (except adding a new test file to TEST_SOURCES if required).\n"
                "3. Follow ns-3 AGENTS.md style: ASCII-only in comments/Doxygen, Javadoc /** ... */ with @ tags.\n"
                "4. Read the affected production files first to confirm the exact bug, then write a concise, deterministic test in `test/` reproducing the 3GPP violation.\n"
                "   Prefer adding a focused TestCase to the existing test suite so no CMakeLists.txt edit is needed.\n"
                "   Ensure your test cleans up ns-3 objects (`Dispose()` / `Simulator::Destroy()`) via RAII before stack mocks go out of scope so assertion failures exit cleanly without SIGSEGV.\n"
                f"5. Verify TDD Red by running:\n"
                f"   python3 {GATE_SCRIPT} --workdir {wt_dir} red-verify --repo {repo} --suite {primary_suite}\n"
                "   It MUST return pass=true (build succeeds AND target test fails cleanly with exit code 1, NOT SIGSEGV).\n"
                "   If running `./ns3` directly, set `CCACHE_TEMPDIR=/tmp/ns3-ccache-tmp CCACHE_READONLY=1`.\n"
                "6. NEVER run `lldb` or `gdb` (they hang indefinitely in the macOS sandbox); diagnose failures with `test-runner --suite=... --verbose` or `NS_LOG`.\n"
                f"7. Commit your test in {sub_wt} on branch {branch_name} (present-tense imperative, <=72 chars, no body). NEVER push to main.\n"
                "8. Return the JSON result via finish."
            )
            red_res = await agent(red_prompt, schema=RED_SCHEMA, role=f"Red {item_id}")
            if red_res["status"] != "ready":
                return {"outcome": "needs_human", "reason": f"Red agent {red_res['status']}: {red_res['summary']}"}

            # Auto-commit if Red Agent left clean test-only edits uncommitted
            _, dirty_red, _ = await run_shell(["git", "status", "--porcelain"], sub_wt)
            if dirty_red.strip():
                await run_shell(["git", "add", "test", "CMakeLists.txt"], sub_wt)
                await run_shell(["git", "commit", "-m", f"{repo}: Add TDD Red test for {item_id}"], sub_wt)

            # Verify Red Agent committed and touched ONLY test/ (or CMakeLists.txt)
            _, red_sha_out, _ = await run_shell(["git", "rev-parse", "HEAD"], sub_wt)
            red_sha = red_sha_out.strip()
            if red_sha == base_sha:
                return {"outcome": "needs_human", "reason": "Red agent made no commit on agent branch"}
            _, red_changed_out, _ = await run_shell(["git", "diff", "--name-only", f"{base_sha}..{red_sha}"], sub_wt)
            illegal_red_files = [
                f for f in red_changed_out.splitlines() if f and not (f.startswith("test/") or f == "CMakeLists.txt")
            ]
            if illegal_red_files:
                return {"outcome": "needs_human", "reason": f"Red agent edited non-test files: {illegal_red_files}"}

            # Deterministic TDD Red verification + Immutable Test Lock capture
            red_suite = red_res["suite"]
            red_gate = await run_gate(["red-verify", "--repo", repo, "--suite", red_suite], wt_dir)
            if not red_gate.get("pass"):
                return {"outcome": "needs_human", "reason": f"Red gate failed to confirm failing test: {red_gate.get('reason')}"}

            lock_rec = await run_gate(
                ["test-lock", "--repo", repo, "--manifest", str(lock_manifest), "--mode", "record"],
                wt_dir,
            )
            if not lock_rec.get("pass"):
                return {"outcome": "needs_human", "reason": f"Failed to record test lock: {lock_rec}"}

        # 2. IMPLEMENT (Green Agent) + DETERMINISTIC GATE + ADVERSARIAL AUDIT
        green_standing = (
            f"You are the Green Implementer for {item_id} in isolated worktree {wt_dir}.\n"
            f"Target submodule path: {sub_wt} (branch {branch_name}).\n"
            f"Issue: {item['issue']} item #{item.get('issue_item')}: {item['title']}\n"
            f"3GPP References: {spec_refs_str}\n"
            f"Target production files: {files_str}\n\n"
            "STRICT RULES:\n"
            "1. NEVER modify, weaken, or delete ANY file under `test/` (enforced by Immutable Test Lock).\n"
            "2. Fix the root cause faithfully per 3GPP specifications. No hardcoding, shortcuts, or oracle bypasses.\n"
            "3. Follow ns-3 AGENTS.md: ASCII-only in comments/Doxygen, Javadoc /** ... */ with @ tags.\n"
            f"4. Build and test using `python3 {GATE_SCRIPT} --workdir {wt_dir} module-gate --repo {repo}` (or set `CCACHE_TEMPDIR=/tmp/ns3-ccache-tmp CCACHE_READONLY=1` if running `./ns3` directly).\n"
            "5. NEVER run `lldb` or `gdb` (hangs indefinitely in macOS sandbox); use `test-runner --suite=... --verbose` or `NS_LOG`.\n"
            "6. Commit your production fix on the current agent branch (present-tense imperative, <=72 chars, no body).\n"
            "7. NEVER checkout or push to `main`."
        )
        green = None
        try:
            audit_feedback = ""
            for audit_round in range(1, MAX_AUDIT_RETRIES + 1):
                gate_passed = False
                last_gate: dict = {}
                for attempt in range(1, MAX_GATE_RETRIES + 1):
                    skip_green_turn = already_implemented and audit_round == 1 and attempt == 1
                    if not skip_green_turn:
                        if green is None:
                            green = agent(green_standing, role=f"Green {item_id}")
                        if audit_round == 1 and attempt == 1:
                            turn_prompt = (
                                f"Implement the 3GPP-compliant fix for {item_id} so test suite `{red_suite}` "
                                f"and all baseline suites of `{repo}` pass without touching `test/`."
                            )
                        elif attempt == 1 and audit_feedback:
                            turn_prompt = (
                                f"Adversarial Auditor rejected the previous fix (round {audit_round - 1}).\n"
                                f"Address every finding below faithfully without modifying `test/`:\n{audit_feedback}"
                            )
                        else:
                            turn_prompt = (
                                f"Deterministic Gate FAILED (attempt {attempt - 1}/{MAX_GATE_RETRIES}).\n"
                                f"Fix all errors below without touching `test/`:\n"
                                f"{json.dumps(last_gate, indent=2, ensure_ascii=False)[:8000]}"
                            )

                        g_res = await green(turn_prompt, schema=GREEN_SCHEMA)
                        if g_res["status"] != "implemented":
                            return {"outcome": "needs_human", "reason": f"Green agent {g_res['status']}: {g_res['summary']}"}

                        # Ensure any uncommitted production edits are committed before gate/audit diff
                        _, dirty_green, _ = await run_shell(["git", "status", "--porcelain"], sub_wt)
                        if dirty_green.strip():
                            await run_shell(["git", "add", "-A"], sub_wt)
                            await run_shell(["git", "commit", "-m", f"{repo}: Fix {item_id} per 3GPP spec"], sub_wt)

                    gate_cmd = [
                        "module-gate",
                        "--repo",
                        repo,
                        "--extra-suites",
                        red_suite,
                        "--test-lock",
                        str(lock_manifest),
                        "--base-ref",
                        red_sha,
                    ]
                    if repo == "nr" and CHECK_NR_MATRIX:
                        gate_cmd.append("--check-matrix")

                    last_gate = await run_gate(gate_cmd, wt_dir)
                    if last_gate.get("pass"):
                        gate_passed = True
                        break
                    log(f"[{item_id}] Gate failed on audit_round={audit_round} attempt={attempt}")

                if not gate_passed:
                    return {
                        "outcome": "needs_human",
                        "reason": f"Deterministic gate failed after {MAX_GATE_RETRIES} attempts",
                        "gate_summary": last_gate.get("checks", {}).get("tests", {}),
                    }

                # 3. ADVERSARIAL AUDIT (Fresh context — zero shared history with Green Agent)
                _, diff_text, _ = await run_shell(["git", "diff", f"{red_sha}..HEAD"], sub_wt)
                _, test_diff, _ = await run_shell(["git", "diff", f"{base_branch}..{red_sha}"], sub_wt)
                auditor_prompt = (
                    f"ADVERSARIAL 3GPP AUDIT for {item_id} (round {audit_round}/{MAX_AUDIT_RETRIES}).\n"
                    f"Submodule: {sub_wt} | Branch: {branch_name}\n"
                    f"Issue: {item['issue']} item #{item.get('issue_item')}: {item['title']}\n"
                    f"3GPP References: {spec_refs_str}\n\n"
                    "Inspect the Red test diff and Green production diff below (and inspect source files in the worktree as needed).\n"
                    "The Deterministic Gate has ALREADY built and passed all test suites; if you inspect test output, run `./build/utils/ns3-dev-test-runner-default --suite=<suite> --verbose` directly (do NOT run `./test.py` without `-n`).\n"
                    "NEVER run `lldb` or `gdb` (hangs in macOS sandbox). Do not modify files.\n"
                    "Reject if you detect ANY of:\n"
                    "- Reward hacking, test-case hardcoding, magic-number bypass, or live oracle shortcut\n"
                    "- Incomplete fix leaving dead attributes or broken edge cases vs the cited 3GPP clause\n"
                    "- Violations of ns-3 AGENTS.md (non-ASCII symbols in comments/Doxygen, broken build modularity)\n\n"
                    f"--- RED TEST DIFF (vs develop) ---\n{test_diff[:12000]}\n\n"
                    f"--- GREEN PRODUCTION DIFF (vs red_sha) ---\n{diff_text[:20000]}\n\n"
                    "Return your verdict JSON via finish."
                )
                audit_res = await agent(auditor_prompt, schema=AUDIT_SCHEMA, role=f"Auditor {item_id} R{audit_round}")
                if audit_res["approved"] and not audit_res["cheating_or_shortcut_detected"]:
                    _, head_sha_out, _ = await run_shell(["git", "rev-parse", "HEAD"], sub_wt)
                    return {
                        "outcome": "verified",
                        "branch": branch_name,
                        "commit": head_sha_out.strip(),
                        "audit_rounds": audit_round,
                        "tokens": tokens_used(scope),
                    }
                if audit_res["escalate_to_human"]:
                    return {
                        "outcome": "needs_human",
                        "branch": branch_name,
                        "reason": f"Auditor escalated: {audit_res['feedback']}",
                        "findings": audit_res["findings"],
                    }
                audit_feedback = f"Findings: {audit_res['findings']}\nFeedback: {audit_res['feedback']}"
                log(f"[{item_id}] Auditor rejected round {audit_round}: {audit_res['findings']}")

            return {
                "outcome": "needs_human",
                "branch": branch_name,
                "reason": f"Adversarial audit rejected after {MAX_AUDIT_RETRIES} rounds: {audit_feedback}",
            }
        finally:
            if green is not None:
                del green

    try:
        result = await with_budget(
            execute_inner,
            max_tokens=MAX_TOKENS_PER_ITEM,
            max_agents=2 + MAX_AUDIT_RETRIES,
            max_seconds=MAX_SECONDS_PER_ITEM,
        )
    except BudgetExceeded as exc:
        result = {"outcome": "needs_human", "branch": branch_name, "reason": f"Budget exceeded: {exc}"}
    except Exception as exc:
        result = {"outcome": "needs_human", "branch": branch_name, "reason": f"Unhandled error: {exc}"}
    finally:
        await sync_and_cleanup_worktree(repo, wt_dir, sub_wt, branch_name, ledger)
        shutil.rmtree(manifest_dir, ignore_errors=True)

    # Record outcome in spec-ledger.yaml
    if result["outcome"] == "verified":
        await update_ledger_item(
            item_id,
            {"status": "verified", "commit": result.get("commit"), "audit_status": "approved"},
        )
        log(f"[{item_id}] VERIFIED on branch {branch_name} ({str(result.get('commit', ''))[:10]})")
    else:
        await update_ledger_item(
            item_id,
            {"status": "needs_human", "audit_status": "rejected"},
        )
        log(f"[{item_id}] ESCALATED (needs-human): {result.get('reason')}")
    return {"id": item_id, "repo": repo, **result}


# ---------------------------------------------------------------------------
# Entrypoint (Top-Level Await)
# ---------------------------------------------------------------------------
phase("Plan & DAG Queue")
ledger = await load_ledger()
status_by_id = {it["id"]: it.get("status", "open") for it in ledger.get("items", [])}

repo_queues: dict[str, list[dict]] = {r: [] for r in TARGET_REPOS}
for it in ledger.get("items", []):
    if it.get("milestone") != MILESTONE:
        continue
    if it.get("repo") not in repo_queues:
        continue
    if EXPLICIT_ITEM_IDS and it["id"] not in EXPLICIT_ITEM_IDS:
        continue
    allowed_statuses = {"open", "needs_human"} if INCLUDE_NEEDS_HUMAN else {"open"}
    if it.get("status") not in allowed_statuses:
        continue
    deps = it.get("depends_on") or []
    if not all(status_by_id.get(d) == "verified" for d in deps):
        continue
    if MAX_ITEMS_PER_REPO > 0 and len(repo_queues[it["repo"]]) >= MAX_ITEMS_PER_REPO:
        continue
    repo_queues[it["repo"]].append(it)

active_repos = [(r, q) for r, q in repo_queues.items() if q]
log(f"Milestone={MILESTONE} | Active repos={len(active_repos)} | DryRun={DRY_RUN}")
for r, q in active_repos:
    log(f"  {r}: {[it['id'] for it in q]}")

if DRY_RUN or not active_repos:
    summary = {
        "dry_run": DRY_RUN,
        "milestone": MILESTONE,
        "planned": {r: [it["id"] for it in q] for r, q in active_repos},
    }
    print(json.dumps(summary, indent=2))
else:
    phase(f"Layer 2 Parallel Execution ({MILESTONE})")

    async def run_repo_pipeline(entry: tuple[str, list[dict]]) -> list[dict]:
        repo_name, items = entry
        log(f"Starting pipeline for repo '{repo_name}' ({len(items)} item(s))")
        return await pipeline(items, lambda it: run_atomic_item(it, ledger))

    nested_results = await parallel(active_repos, run_repo_pipeline)
    flat_results = [r for group in nested_results for r in group]

    phase("Summary")
    verified = [r for r in flat_results if r["outcome"] == "verified"]
    escalated = [r for r in flat_results if r["outcome"] != "verified"]
    log(f"Completed: {len(verified)} verified, {len(escalated)} escalated (needs-human)")
    log(f"Total workflow tokens: {tokens_used()['total_tokens']}")
    print(
        json.dumps(
            {
                "milestone": MILESTONE,
                "verified": verified,
                "escalated": escalated,
                "tokens": tokens_used(),
            },
            indent=2,
            ensure_ascii=False,
        )
    )
