"""Full Outer + Inner Autonomous 3GPP Standards Convergence Loop (`run_workflow`).

Implements the complete two-level convergence architecture across ns-3 root +
4 contrib submodules (aerospace, nr, nb-iot, emtc):

  [OUTER LOOP: Milestone M0 -> M1 -> M2 -> M3]
    1. Bottom-Up Layer Execution (Layer 0 -> Layer 1 -> Layer 2 parallel)
       - Within each repo, items execute sequentially (`pipeline`) with
         immediate `--no-ff` promotion into submodule `develop` so subsequent
         items build on the updated Green `develop` without merge conflicts.
       - Across Layer 2 RAT repos (nr, nb-iot, emtc), pipelines execute in
         parallel in physically isolated `/tmp/wt-ns3-ntn/wt-<id>` shared clones.
    2. [INNER LOOP: Atomic Item]
       a) SPEC-LOCK (Red Agent) -> TDD FAIL verified + Immutable Test Lock
       b) IMPLEMENT (Green Agent) + Deterministic Gate (`K=3` retries)
       c) ADVERSARIAL AUDIT (fresh-context Auditor, `R=2` retries)
       d) PROMOTE (`promote-submodule` -> `develop` + optional remote push)
          or ESCALATE (preserve `agent/*` branch, mark `needs_human`, continue)
    3. Layer 3 Root Integration Gate & Lockstep Sync (`sync-root`)
       - Runs full 13-suite build/test (+ optional NR standalone matrix)
       - Updates root `develop` submodule pointers + `spec-ledger.yaml` ONLY
         after Layer 3 passes; keeps previous Green SHA on failure.
       - Optionally checks off GitHub issue checkboxes & posts commit comments.
    4. Convergence Check & Full Module Adversarial Re-Audit
       - When a milestone has 0 `open` and 0 `needs_human` items, launches
         fresh-context Full Module Auditors across active repos.
       - Any newly discovered defect is appended to `spec-ledger.yaml` via
         `ledger-append` and re-enters the Outer Loop (`streak = 0`).
       - Milestone converges ONLY after `required_clean_full_audits` (default 2)
         consecutive clean Full Audits + Layer 3 integration pass.
       - Optionally writes `spec-manifest.lock` and creates milestone tags.

Usage via `run_workflow`:
  ScriptPath: "/Users/jeon/sw-projects/ns3/scripts/ntn-align-loop.py"
  Args (all optional):
    milestones: ["M0"]               # e.g. ["M0"] or ["M0", "M1", "M2", "M3"]
    repos: ["aerospace", "nr", "nb-iot", "emtc"]
    item_ids: []                     # optional explicit ledger item IDs
    max_items_per_repo: 0            # 0 = all ready items per outer cycle
    max_outer_cycles: 6              # safety cap per milestone
    max_gate_retries: 3              # K
    max_audit_retries: 2             # R
    required_clean_full_audits: 2    # consecutive clean Full Audits to converge
    max_tokens_per_item: 15000000
    max_seconds_per_item: 2400
    max_tokens_full_audit: 8000000
    max_seconds_full_audit: 1200
    check_nr_matrix: true
    auto_promote_submodule: true     # merge verified item to submodule develop immediately
    auto_push: false                 # push submodule & root develop (+ tags) to origin
    auto_sync_root: true             # run Layer 3 integration gate + sync root develop
    auto_update_github: false        # update GitHub issue checkboxes/comments/needs-human
    run_full_audit: true             # run Full Module Re-Audit when milestone empties
    tag_on_milestone: false          # create milestone tags & spec-manifest.lock on convergence
    resume_existing_branches: true
    include_needs_human: false
    dry_run: false
"""

from __future__ import annotations

import asyncio
import json
import re
import shutil
import subprocess
import tempfile
from pathlib import Path

# ---------------------------------------------------------------------------
# Configuration from workflow Args (100% Python stdlib — YAML delegated to ntn-gate.py)
# ---------------------------------------------------------------------------
cfg_args = globals().get("args", {}) or {}
ROOT = Path(WORKSPACES[0]).resolve()
LEDGER_PATH = ROOT / "spec-ledger.yaml"
GATE_SCRIPT = ROOT / "scripts" / "ntn-gate.py"

MILESTONES = list(cfg_args.get("milestones") or [cfg_args.get("milestone", "M0")])
TARGET_REPOS = list(cfg_args.get("repos") or ["aerospace", "nr", "nb-iot", "emtc"])
EXPLICIT_ITEM_IDS = set(cfg_args.get("item_ids") or [])
MAX_ITEMS_PER_REPO = int(cfg_args.get("max_items_per_repo", 0))
MAX_OUTER_CYCLES = int(cfg_args.get("max_outer_cycles", 6))
MAX_GATE_RETRIES = int(cfg_args.get("max_gate_retries", 3))
MAX_AUDIT_RETRIES = int(cfg_args.get("max_audit_retries", 2))
REQUIRED_CLEAN_AUDITS = int(cfg_args.get("required_clean_full_audits", 2))
MAX_TOKENS_PER_ITEM = int(cfg_args.get("max_tokens_per_item", 15_000_000))
MAX_SECONDS_PER_ITEM = int(cfg_args.get("max_seconds_per_item", 2400))
MAX_TOKENS_FULL_AUDIT = int(cfg_args.get("max_tokens_full_audit", 8_000_000))
MAX_SECONDS_FULL_AUDIT = int(cfg_args.get("max_seconds_full_audit", 1200))
CHECK_NR_MATRIX = bool(cfg_args.get("check_nr_matrix", True))
AUTO_PROMOTE_SUBMODULE = bool(cfg_args.get("auto_promote_submodule", True))
AUTO_PUSH = bool(cfg_args.get("auto_push", False))
AUTO_SYNC_ROOT = bool(cfg_args.get("auto_sync_root", True))
AUTO_UPDATE_GITHUB = bool(cfg_args.get("auto_update_github", False))
RUN_FULL_AUDIT = bool(cfg_args.get("run_full_audit", True))
TAG_ON_MILESTONE = bool(cfg_args.get("tag_on_milestone", False))
RESUME_EXISTING = bool(cfg_args.get("resume_existing_branches", True))
INCLUDE_NEEDS_HUMAN = bool(cfg_args.get("include_needs_human", False))
DRY_RUN = bool(cfg_args.get("dry_run", False))

LEDGER_LOCK = asyncio.Lock()
ISSUE_CACHE_LOCK = asyncio.Lock()
ISSUE_BODY_CACHE: dict[str, str] = {}
REPO_LOCKS: dict[str, asyncio.Lock] = {}

MILESTONE_SEVERITY_SCOPE = {
    "M0": ("P0", "result-distorting or protocol-breaking P0 3GPP violations"),
    "M1": ("P1", "P1 3GPP specification violations and TR 38.821/36.763/45.820 static calibration gaps"),
    "M2": ("P1", "Rel-17 core completeness gaps and dead/stubbed mandatory 3GPP mechanisms"),
    "M3": ("P2", "Rel-18/19 NTN extension specification defects"),
}

MILESTONE_TAGS = {
    "M0": ("v0.1.0-m0-p0fix", "ns3-ntn-v0.1.0-m0"),
    "M1": ("v0.2.0-m1-rel17-cal", "ns3-ntn-v0.2.0-m1"),
    "M2": ("v1.0.0-rel17", "ns3-ntn-v1.0.0-rel17"),
    "M3": ("v1.1.0-rel18-19", "ns3-ntn-v1.1.0-rel18-19"),
}

DEFAULT_BUG_ISSUE = {
    "nr": "sjeon87/nr#4",
    "nb-iot": "sjeon87/nb-iot#2",
    "emtc": "sjeon87/emtc#2",
    "aerospace": "sjeon87/aerospace#1",
    "ns3": "sjeon87/ns3#1",
}

# ---------------------------------------------------------------------------
# JSON Schemas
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

FULL_AUDIT_SCHEMA = {
    "type": "object",
    "properties": {
        "clean": {"type": "boolean"},
        "summary": {"type": "string"},
        "new_defects": {
            "type": "array",
            "items": {
                "type": "object",
                "properties": {
                    "slug": {"type": "string"},
                    "severity": {"type": "string", "enum": ["P0", "P1", "P2"]},
                    "title": {"type": "string"},
                    "spec_refs": {"type": "array", "items": {"type": "string"}},
                    "files": {"type": "array", "items": {"type": "string"}},
                    "test_suites": {"type": "array", "items": {"type": "string"}},
                    "rationale": {"type": "string"},
                },
                "required": ["slug", "severity", "title", "spec_refs", "files", "test_suites", "rationale"],
            },
        },
    },
    "required": ["clean", "summary", "new_defects"],
}


# ---------------------------------------------------------------------------
# Shell, Gate, Ledger, and GitHub Helpers
# ---------------------------------------------------------------------------
def _repo_lock(repo: str) -> asyncio.Lock:
    if repo not in REPO_LOCKS:
        REPO_LOCKS[repo] = asyncio.Lock()
    return REPO_LOCKS[repo]


def _run_sync(cmd: list[str], cwd: Path, timeout: int = 1800) -> tuple[int, str, str]:
    proc = subprocess.run(cmd, cwd=str(cwd), capture_output=True, text=True, timeout=timeout)
    return proc.returncode, proc.stdout, proc.stderr


async def run_shell(cmd: list[str], cwd: Path, timeout: int = 1800) -> tuple[int, str, str]:
    return await asyncio.to_thread(_run_sync, cmd, cwd, timeout)


async def run_gate(gate_args: list[str], workdir: Path, timeout: int = 1800) -> dict:
    cmd = ["python3", str(GATE_SCRIPT), "--ledger", str(LEDGER_PATH), "--workdir", str(workdir), *gate_args]
    rc, out, err = await run_shell(cmd, cwd=workdir, timeout=timeout)
    try:
        return json.loads(out)
    except Exception:
        return {"pass": rc == 0, "rc": rc, "stdout": out[-4000:], "stderr": err[-4000:]}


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


async def append_ledger_item(item_obj: dict) -> dict:
    async with LEDGER_LOCK:
        return await run_gate(["ledger-append", "--item-json", json.dumps(item_obj)], ROOT, timeout=60)


async def fetch_issue_item_details(item: dict) -> str:
    issue_ref = str(item.get("issue") or "")
    item_num = item.get("issue_item")
    if "#" not in issue_ref or item_num is None:
        return ""
    gh_repo, issue_num = issue_ref.split("#", 1)
    async with ISSUE_CACHE_LOCK:
        if issue_ref not in ISSUE_BODY_CACHE:
            rc, body, _ = await run_shell(
                ["gh", "issue", "view", issue_num, "--repo", gh_repo, "--json", "body", "--jq", ".body"],
                ROOT,
                timeout=30,
            )
            ISSUE_BODY_CACHE[issue_ref] = body if rc == 0 else ""
        body = ISSUE_BODY_CACHE[issue_ref]
    if not body:
        return ""
    pat = re.compile(
        rf"(^- \[[ xX]\] \*\*{re.escape(str(item_num))}\..*?)(?=\n- \[[ xX]\] \*\*|\n## |\n---|\Z)",
        re.MULTILINE | re.DOTALL,
    )
    m = pat.search(body)
    return m.group(1).strip() if m else ""


async def gh_mark_item_verified(item: dict, result: dict) -> None:
    if not (AUTO_UPDATE_GITHUB and AUTO_PUSH):
        return
    issue_ref = item.get("issue") or ""
    if "#" not in issue_ref:
        return
    gh_repo, issue_num = issue_ref.split("#", 1)
    try:
        item_num = item.get("issue_item")
        if item_num is not None:
            rc, body, _ = await run_shell(
                ["gh", "issue", "view", issue_num, "--repo", gh_repo, "--json", "body", "--jq", ".body"],
                ROOT,
                timeout=30,
            )
            if rc == 0 and body:
                pat = re.compile(rf"^- \[ \] \*\*{re.escape(str(item_num))}\.", re.MULTILINE)
                new_body, n_sub = pat.subn(f"- [x] **{item_num}.", body, count=1)
                if n_sub > 0:
                    tmp = Path(tempfile.mktemp(prefix="gh-issue-", suffix=".md"))
                    try:
                        tmp.write_text(new_body, encoding="utf-8")
                        await run_shell(
                            ["gh", "issue", "edit", issue_num, "--repo", gh_repo, "--body-file", str(tmp)],
                            ROOT,
                            timeout=30,
                        )
                    finally:
                        tmp.unlink(missing_ok=True)
        merge_sha = str(result.get("merge_sha") or result.get("commit") or "")[:10]
        commit_sha = str(result.get("commit") or "")[:10]
        comment = (
            f"Item `{item['id']}` (issue item #{item.get('issue_item')}) verified and merged to `develop` "
            f"via `{merge_sha}` (fix `{commit_sha}`, audit rounds: {result.get('audit_rounds', 1)})."
        )
        await run_shell(["gh", "issue", "comment", issue_num, "--repo", gh_repo, "--body", comment], ROOT, timeout=30)
    except Exception as exc:
        log(f"[{item['id']}] Warning: GitHub update failed (non-fatal): {exc}")


async def gh_mark_item_escalated(item: dict, result: dict) -> None:
    if not AUTO_UPDATE_GITHUB:
        return
    issue_ref = item.get("issue") or ""
    if "#" not in issue_ref:
        return
    gh_repo, issue_num = issue_ref.split("#", 1)
    try:
        await run_shell(
            ["gh", "issue", "edit", issue_num, "--repo", gh_repo, "--add-label", "needs-human"],
            ROOT,
            timeout=30,
        )
        comment = (
            f"Autonomous alignment loop escalated `{item['id']}` to `needs-human`.\n"
            f"- Preserved branch: `{result.get('branch')}`\n"
            f"- Reason: {result.get('reason')}"
        )
        await run_shell(["gh", "issue", "comment", issue_num, "--repo", gh_repo, "--body", comment], ROOT, timeout=30)
    except Exception as exc:
        log(f"[{item['id']}] Warning: GitHub escalation update failed (non-fatal): {exc}")


# ---------------------------------------------------------------------------
# Isolated Sandbox-Safe Workspace Lifecycle (/tmp/wt-ns3-ntn)
# ---------------------------------------------------------------------------
async def setup_item_worktree(repo: str, item: dict, ledger: dict) -> tuple[Path, Path, str, str | None]:
    wt_cfg = ledger["convergence_policy"].get("worktree_root", "/tmp/wt-ns3-ntn")
    wt_base = Path(wt_cfg) if Path(wt_cfg).is_absolute() else (ROOT / wt_cfg).resolve()
    wt_base.mkdir(parents=True, exist_ok=True)
    wt_dir = wt_base / f"wt-{item['id']}"
    sub_rel = ledger["repos"][repo]["path"]
    sub_main = ROOT / sub_rel
    base_branch = ledger["repos"][repo]["integration_branch"]
    issue_num = item["issue"].split("#")[-1] if "#" in str(item.get("issue", "")) else "0"
    branch_name = f"agent/{repo}-i{issue_num}-{item['id']}"

    if wt_dir.exists():
        shutil.rmtree(wt_dir, ignore_errors=True)

    resume_red_sha: str | None = None
    if RESUME_EXISTING:
        rc_ref, _, _ = await run_shell(
            ["git", "-C", str(sub_main), "rev-parse", "--verify", f"refs/heads/{branch_name}"],
            ROOT,
        )
        if rc_ref == 0:
            rc_list, rev_out, _ = await run_shell(
                ["git", "-C", str(sub_main), "rev-list", "--reverse", f"{base_branch}..{branch_name}"],
                ROOT,
            )
            commits = [c.strip() for c in rev_out.splitlines() if c.strip()] if rc_list == 0 else []
            if len(commits) >= 2:
                resume_red_sha = commits[0]

    rc, _, err = await run_shell(["git", "clone", "--shared", "--no-tags", str(ROOT), str(wt_dir)], wt_base)
    if rc != 0:
        raise RuntimeError(f"Failed creating isolated root clone {wt_dir}: {err}")

    if repo == "ns3":
        target_sub_wt = wt_dir
        if resume_red_sha:
            await run_shell(["git", "fetch", str(ROOT), f"{branch_name}:refs/heads/{branch_name}"], wt_dir)
            await run_shell(["git", "checkout", branch_name], wt_dir)
        else:
            await run_shell(["git", "checkout", "-B", branch_name], wt_dir)
    else:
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
# INNER LOOP: Atomic Item (Red -> Test Lock -> Green + Gate -> Auditor -> Promote)
# ---------------------------------------------------------------------------
async def run_atomic_item(item: dict, ledger: dict) -> dict:
    item_id = item["id"]
    repo = item["repo"]
    primary_suite = (item.get("test_suites") or ledger["repos"][repo]["baseline_suites"] or ["core"])[0]
    baseline_suites_str = ", ".join(ledger["repos"][repo].get("baseline_suites", []))
    spec_refs_str = ", ".join(item.get("spec_refs", []))
    files_str = ", ".join(item.get("files", []))
    issue_details = await fetch_issue_item_details(item)
    rationale = str(item.get("rationale") or "").strip()
    spec_blocks: list[str] = []
    if issue_details:
        spec_blocks.append(f"Detailed Issue Specification (cover ALL sub-items):\n{issue_details}")
    if rationale:
        spec_blocks.append(f"Detailed Root-Cause & Audit Specification (cover ALL details):\n{rationale}")
    issue_details_block = ("\n" + "\n\n".join(spec_blocks) + "\n") if spec_blocks else ""
    nr_standalone_note = (
        "\n   IMPORTANT (NR standalone matrix): Any changes must compile and pass both WITH `aerospace` AND WITHOUT `aerospace` (standalone NR build)."
        if repo == "nr"
        else ""
    )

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
            _, red_changed_out, _ = await run_shell(["git", "diff", "--name-only", f"{base_sha}...{resume_red_sha}"], sub_wt)
            illegal_red = [
                f for f in red_changed_out.splitlines() if f and not (f.startswith("test/") or f == "CMakeLists.txt")
            ]
            _, green_test_touch, _ = await run_shell(["git", "diff", "--name-only", f"{resume_red_sha}..HEAD", "--", "test/"], sub_wt)
            if illegal_red or green_test_touch.strip():
                return {
                    "outcome": "needs_human",
                    "branch": branch_name,
                    "reason": f"Resumed branch violated test boundaries (illegal_red={illegal_red}, green_test_touch={green_test_touch.strip()})",
                }
            red_sha = resume_red_sha
            red_suite = primary_suite
            lock_rec = await run_gate(
                ["test-lock", "--repo", repo, "--manifest", str(lock_manifest), "--mode", "record"],
                wt_dir,
            )
            if not lock_rec.get("pass"):
                return {"outcome": "needs_human", "branch": branch_name, "reason": f"Failed recording resumed test lock: {lock_rec}"}
            already_implemented = True
            log(f"[{item_id}] Resuming {branch_name} at Gate + Auditor (red_sha={red_sha[:10]})")
        else:
            # a) SPEC-LOCK (Red Agent)
            red_prompt = (
                f"SPEC-LOCK (TDD Red) for {item_id} in isolated worktree {wt_dir}.\n"
                f"Target submodule path: {sub_wt} (branch {branch_name}).\n"
                f"Issue: {item['issue']} item #{item.get('issue_item')}: {item['title']}\n"
                f"3GPP References: {spec_refs_str}\n"
                f"Affected production files (READ ONLY for you): {files_str}\n"
                f"Repo baseline test suites: {baseline_suites_str}\n"
                f"{issue_details_block}\n"
                "STRICT RULES:\n"
                "1. You may ONLY create or edit files under `test/` inside the target submodule.\n"
                "2. DO NOT edit any file under `model/`, `helper/`, or `CMakeLists.txt` (except adding a new test file to TEST_SOURCES if required).\n"
                "3. Follow ns-3 AGENTS.md style: ASCII-only in comments/Doxygen, Javadoc /** ... */ with @ tags.\n"
                "4. Read the affected production files first to confirm ALL sub-bugs listed in the Detailed Issue Specification, then write concise, deterministic tests in `test/` covering EVERY sub-bug.\n"
                "   Prefer adding focused TestCase(s) to the existing test suite so no CMakeLists.txt edit is needed.\n"
                "   Also inspect ALL existing tests in the repo's baseline suites: if an existing test explicitly asserts the OLD buggy behavior that directly contradicts this 3GPP fix (e.g., old signed offset, wideband RSRP, wrong HARQ count, removed non-standard enum/backdoor), update ONLY those directly contradictory assertions in your Red commit so the test suite as a whole represents the true 3GPP specification (NEVER weaken unrelated assertions, and document every updated legacy assertion in `summary` for the Auditor).\n"
                "   Ensure your test cleans up ns-3 objects (`Dispose()` / `Simulator::Destroy()`) via RAII before stack mocks go out of scope so assertion failures exit cleanly without SIGSEGV."
                f"{nr_standalone_note}\n"
                f"5. Verify TDD Red by running:\n"
                f"   python3 {GATE_SCRIPT} --workdir {wt_dir} red-verify --repo {repo} --suite {primary_suite}\n"
                "   It MUST return pass=true (build succeeds AND target test fails cleanly with exit code 1, NOT SIGSEGV).\n"
                "   If running `./ns3` directly, set `CCACHE_NOHASHDIR=1 CCACHE_BASEDIR=/` (and `CCACHE_TEMPDIR=/tmp/ns3-ccache-tmp CCACHE_READONLY=1` if ccache dir is read-only).\n"
                "6. NEVER run `lldb` or `gdb` (hangs indefinitely in macOS sandbox); diagnose failures with `test-runner --suite=... --verbose` or `NS_LOG`.\n"
                f"7. Commit your test in {sub_wt} on branch {branch_name} (present-tense imperative, <=72 chars, no body). NEVER push to main.\n"
                f"8. Return the JSON result via finish (set `suite` to the exact ns-3 test suite name, e.g. `{primary_suite}`)."
            )
            red_res = await agent(red_prompt, schema=RED_SCHEMA, role=f"Red {item_id}")
            if red_res["status"] != "ready":
                return {"outcome": "needs_human", "branch": branch_name, "reason": f"Red agent {red_res['status']}: {red_res['summary']}"}

            _, dirty_red, _ = await run_shell(["git", "status", "--porcelain"], sub_wt)
            if dirty_red.strip():
                await run_shell(["git", "add", "test", "CMakeLists.txt"], sub_wt)
                await run_shell(["git", "commit", "-m", f"{repo}: Add TDD Red test for {item_id}"], sub_wt)

            _, red_sha_out, _ = await run_shell(["git", "rev-parse", "HEAD"], sub_wt)
            red_sha = red_sha_out.strip()
            if red_sha == base_sha:
                return {"outcome": "needs_human", "branch": branch_name, "reason": "Red agent made no commit on agent branch"}
            _, red_changed_out, _ = await run_shell(["git", "diff", "--name-only", f"{base_sha}..{red_sha}"], sub_wt)
            illegal_red_files = [
                f for f in red_changed_out.splitlines() if f and not (f.startswith("test/") or f == "CMakeLists.txt")
            ]
            if illegal_red_files:
                return {"outcome": "needs_human", "branch": branch_name, "reason": f"Red agent edited non-test files: {illegal_red_files}"}

            red_suite = red_res["suite"]
            red_gate = await run_gate(["red-verify", "--repo", repo, "--suite", red_suite], wt_dir)
            if not red_gate.get("pass"):
                return {"outcome": "needs_human", "branch": branch_name, "reason": f"Red gate failed: {red_gate.get('reason')}"}

            lock_rec = await run_gate(
                ["test-lock", "--repo", repo, "--manifest", str(lock_manifest), "--mode", "record"],
                wt_dir,
            )
            if not lock_rec.get("pass"):
                return {"outcome": "needs_human", "branch": branch_name, "reason": f"Failed recording test lock: {lock_rec}"}

        # b) IMPLEMENT (Green Agent) + c) DETERMINISTIC GATE + d) ADVERSARIAL AUDIT
        green_standing = (
            f"You are the Green Implementer for {item_id} in isolated worktree {wt_dir}.\n"
            f"Target submodule path: {sub_wt} (branch {branch_name}).\n"
            f"Issue: {item['issue']} item #{item.get('issue_item')}: {item['title']}\n"
            f"3GPP References: {spec_refs_str}\n"
            f"Target production files: {files_str}\n"
            f"{issue_details_block}\n"
            "STRICT RULES:\n"
            "1. NEVER modify, weaken, or delete ANY file under `test/` (enforced by Immutable Test Lock).\n"
            "2. Fix ALL sub-bugs listed in the Detailed Issue Specification faithfully per 3GPP standards. No hardcoding, shortcuts, or oracle bypasses."
            f"{nr_standalone_note}\n"
            "3. Follow ns-3 AGENTS.md: ASCII-only in comments/Doxygen, Javadoc /** ... */ with @ tags.\n"
            f"4. Build and test using `python3 {GATE_SCRIPT} --workdir {wt_dir} module-gate --repo {repo}` (or set `CCACHE_NOHASHDIR=1 CCACHE_BASEDIR=/` if running `./ns3` directly).\n"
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
                            return {"outcome": "needs_human", "branch": branch_name, "reason": f"Green agent {g_res['status']}: {g_res['summary']}"}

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
                        "branch": branch_name,
                        "reason": f"Deterministic gate failed after {MAX_GATE_RETRIES} attempts",
                        "gate_summary": last_gate.get("checks", {}).get("tests", {}),
                    }

                _, diff_text, _ = await run_shell(["git", "diff", f"{red_sha}..HEAD"], sub_wt)
                _, test_diff, _ = await run_shell(["git", "diff", f"{base_branch}...{red_sha}"], sub_wt)
                auditor_prompt = (
                    f"ADVERSARIAL 3GPP AUDIT for {item_id} (round {audit_round}/{MAX_AUDIT_RETRIES}).\n"
                    f"Submodule: {sub_wt} | Branch: {branch_name}\n"
                    f"Issue: {item['issue']} item #{item.get('issue_item')}: {item['title']}\n"
                    f"3GPP References: {spec_refs_str}\n"
                    f"{issue_details_block}\n"
                    "Inspect the Red test diff and Green production diff below (and inspect source files in the worktree as needed).\n"
                    "The Deterministic Gate has ALREADY built and passed all test suites; if you inspect test output, run `./build/utils/ns3-dev-test-runner-default --suite=<suite> --verbose` directly (do NOT run `./test.py` without `-n`).\n"
                    "NEVER run `lldb` or `gdb` (hangs in macOS sandbox). Do not modify files.\n"
                    "Reject if you detect ANY of:\n"
                    "- Reward hacking, test-case hardcoding, magic-number bypass, or live oracle shortcut\n"
                    "- Weakening unrelated existing test assertions in the Red test diff (only updates directly replacing contradicted buggy-behavior assertions per 3GPP are acceptable)\n"
                    "- Incomplete fix missing any sub-item in the Detailed Issue Specification, leaving dead attributes, or broken edge cases vs the cited 3GPP clause\n"
                    "- Violations of ns-3 AGENTS.md (non-ASCII symbols in comments/Doxygen, broken build modularity)\n\n"
                    f"--- RED TEST DIFF (vs {base_branch}) ---\n{test_diff[:12000]}\n\n"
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
        fetched = await sync_and_cleanup_worktree(repo, wt_dir, sub_wt, branch_name, ledger)
        shutil.rmtree(manifest_dir, ignore_errors=True)

    # e) PROMOTE (so next item in the same repo stacks cleanly on develop!) or ESCALATE
    if result["outcome"] == "verified":
        if AUTO_PROMOTE_SUBMODULE and repo != "ns3":
            if not fetched:
                result = {"outcome": "needs_human", "branch": branch_name, "reason": "Verified commit failed branch fetch into parent submodule"}
            else:
                issue_num = item["issue"].split("#")[-1] if "#" in str(item.get("issue", "")) else ""
                suffix = f" (partially fixes #{issue_num})" if issue_num.isdigit() else ""
                merge_msg = f"{repo}: Merge {branch_name}{suffix}"
                promo_cmd = [
                    "promote-submodule",
                    "--repo",
                    repo,
                    "--branch",
                    branch_name,
                    "--message",
                    merge_msg,
                    "--delete-branch",
                ]
                if AUTO_PUSH:
                    promo_cmd.append("--push")
                async with _repo_lock(repo):
                    promo = await run_gate(promo_cmd, ROOT, timeout=180)
                if promo.get("pass"):
                    result["promoted"] = True
                    result["merge_sha"] = promo.get("merge_sha")
                    result["pushed"] = promo.get("pushed", False)
                else:
                    result = {
                        "outcome": "needs_human",
                        "branch": branch_name,
                        "reason": f"Submodule promotion failed: {promo.get('error')}",
                    }

    if result["outcome"] == "verified":
        await update_ledger_item(
            item_id,
            {"status": "verified", "commit": result.get("commit"), "audit_status": "approved"},
        )
        await gh_mark_item_verified(item, result)
        log(f"[{item_id}] VERIFIED (commit={str(result.get('commit', ''))[:10]}, promoted={result.get('promoted', False)})")
    else:
        await update_ledger_item(
            item_id,
            {"status": "needs_human", "audit_status": "rejected"},
        )
        await gh_mark_item_escalated(item, result)
        log(f"[{item_id}] ESCALATED (needs-human): {result.get('reason')}")

    return {"id": item_id, "repo": repo, **result}


# ---------------------------------------------------------------------------
# Full Module Adversarial Re-Audit (Convergence Gate)
# ---------------------------------------------------------------------------
async def run_full_module_audit(repo: str, milestone: str, round_idx: int, ledger: dict) -> dict:
    sev_target, scope_desc = MILESTONE_SEVERITY_SCOPE.get(milestone, ("P0", "3GPP specification defects"))
    sub_path = (ROOT / ledger["repos"][repo]["path"]).resolve()
    suites = ", ".join(ledger["repos"][repo].get("baseline_suites", []))
    later_items = [
        f"- [{it.get('milestone')}/{it.get('severity')}] {it['id']}: {it['title']}"
        for it in ledger.get("items", [])
        if it.get("repo") == repo and it.get("milestone") != milestone and it.get("status") != "verified"
    ]
    later_block = (
        "\nAlready-tracked later-milestone items (DO NOT re-report these in this milestone):\n"
        + "\n".join(later_items)
        + "\n"
        if later_items
        else ""
    )
    if repo == "nr" and milestone == "M0":
        repo_scope_note = (
            "\nScope for `nr` in M0:\n"
            "- Audit NTN paths (`model/ntn/`, `helper/ntn/`, `test/ntn/`), NTN-coupled code paths in core NR "
            "(`nr-spectrum-phy`, `nr-gnb-phy`, `nr-ue-phy`, `nr-gnb-mac`, `nr-ue-mac`, `nr-pdcp`, `nr-rlc-am`, "
            "`nr-gnb-rrc`, `nr-ue-rrc`, `nr-epc-*`), and any regressions introduced by verified M0 commits.\n"
            "- Do NOT audit or report defects in Sidelink (`model/sidelink/`, `helper/sidelink/`, `test/sidelink/`).\n"
            "- Do NOT report standalone pre-existing upstream terrestrial `cttc-lena/nr` issues unrelated to NTN or M0 regressions "
            "(those are tracked in M1/M2 above).\n"
        )
    elif repo == "nr":
        repo_scope_note = (
            "\nScope exclusion for `nr`: Do NOT audit or report defects in Sidelink (`model/sidelink/`, `helper/sidelink/`, `test/sidelink/`).\n"
        )
    else:
        repo_scope_note = ""

    async def _audit(scope) -> dict:
        prompt = (
            f"FULL MODULE ADVERSARIAL 3GPP RE-AUDIT for `{repo}` — Milestone {milestone} (clean-check pass {round_idx}/{REQUIRED_CLEAN_AUDITS}).\n"
            f"Module directory (READ ONLY): {sub_path}\n"
            f"Baseline test suites: {suites}\n"
            f"Target severity & scope: {sev_target} — {scope_desc}.\n"
            f"{later_block}{repo_scope_note}\n"
            "INSTRUCTIONS:\n"
            "1. Independently audit the module's `model/`, `helper/`, and `test/` against 3GPP standards for this milestone's scope.\n"
            "2. Do NOT modify any files and NEVER run `lldb` or `gdb`.\n"
            f"3. Only report GENUINE, concrete, reproducible UNTRACKED {sev_target} code defects (result-distorting or protocol-breaking bugs, or regressions in verified {milestone} fixes). Do NOT report items already tracked in later milestones above or lower-severity P1/P2 enhancements.\n"
            "4. If zero concrete defects remain at this milestone's scope, set `clean: true` and `new_defects: []`.\n"
            "5. Return the structured JSON result via finish."
        )
        return await agent(prompt, schema=FULL_AUDIT_SCHEMA, role=f"FullAudit {repo} {milestone} #{round_idx}")

    try:
        res = await with_budget(
            _audit,
            max_tokens=MAX_TOKENS_FULL_AUDIT,
            max_agents=1,
            max_seconds=MAX_SECONDS_FULL_AUDIT,
        )
        return {"repo": repo, "ok": True, **res}
    except BudgetExceeded as exc:
        return {"repo": repo, "ok": False, "clean": False, "summary": f"Full audit budget exceeded: {exc}", "new_defects": []}
    except Exception as exc:
        return {"repo": repo, "ok": False, "clean": False, "summary": f"Full audit error: {exc}", "new_defects": []}


# ---------------------------------------------------------------------------
# OUTER LOOP: Milestones M0 -> M1 -> M2 -> M3
# ---------------------------------------------------------------------------
overall_summary: dict = {
    "dry_run": DRY_RUN,
    "milestones": {},
    "tokens": {},
}

for milestone in MILESTONES:
    phase(f"Outer Loop: {milestone}")
    clean_streak = 0
    ms_report: dict = {
        "status": "in_progress",
        "cycles": [],
        "clean_full_audit_streak": 0,
    }

    for cycle in range(1, MAX_OUTER_CYCLES + 1):
        ledger = await load_ledger()
        items = ledger.get("items", [])
        status_by_id = {it["id"]: it.get("status", "open") for it in items}
        allowed_statuses = {"open", "needs_human"} if INCLUDE_NEEDS_HUMAN else {"open"}

        # Partition runnable items by layer (0 -> 1 -> 2) and repo
        by_layer: dict[int, dict[str, list[dict]]] = {}
        for it in items:
            if it.get("milestone") != milestone:
                continue
            repo = it.get("repo")
            if repo not in TARGET_REPOS:
                continue
            if EXPLICIT_ITEM_IDS and it["id"] not in EXPLICIT_ITEM_IDS:
                continue
            if it.get("status") not in allowed_statuses:
                continue
            deps = it.get("depends_on") or []
            if not all(status_by_id.get(d) == "verified" for d in deps):
                continue
            layer = int(it.get("layer", 2))
            repo_q = by_layer.setdefault(layer, {}).setdefault(repo, [])
            if MAX_ITEMS_PER_REPO > 0 and len(repo_q) >= MAX_ITEMS_PER_REPO:
                continue
            repo_q.append(it)

        planned_flat = {
            f"L{layer}:{r}": [it["id"] for it in q]
            for layer in sorted(by_layer)
            for r, q in by_layer[layer].items()
            if q
        }
        log(f"[{milestone} cycle {cycle}/{MAX_OUTER_CYCLES}] Planned queues: {planned_flat}")

        if DRY_RUN:
            ms_report["cycles"].append({"cycle": cycle, "planned": planned_flat})
            ms_report["status"] = "dry_run"
            break

        cycle_verified: list[dict] = []
        cycle_escalated: list[dict] = []
        touched_repos: set[str] = set()

        # 1. Execute layers bottom-up (Layer 0 -> Layer 1 -> Layer 2 parallel)
        if planned_flat:
            clean_streak = 0
            for layer in sorted(by_layer):
                active = [(r, q) for r, q in by_layer[layer].items() if q]
                if not active:
                    continue
                phase(f"{milestone} Cycle {cycle} — Layer {layer}")

                async def run_repo_queue(entry: tuple[str, list[dict]]) -> list[dict]:
                    r_name, r_items = entry
                    log(f"[{milestone} L{layer}] Starting queue for '{r_name}': {[x['id'] for x in r_items]}")
                    return await pipeline(r_items, lambda x: run_atomic_item(x, ledger))

                if layer >= 2 and len(active) > 1:
                    nested = await parallel(active, run_repo_queue)
                else:
                    nested = await pipeline(active, run_repo_queue)

                for group in nested:
                    for res in group:
                        if res["outcome"] == "verified":
                            cycle_verified.append(res)
                            touched_repos.add(res["repo"])
                        else:
                            cycle_escalated.append(res)

            # 2. Layer 3 Root Integration Gate & Lockstep Sync
            root_sync_res: dict | None = None
            if AUTO_SYNC_ROOT and cycle_verified and AUTO_PROMOTE_SUBMODULE:
                phase(f"{milestone} Cycle {cycle} — Layer 3 Integration Gate & Root Sync")
                sync_cmd = [
                    "sync-root",
                    "--message",
                    f"contrib: Sync {milestone} cycle {cycle} ({len(cycle_verified)} verified)",
                ]
                if AUTO_PUSH:
                    sync_cmd.append("--push")
                if "nr" in touched_repos and CHECK_NR_MATRIX:
                    sync_cmd.append("--with-nr-standalone")
                root_sync_res = await run_gate(sync_cmd, ROOT, timeout=2400)
                if not root_sync_res.get("pass"):
                    log(f"[{milestone} cycle {cycle}] Layer 3 integration gate FAILED; preserving previous Green root SHA")
                    ms_report["cycles"].append(
                        {
                            "cycle": cycle,
                            "verified": cycle_verified,
                            "escalated": cycle_escalated,
                            "root_sync": root_sync_res,
                        }
                    )
                    ms_report["status"] = "integration_gate_failed"
                    break

            ms_report["cycles"].append(
                {
                    "cycle": cycle,
                    "verified": cycle_verified,
                    "escalated": cycle_escalated,
                    "root_sync": root_sync_res,
                }
            )

            # If caller requested a bounded canary/batch (item_ids or max_items_per_repo > 0), stop after 1 cycle
            if EXPLICIT_ITEM_IDS or MAX_ITEMS_PER_REPO > 0:
                ms_report["status"] = "batch_completed"
                break

            # Prevent infinite retries when a full cycle verified zero items and only escalated
            if not cycle_verified and cycle_escalated:
                log(f"[{milestone} cycle {cycle}] Zero items verified ({len(cycle_escalated)} escalated); stopping to avoid retry spin")
                ms_report["status"] = "partial_needs_human"
                ms_report["needs_human"] = [e["id"] for e in cycle_escalated]
                break

            # Otherwise loop to check newly unblocked items or enter Full Audit
            continue

        # 3. Milestone runnable queue is empty -> inspect remaining open / needs_human items
        ms_items = [it for it in items if it.get("milestone") == milestone and it.get("repo") in TARGET_REPOS]
        open_rem = [it["id"] for it in ms_items if it.get("status") == "open"]
        human_rem = [it["id"] for it in ms_items if it.get("status") == "needs_human"]

        if open_rem or human_rem:
            log(f"[{milestone}] Queue stalled: open_blocked={open_rem}, needs_human={human_rem}")
            ms_report["status"] = "partial_needs_human"
            ms_report["open_blocked"] = open_rem
            ms_report["needs_human"] = human_rem
            break

        # 4. Zero open & zero needs_human -> Full Module Adversarial Re-Audit (2 consecutive clean passes)
        if not RUN_FULL_AUDIT:
            ms_report["status"] = "converged_no_full_audit"
            break

        phase(f"{milestone} — Full Module Adversarial Re-Audit (pass {clean_streak + 1}/{REQUIRED_CLEAN_AUDITS})")
        audit_repos = [r for r in TARGET_REPOS if r in ledger["repos"] and r != "ns3"]
        audit_results = await parallel(
            audit_repos,
            lambda r: run_full_module_audit(r, milestone, clean_streak + 1, ledger),
        )

        sev_rank = {"P0": 0, "P1": 1, "P2": 2}
        ms_max_rank = sev_rank.get(MILESTONE_SEVERITY_SCOPE.get(milestone, ("P0", ""))[0], 0)
        new_added: list[str] = []
        audit_failed = False
        for ar in audit_results:
            if not ar.get("ok"):
                audit_failed = True
                log(f"[{milestone}] Full audit errored on {ar['repo']}: {ar.get('summary')}")
                continue
            for idx, defect in enumerate(ar.get("new_defects") or [], start=1):
                if sev_rank.get(defect.get("severity", "P2"), 2) > ms_max_rank:
                    log(f"[{milestone}] Skipping out-of-scope {defect.get('severity')} finding on {ar['repo']}: {defect.get('title')}")
                    continue
                clean_slug = re.sub(r"[^a-z0-9-]+", "-", defect["slug"].lower()).strip("-")[:24] or f"d{idx}"
                new_id = f"{ar['repo'].replace('-', '')}-{milestone.lower()}-audit-{cycle}-{clean_slug}"
                new_item = {
                    "id": new_id,
                    "milestone": milestone,
                    "severity": defect["severity"],
                    "layer": ledger["repos"][ar["repo"]]["layer"],
                    "repo": ar["repo"],
                    "issue": DEFAULT_BUG_ISSUE.get(ar["repo"], f"sjeon87/{ar['repo']}#1"),
                    "issue_item": None,
                    "title": defect["title"],
                    "spec_refs": defect["spec_refs"],
                    "files": defect["files"],
                    "test_suites": defect["test_suites"] or ledger["repos"][ar["repo"]]["baseline_suites"],
                    "depends_on": [],
                    "rationale": str(defect.get("rationale") or "").strip(),
                }
                app_res = await append_ledger_item(new_item)
                if app_res.get("pass") and not app_res.get("already_exists"):
                    new_added.append(new_id)

        ms_report["cycles"].append(
            {
                "cycle": cycle,
                "full_audit": {
                    "pass_index": clean_streak + 1,
                    "new_defects_added": new_added,
                    "audit_failed": audit_failed,
                    "summaries": {ar["repo"]: ar.get("summary", "") for ar in audit_results},
                },
            }
        )

        if audit_failed:
            ms_report["status"] = "full_audit_error"
            break

        if new_added:
            clean_streak = 0
            log(f"[{milestone}] Full Audit discovered {len(new_added)} new defect(s): {new_added}; re-entering Outer Loop")
            continue

        clean_streak += 1
        ms_report["clean_full_audit_streak"] = clean_streak
        log(f"[{milestone}] Full Audit CLEAN ({clean_streak}/{REQUIRED_CLEAN_AUDITS})")

        if clean_streak >= REQUIRED_CLEAN_AUDITS:
            # Final milestone lockfile + optional annotated tagging
            if AUTO_SYNC_ROOT:
                phase(f"{milestone} — Final Milestone Lockfile & Tagging")
                sub_tag, root_tag = MILESTONE_TAGS.get(milestone, (f"v0.0.0-{milestone.lower()}", f"ns3-ntn-{milestone.lower()}"))
                final_cmd = [
                    "sync-root",
                    "--message",
                    f"contrib: Finalize verified milestone {milestone}",
                    "--write-manifest",
                    "spec-manifest.lock",
                    "--with-nr-standalone",
                ]
                if AUTO_PUSH:
                    final_cmd.append("--push")
                if TAG_ON_MILESTONE:
                    final_cmd.extend(["--tag", root_tag, "--sub-tag", sub_tag])
                ms_report["final_sync"] = await run_gate(final_cmd, ROOT, timeout=2400)
            ms_report["status"] = "converged"
            break
    else:
        ms_report["status"] = "max_outer_cycles_reached"

    overall_summary["milestones"][milestone] = ms_report
    # Do not advance to next milestone unless current milestone converged (or dry_run)
    if ms_report["status"] not in ("converged", "converged_no_full_audit", "dry_run"):
        log(f"Stopping milestone progression after {milestone} (status={ms_report['status']})")
        break

phase("Summary")
overall_summary["tokens"] = tokens_used()
log(f"Loop complete. Total tokens: {overall_summary['tokens']['total_tokens']}")
print(json.dumps(overall_summary, indent=2, ensure_ascii=False))
