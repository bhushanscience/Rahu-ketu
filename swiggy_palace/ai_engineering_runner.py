"""Local automatic development executor for the Gemini/Groq engineering workflow.

Run from a clean, non-production Git feature branch:
python -m swiggy_palace.ai_engineering_runner --repo . --task "Fix ..."
Only Groq-approved patches are applied. Failed tests or review trigger rollback.
This tool never commits, pushes, or deploys.
"""
import argparse
import asyncio
import os
import shlex
import subprocess
from pathlib import Path, PurePosixPath

from . import ai_engineering

MAX_CONTEXT_CHARS = 24000
SKIP_PARTS = {".git", ".venv", "venv", "__pycache__", "node_modules"}
PROTECTED_PREFIXES = (".github/workflows/",)
PROTECTED_NAMES = {
    ".env", ".env.local", ".env.production", "render.yaml", "dockerfile",
    "docker-compose.yml", "docker-compose.yaml", "procfile",
}
PROTECTED_SUFFIXES = (".db", ".sqlite", ".session", ".pem", ".key")


class EngineeringRunError(RuntimeError):
    pass


def _run(repo: Path, args, *, timeout=120, check=True, safe_test=False):
    env = {**os.environ, "GIT_TERMINAL_PROMPT": "0"}
    if safe_test:
        for key in ("DATABASE_URL", "BOT_TOKEN", "TELEGRAM_BOT_TOKEN", "ADMIN_API_TOKEN", "CUSTOMER_API_SECRET", "OWNER_TELEGRAM_ID", "ADMIN_IDS", "GEMINI_API_KEY", "GROQ_API_KEY", "REFUSELESS_API_KEY", "TELEGRAM_SESSION"):
            env.pop(key, None)
    result = subprocess.run(
        args, cwd=str(repo), text=True, stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT, timeout=timeout, check=False,
        env=env,
    )
    if check and result.returncode:
        raise EngineeringRunError(
            f"Command failed ({result.returncode}): {' '.join(args)}\n{result.stdout[-5000:]}"
        )
    return result


def _apply_patch(repo: Path, patch: str, *, reverse=False):
    args = ["git", "apply", "--whitespace=nowarn"]
    if reverse:
        args.append("-R")
    args.append("-")
    result = subprocess.run(
        args, cwd=str(repo), input=patch, text=True,
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, check=False,
    )
    if result.returncode:
        raise EngineeringRunError("Patch rollback failed: " + result.stdout[-3000:])
    return result


def _repo_root(path: str) -> Path:
    requested = Path(path).expanduser().resolve()
    if not requested.exists() or not requested.is_dir():
        raise EngineeringRunError("Repository path does not exist or is not a directory.")
    root = Path(_run(requested, ["git", "rev-parse", "--show-toplevel"]).stdout.strip()).resolve()
    return root


def _tracked_files(repo: Path):
    output = _run(repo, ["git", "ls-files", "-z"]).stdout
    return [p for p in output.split("\0") if p]


def build_repository_context(repo: Path, selected_files=None) -> str:
    tracked = set(_tracked_files(repo))
    if selected_files:
        chosen = []
        for item in selected_files:
            rel = PurePosixPath(str(item))
            if rel.is_absolute() or ".." in rel.parts or str(rel) not in tracked:
                raise EngineeringRunError(f"Requested context file is not a tracked repository file: {item}")
            chosen.append(str(rel))
    else:
        preferred = ["AGENTS.md", "README.md", "swiggy_palace/README.md", "requirements.txt", "pyproject.toml"]
        chosen = [p for p in preferred if p in tracked]
        chosen.extend(
            p for p in sorted(tracked)
            if p not in chosen and Path(p).suffix.lower() in {".py", ".toml", ".ini", ".cfg", ".md"}
        )

    chunks, total = [], 0
    for name in chosen:
        parts = PurePosixPath(name).parts
        if any(part in SKIP_PARTS for part in parts):
            continue
        low = name.lower()
        if PurePosixPath(name).name.lower() in PROTECTED_NAMES or low.startswith(".env") or low.endswith(PROTECTED_SUFFIXES):
            continue
        file_path = (repo / name).resolve()
        if repo not in file_path.parents or not file_path.is_file():
            continue
        try:
            content = file_path.read_text(encoding="utf-8")
        except (UnicodeDecodeError, OSError):
            continue
        remaining = MAX_CONTEXT_CHARS - total
        if remaining <= 0:
            break
        block = f"\n===== FILE: {name} =====\n{content[:remaining]}\n"
        chunks.append(block)
        total += len(block)
    if not chunks:
        raise EngineeringRunError("No readable tracked source files were found for context.")
    return "".join(chunks)


def validate_patch_paths(patch: str):
    paths = []
    for line in patch.splitlines():
        if not line.startswith("diff --git "):
            continue
        fields = line.split()
        if len(fields) != 4:
            raise EngineeringRunError("Malformed diff header or unsupported path containing spaces.")
        for raw in fields[2:4]:
            value = raw[2:] if raw.startswith(("a/", "b/")) else raw
            path = PurePosixPath(value)
            low = value.lower()
            if "\\" in value or path.is_absolute() or ".." in path.parts:
                raise EngineeringRunError("Patch contains an unsafe path.")
            if path.name.lower() in PROTECTED_NAMES or low.startswith(".env") or any(part.lower().startswith(".env") for part in path.parts) or low.endswith(PROTECTED_SUFFIXES):
                raise EngineeringRunError(f"Patch is not allowed to change protected file: {value}")
            if any(low.startswith(prefix) for prefix in PROTECTED_PREFIXES):
                raise EngineeringRunError(f"Patch is not allowed to change CI/deployment workflow: {value}")
            if any(part in SKIP_PARTS for part in path.parts):
                raise EngineeringRunError(f"Patch targets a generated or dependency directory: {value}")
            paths.append(value)
    if not paths:
        raise EngineeringRunError("Gemini patch did not contain any file changes.")
    return sorted(set(paths))


def _groq_review_json(raw: str):
    review = ai_engineering._json_object(raw)
    findings = review.get("findings")
    required = review.get("required_changes")
    approved = review.get("approved") is True
    if not isinstance(findings, list) or not isinstance(required, list):
        return False, {"approved": False, "findings": ["Malformed Groq review."], "required_changes": []}
    if not approved or findings or required:
        return False, review
    return True, review


async def run_task(repo_path: str, task: str, *, selected_files=None, test_command=None):
    repo = _repo_root(repo_path)
    branch = _run(repo, ["git", "branch", "--show-current"]).stdout.strip()
    if branch in {"main", "master"}:
        raise EngineeringRunError("Automatic edits are disabled on main/master; use a feature branch.")
    if _run(repo, ["git", "status", "--porcelain"]).stdout.strip():
        raise EngineeringRunError("Working tree is not clean. Commit or stash existing changes first.")

    context = build_repository_context(repo, selected_files)
    cycle = await ai_engineering.run_engineering_cycle(task, repository_context=context)
    if cycle.get("status") != "review_approved" or not cycle.get("patch"):
        return {"status": cycle.get("status", "rejected"), "reason": cycle.get("review"), "applied": False, "deployed": False}

    patch = cycle["patch"]
    paths = validate_patch_paths(patch)
    patch_file = repo / ".ai-engineering-candidate.patch"
    if patch_file.exists():
        raise EngineeringRunError("Temporary patch file already exists; remove it manually after inspection.")
    try:
        patch_file.write_text(patch, encoding="utf-8")
        _run(repo, ["git", "apply", "--check", "--whitespace=error", str(patch_file)])
        _run(repo, ["git", "apply", "--whitespace=error", str(patch_file)])
    finally:
        patch_file.unlink(missing_ok=True)

    try:
        command = test_command or ["python", "-m", "compileall", "-q", "swiggy_palace"]
        if isinstance(command, str):
            command = shlex.split(command)
        if not command or not all(isinstance(x, str) for x in command):
            raise EngineeringRunError("Test command must be a non-empty argument list.")
        test_result = _run(repo, command, timeout=300, check=False, safe_test=True)
        if test_result.returncode:
            raise EngineeringRunError("Tests failed; candidate changes will be rolled back.\n" + test_result.stdout[-5000:])

        tracked = set(_tracked_files(repo))
        new_paths = [p for p in paths if p not in tracked and (repo / p).is_file()]
        if new_paths:
            _run(repo, ["git", "add", "--intent-to-add", "--"] + new_paths)
        actual_diff = _run(repo, ["git", "diff", "--binary", "--", *paths]).stdout
        if not actual_diff.strip():
            raise EngineeringRunError("No resulting diff was found after applying the patch.")

        review_prompt = (
            "TASK:\n" + ai_engineering._sanitize(task, ai_engineering.MAX_TASK_CHARS)
            + "\n\nREPOSITORY CONTEXT:\n" + context
            + "\n\nTEST RESULT:\n" + test_result.stdout[-5000:]
            + "\n\nAPPLIED DIFF:\n" + ai_engineering._sanitize(actual_diff, ai_engineering.MAX_DIFF_CHARS)
        )
        raw = await ai_engineering._groq_text(review_prompt, ai_engineering.REVIEW_INSTRUCTION)
        approved, review = _groq_review_json(raw)
        if not approved:
            raise EngineeringRunError("Post-test Groq review rejected the applied diff: " + str(review)[:2500])

        _run(repo, ["git", "reset", "-q", "--", *paths], check=False)
        return {
            "status": "applied_locally_reviewed",
            "branch": branch,
            "changed_files": paths,
            "plan": cycle.get("plan", ""),
            "review": review,
            "tests": {"command": command, "returncode": test_result.returncode, "output": test_result.stdout[-5000:]},
            "applied": True,
            "committed": False,
            "pushed": False,
            "deployed": False,
            "deployment_requires_explicit_approval": True,
        }
    except Exception as exc:
        _run(repo, ["git", "reset", "-q", "--", *paths], check=False)
        try:
            _apply_patch(repo, patch, reverse=True)
        except Exception as rollback_error:
            raise EngineeringRunError(f"{exc}; automatic rollback also failed: {rollback_error}") from exc
        raise


def main():
    parser = argparse.ArgumentParser(description="Gemini + Groq local engineering executor")
    parser.add_argument("--repo", default=".", help="Path to a clean Git feature-branch checkout")
    parser.add_argument("--task", required=True, help="Engineering task")
    parser.add_argument("--files", nargs="*", help="Optional tracked files to provide as model context")
    parser.add_argument("--test-command", help="Explicit test command; default is Python compileall")
    args = parser.parse_args()
    result = asyncio.run(run_task(
        args.repo, args.task, selected_files=args.files, test_command=args.test_command
    ))
    import json
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
