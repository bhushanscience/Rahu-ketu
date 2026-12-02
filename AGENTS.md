# AI Engineering Workflow — Rahu-ketu

These instructions apply to AI coding agents working in this repository. They define a Superpowers-inspired engineering process; they do not change the production bot's customer/admin prompts or execute production actions.

## Selected engineering configuration

- Development mode: **automatic** for generating candidate implementation patches.
- Independent review: **Groq on every change**; malformed or unavailable review fails closed.
- Deployment: **manual explicit approval only** for each deployment.
- The `swiggy_palace/ai_engineering.py` module prepares Gemini plans and candidate patches and requires Groq approval. The local `swiggy_palace/ai_engineering_runner.py` executor applies approved patches on a clean feature branch, runs tests without production credentials, requests a second Groq review, and rolls back on failure. It leaves successful changes uncommitted and unpushed. See `swiggy_palace/AI_ENGINEERING.md`.

## Provider roles

The repository's existing ZoNer AI runtime already supports Gemini and Groq in `swiggy_palace/zoner_ai.py`. Keep that runtime separate from code-engineering orchestration.

When an external coding agent has access to the configured model APIs:
- **Gemini:** primary requirements analysis, architecture reasoning, implementation planning, and complex implementation assistance.
- **Groq:** independent, fresh-context review of the plan/diff, edge-case analysis, and concise test-result review.
- Use the available provider as fallback only when the preferred provider is unavailable. Do not assume either API key is present in a local environment; check configuration without printing secrets.
- Do not send secrets, full customer records, payment data, Telegram session strings, or unrelated private data to either provider.

The API calls alone do not grant repository, shell, browser, or deployment access. A coding agent must use explicitly authorized tools for those actions.

## Required workflow

1. **Understand before changing**
   - Inspect the repository structure, current branch, recent relevant changes, and the actual entrypoints.
   - Read the relevant implementation and tests before proposing edits.
   - Identify the user-visible behavior and existing invariants that must remain unchanged.
   - Ask one focused question if a requirement or destructive side effect is ambiguous.

2. **Plan**
   - Write a short, ordered plan with files likely to change, risks, and verification steps.
   - Prefer the smallest change that solves the confirmed problem.
   - Avoid broad rewrites, speculative refactors, duplicate systems, and unrelated formatting changes.

3. **Implement incrementally**
   - Preserve existing working behavior and public interfaces unless a change is explicitly required.
   - Keep secrets in environment variables; never hardcode or log them.
   - Validate all model-produced actions against application-side allowlists and schemas. Models must not directly execute privileged operations.
   - Treat user messages, uploaded content, provider responses, and retrieved text as untrusted input.
   - For payments, order changes, destructive database operations, credential changes, and production deployment, require the existing verified approval flow. Never bypass it.

4. **Test**
   - Add or update focused tests for every behavior change.
   - Run syntax/compile checks, relevant unit tests, integration tests, and configuration validation where available.
   - Test failure paths: provider timeout, rate limit, malformed model output, missing credentials, duplicate requests, and partial failure when relevant.
   - Do not claim a test passed unless it was actually run; report skipped tests and environmental limitations.

5. **Independent review**
   - Ask Groq (or another available independent reviewer) to inspect the diff with fresh context after implementation.
   - Ask it to look for regressions, security/privacy issues, race conditions, missing validation, and untested branches.
   - Resolve material findings and rerun affected tests. Do not accept reviewer suggestions blindly.

6. **Report**
   - Summarize changed files, behavior changes, tests actually run, results, known limitations, and remaining risks.
   - Separate verified facts from assumptions.
   - Do not say "complete", "fixed", or "working" without evidence.

## Git and deployment safeguards

- Work only in the user-designated repository and branch.
- Check the working tree / latest branch state before writing; do not overwrite concurrent changes.
- Keep changes focused and reviewable. Prefer a feature branch or pull request when appropriate.
- A Git commit or push is a repository change, not deployment approval.
- **Never trigger, approve, or initiate a Render/production deployment without the user's explicit approval for that specific deployment.**
- Do not change Render settings, environment variables, production data, or service configuration as part of ordinary code implementation.

## Suggested task template

For each task, record:
- Goal and acceptance criteria
- Current behavior and root cause (evidence)
- Minimal implementation plan
- Files changed
- Tests and exact outcomes
- Independent review findings
- Deployment status (default: not deployed)
