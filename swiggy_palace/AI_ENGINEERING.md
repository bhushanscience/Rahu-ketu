# Rahu Ketu AI Engineering

This is a **local development tool**, not a production Telegram command and not part of the customer-facing ZoNer AI action runtime.

## Selected configuration

- Development: automatic candidate generation and local patch application.
- Lead engineer: existing Gemini API (GEMINI_API_KEY).
- Independent reviewer: existing Groq API (GROQ_API_KEY) on every change.
- Tests: run after patch application; a failing test causes automatic rollback.
- Final review: Groq reviews the exact applied diff and test output; any finding or malformed response causes rollback.
- Deployment: manual explicit approval only. The tool never commits, pushes, invokes Render, or changes production settings.

Both API keys must be available as environment variables in the trusted development environment. Do not paste keys into task prompts or repository files.

## Run

Use a local checkout of this repository on a feature branch. The working tree must be clean.

~~~bash
export GEMINI_API_KEY="..."
export GROQ_API_KEY="..."
python -m swiggy_palace.ai_engineering_runner \
  --repo . \
  --task "Describe the code change you want"
~~~

Optionally provide exact tracked source files as model context:

~~~bash
python -m swiggy_palace.ai_engineering_runner \
  --repo . \
  --files swiggy_palace/zoner_ai.py swiggy_palace/admin_panel.py \
  --task "Describe the requested change" \
  --test-command "python -m unittest discover -s tests -v"
~~~

Default verification is Python compilation of swiggy_palace/. Use a test command appropriate to the change when needed. Test commands run without database credentials, Telegram tokens, admin tokens, or Gemini/Groq API keys in their environment.

## What the executor does

1. Confirms a clean Git worktree and refuses main/master.
2. Builds a bounded context from tracked files, excluding common secret and runtime-data files.
3. Asks Gemini to plan and generate a unified diff.
4. Requires a valid, clean Groq review before applying the patch.
5. Rejects path traversal, secret files, database/session files, Render/Docker/Procfile configuration, and GitHub workflow changes.
6. Applies the diff locally and runs the requested verification command.
7. Sends the exact resulting diff and test output to Groq for a second independent review.
8. Rolls back the generated patch if tests fail, Groq rejects it, the provider response is malformed, or another verification step errors.
9. Leaves successful changes in the local working tree, **uncommitted and unpushed**.

## Boundaries

- It does not execute model-generated shell commands. The test command is supplied by the operator and is passed as an argument list without a shell.
- It does not connect to the live Telegram admin panel. This prevents a production bot message from becoming arbitrary source-code execution.
- It does not access customer/order/payment records or Telegram session data.
- It does not commit, push, deploy, alter Render settings, or change production data.
- A separate human/operator review is required before committing or pushing. Every production deployment still requires a separate explicit approval.
- Run only in a trusted development checkout. Do not point it at a production server's live working directory.
