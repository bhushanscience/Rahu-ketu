# Unified Master Architecture (Implementation Plan)

## Product goal
One Telegram bot identity, one user-facing menu, one owner/admin panel, one application lifecycle. Feature modules remain internally separated so their databases and workflows do not collide.

## Proposed customer menu
- 🛍 Shop
- 📦 My Orders
- 🧾 Place Swiggy Order
- 💳 Wallet / Payments
- 🎁 Offers & Referrals
- 🤖 AI Help
- 🆘 Support / Live Chat
- 👤 Profile
- ℹ️ Help

## Proposed admin menu
- 📊 Overview / Reports
- 🛍 Shop Products & Stock
- 💰 Wallet / Payment Review
- 📦 Zoner Orders
- 🧾 Swiggy Palace / Doremon Orders
- 🤖 AI Controls
- 🧑‍💻 Support Queue / Owner Takeover
- 🔁 MST Queue / Recovery
- 📣 Broadcast / Announcements
- ⚙️ Settings / Admins
- 🩺 Health / Diagnostics

## Runtime design
- Keep one Application instance and exactly one polling OR webhook runner.
- Root bot.py is the candidate host because it already owns the Zoner Shop customer and admin UI. This is provisional until the Termux startup command and runtime version are confirmed.
- Convert Doremon and Swiggy Palace entrypoints into importable modules exposing register_handlers(application) plus explicit startup/shutdown hooks. They must not call run_polling() when imported.
- Namespace module state and callback data (for example shop:*, doremon:*, palace:*, support:*, admin:*) to prevent handler collisions.
- Do not share in-memory conversation state between modules unless there is an explicit adapter.
- Use one config loader with environment-variable validation; never commit real credentials.

## Database isolation
- Preserve Zoner Shop's existing tables (users, orders, payments, etc.) until a verified migration plan exists.
- Preserve Doremon's dm_* table namespace.
- Place Swiggy Palace tables in a dedicated schema or rename/prefix them after a full SQL dependency audit; its generic table names must not be allowed to collide with Shop tables.
- Add idempotent migrations, transaction boundaries, backup instructions, and rollback checks before changing any existing database.
- Do not automatically run destructive migrations during import or bot startup.

## Payment and order safety
- Keep Shop wallet/payment logic separate from manual Swiggy order proof review.
- Keep service charge and restaurant bill as distinct payment purposes.
- A payment confirmation must be idempotent; duplicate updates must not create duplicate orders.
- Keep payment deadline configuration explicit and distinct from MST's own displayed QR expiry/verification behavior.
- Customer-visible status must be based on persisted state, not AI-generated claims.
- AI may classify or draft; privileged operations require authorization and explicit confirmation by a verified admin.

## Single-poller safety
- Add a startup lock/lease so a second process using the same bot token exits before polling.
- Keep webhook and polling modes mutually exclusive.
- Add health endpoint and graceful shutdown for database pools, workers, and Telethon clients.
- Never start multiple bot processes with the same token as a deployment workaround.

## Branch integration gates
For each of the 29 branches:
1. Compare complete file list and diff against baseline.
2. Extract feature/fix/test/schema changes.
3. Assign each unique capability to one destination module.
4. Resolve competing snapshots by tests and behavior, not by branch date or file size.
5. Add regression tests and update the traceability matrix.
6. Mark integrated only after tests pass.

## Termux integration
1. Back up the current working directory and database before switching code.
2. Confirm exact startup script, Git branch, uncommitted changes, Python version, and installed dependencies.
3. Pull/check out unified-master only after the branch passes tests.
4. Install dependencies in the existing virtual environment.
5. Configure environment variables locally; never paste secrets into chat or GitHub.
6. Run one bot process only and verify /start, Shop, order flow, support, and admin functions.
7. Keep the previous working branch and database backup for rollback.

## Render deployment (only after separate approval)
1. Create or select the intended Render service; do not reuse the live service until configuration is reviewed.
2. Set repository to bhushanscience/Rahu-ketu, branch unified-master, runtime Python.
3. Configure required environment variables in Render's dashboard (not in code).
4. Set one start command, one worker/instance for polling mode, and health check.
5. Ensure Termux polling is stopped before Render polling starts if both use the same bot token.
6. Deploy only after explicit approval for that exact deployment.
7. Verify health, /start, user menu, owner panel, order flow, payment status, support, logs, and database connectivity.
8. Roll back to the previous known-good commit if any critical test fails.

## Important non-goals
- Do not start the 29 branches as 29 separate bots.
- Do not run multiple polling loops with the same token.
- Do not merge generic SQL schemas without isolation.
- Do not enable AI to autonomously approve payments, cancel orders, modify credentials, or deploy production.