# Unified Master Integration Plan

Target: `unified-master`
Repository: `bhushanscience/Rahu-ketu`
Base: `main`
Status: planning/audit stage; this is not a deployable release.

## Goal

Deliver one Telegram bot process with one customer-facing menu and one admin menu. Keep the existing Zoner Shop, Doremon/MST, Swiggy Palace, AI, support, and operations capabilities available as modules.

## Canonical menu

Customer:
- Home
- Shop
- My Orders
- New Order
- Wallet
- Offers / Referrals
- Support
- Help

Admin (owner/admin authorization only):
- Dashboard
- Orders & Quotes
- MST Queue
- Products & Stock
- Payments
- Support Tickets
- AI Assistant
- Users & Reports
- Settings

Menus must be generated from one router/menu registry. Module handlers must not independently register competing catch-all handlers.

## Integration boundaries

1. Keep one Telegram Application and one polling/webhook entrypoint.
2. Load feature modules through a central application factory.
3. Keep secrets in environment variables only; never commit tokens, API keys, session strings, or database credentials.
4. Use explicit database namespaces/migrations. Existing Zoner Shop generic tables (e.g. users/orders/settings/payments) must not collide with Doremon's dm_* tables or Swiggy Palace tables.
5. Do not start a second polling loop from an imported module. MST Telethon workers are separate client sessions, not another Bot API poller.
6. All payment, cancellation, refund, owner takeover, and deployment actions require authorization and explicit confirmation.
7. Preserve order idempotency, queue locks, retry/recovery behavior, and payment verification boundaries.

## Modules to integrate

- Zoner Shop: catalogue, product stock, wallet, referrals, rewards, auto-delivery, admin product controls.
- Doremon order flow: cart link, address link, quantity, quote/negotiation, admin acceptance, customer status.
- MST engine: account pool, queue, mirror safety, QR generation, payment verification, tracking, timeout/recovery.
- ZoNer AI: Gemini/Groq provider strategy, customer support replies, admin intent planning with allowlisted actions.
- Support: tickets, queue routing, owner reply takeover, neutral customer updates.
- Swiggy Palace: advanced manual-order flow, admin operations and dashboard features where compatible.
- Operations: webhook/health endpoints, single-worker guard, structured logging, validation workflows.

## All 29 source branches tracked

- audit/fix-all-features-2026-12-01
- checker-integration
- feat/new-order-quote-paynow-20261202
- feature/admin-menu-theme-2026-12-01
- feature/doremon-mst-integration-2026-11-30
- feature/swiggy-palace-full-system
- feature/zoner-ai-gemini
- feature/zoner-ai-multi-provider-2026-12-01
- feature/zoner-ai-private-autoreply-fix-2026-12-01
- feature/zoner-dialog-resolution-telethon-ai-fix-2026-12-01
- feature/zoner-mst-ai-manager-2026-12-01
- feature/zoner-telegram-agent
- fix/customer-facing-neutral-order-updates
- fix/dashboard-poller-guard-2026-12-01
- fix/doremon-direct-mst-timeout-user-ui
- fix/free-render-telegram-webhook
- fix/mst-mirror-safety-lock-20261202
- fix/mst-payment-timeout-2min
- fix/mst-queue-recovery-no-customer-reject
- fix/order-services-direct-and-support-tickets-20261202
- fix/owner-reply-takeover-2026-12-01
- fix/support-queue-routing-20261201
- integration/tatkal-unified-orders-2026-12-01
- main
- performance/central-fast-response-2026-12-01
- restore/doremon-8-20pm-no-queue
- swiggy-palace-advanced-main-merge
- ui/doremon-clean-menu-20261202
- userbot-engine-hardening-2026-11-30

## Audit findings to respect

- `checker-integration` compares identical to `main`; it contributes no unique diff.
- Multiple Doremon/MST branches are alternate snapshots of the same large `doremon_bot.py`, `mst_userbot.py`, and AI files. Do not merge them as independent bots or copy whole snapshots over each other.
- The Doremon code uses `dm_*` tables, while Zoner Shop uses generic table names. Database namespace and migration compatibility must be resolved before runtime integration.
- `feature/swiggy-palace-full-system` and `swiggy-palace-advanced-main-merge` include separate Swiggy Palace application/bot functionality; decide which flows can share the master router and which remain optional modules.
- `userbot-engine-hardening-2026-11-30` adds a distinct MST queue engine and tests; compare its behavior against the latest queue/mirror safety fixes before selecting the canonical implementation.
- Preserve branch-specific fixes by behavior, not by blindly merging commits.

## Required implementation and test gates

1. Inventory every branch's changed paths, functions, migrations, dependencies, and tests.
2. Build a feature-to-source-branch matrix; mark each unique feature as integrated and tested.
3. Select canonical implementations for Doremon, MST queue, AI, support, and Swiggy Palace.
4. Implement the central menu/router and a single application lifecycle.
5. Isolate/migrate database schemas without dropping or rewriting live data.
6. Add tests for menu visibility/authorization, order state transitions, duplicate updates, queue locking/recovery, payment idempotency, AI action allowlists, and single-poller startup.
7. Run syntax checks, unit tests, schema tests, and a clean startup test using dummy credentials.
8. Only after passing gates, prepare deployment instructions and request separate deployment approval.

## Deployment policy

No deployment is authorized by this plan. Deploy only after the owner explicitly approves the exact target service and release. Do not paste secrets into chat or commit them to Git.
