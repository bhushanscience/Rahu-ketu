# Unified Master Feature Matrix

Target branch: `unified-master`  
Repository: `bhushanscience/Rahu-ketu`  
Runtime target: root `bot.py` only  
Audit date: 2026-12-03

## Runtime invariants

- One Telegram Bot API token and one python-telegram-bot `Application`.
- Legacy embedded/standalone Telegram poller entrypoints are disabled; only root `bot.py` may poll.
- Root `bot.py` owns the only polling loop.
- A PostgreSQL advisory lock prevents a second unified process using the same database from starting polling.
- Doremon is an importable feature module. Its former standalone Application, webhook listener and polling entrypoint have been removed.
- Doremon callback data is namespaced under `d:`; Shop callbacks remain in their own namespace.
- Shop data remains in its existing public tables; Doremon uses `dm_*` tables. Doremon's optional dashboard reads the same `dm_*` data and never starts another Telegram bot.
- Production Termux files/database and `main` are not modified. No deployment has been run.

## Branch traceability

| # | Source branch | Canonical destination / disposition | Status |
|---:|---|---|---|
| 1 | `audit/fix-all-features-2026-12-01` | Used as audit checklist; compatible fixes reviewed against Doremon baseline | Reviewed |
| 2 | `checker-integration` | Same as `main`; no unique runtime changes | Duplicate of main |
| 3 | `feat/new-order-quote-paynow-20261202` | Doremon order flow: quantity, quotation, Pay Now, QR delivery | Integrated |
| 4 | `feature/admin-menu-theme-2026-12-01` | Doremon dark owner panel, menu editor, unified central-system entry | Integrated |
| 5 | `feature/doremon-mst-integration-2026-11-30` | Shared Doremon handlers, MST userbot, order lifecycle and AI controls | Integrated |
| 6 | `feature/swiggy-palace-full-system` | Compatible customer/admin workflows ported; optional read-only dashboard uses Doremon schema; no second Telegram bot | Selective integration |
| 7 | `feature/zoner-ai-gemini` | ZoNer Gemini provider | Integrated |
| 8 | `feature/zoner-ai-multi-provider-2026-12-01` | Gemini/Groq/Refuseless provider routing, circuit breaker and health snapshot | Integrated |
| 9 | `feature/zoner-ai-private-autoreply-fix-2026-12-01` | Private-chat opt-in auto-reply and owner takeover | Integrated |
| 10 | `feature/zoner-dialog-resolution-telethon-ai-fix-2026-12-01` | Shared Telethon dialog resolver and Central System cache | Integrated |
| 11 | `feature/zoner-mst-ai-manager-2026-12-01` | MST AI Manager and service status controls | Integrated |
| 12 | `feature/zoner-telegram-agent` | TG AI Control adapter and allowlisted admin actions | Integrated |
| 13 | `fix/customer-facing-neutral-order-updates` | Neutral/branded customer status and payment updates | Integrated |
| 14 | `fix/dashboard-poller-guard-2026-12-01` | Single Application, one polling loop, advisory-lock guard | Integrated |
| 15 | `fix/doremon-direct-mst-timeout-user-ui` | 30-second quote response timeout and customer-facing recovery messages | Integrated |
| 16 | `fix/free-render-telegram-webhook` | Webhook runtime deliberately removed; one polling process is the selected deployment mode | Superseded by single-poller design |
| 17 | `fix/mst-mirror-safety-lock-20261202` | Per-client quarantine and recovery; quarantined clients cannot return to healthy pool | Integrated |
| 18 | `fix/mst-payment-timeout-2min` | Older two-minute policy replaced with five-minute post-QR customer deadline | Superseded |
| 19 | `fix/mst-queue-recovery-no-customer-reject` | Provider retry/recovery and no false waiting entry when no real provider pool exists | Integrated |
| 20 | `fix/order-services-direct-and-support-tickets-20261202` | Direct order services and independent support tickets | Integrated |
| 21 | `fix/owner-reply-takeover-2026-12-01` | Owner reply detection and timed auto-reply takeover | Integrated |
| 22 | `fix/support-queue-routing-20261201` | Ticket-scoped customer support, existing-ticket reuse and admin routing | Integrated |
| 23 | `integration/tatkal-unified-orders-2026-12-01` | Unified order/session lifecycle and Tatkal waiting-list handling | Integrated |
| 24 | `main` | Root Zoner Shop, wallet, products, stock, orders, referral and admin functions | Retained as runtime base |
| 25 | `performance/central-fast-response-2026-12-01` | Cached Central System snapshot and refresh coalescing | Integrated |
| 26 | `restore/doremon-8-20pm-no-queue` | Direct food-order processing; waitlist used only for actual shared MST service sessions | Integrated |
| 27 | `swiggy-palace-advanced-main-merge` | Legacy competing bot snapshot; equivalent current flows selected rather than duplicate runtime | Superseded |
| 28 | `ui/doremon-clean-menu-20261202` | Doremon menu and customer-facing navigation | Integrated |
| 29 | `userbot-engine-hardening-2026-11-30` | Quarantine-safe release, provider-pool readiness checks and clean Telethon shutdown | Selective integration |

## Integrated behavior checks

- Swiggy customer flow: cart link, address link, optional screenshot, quantity, order creation.
- Duplicate/parallel protection: one active food order per customer; one open support ticket per customer.
- Quote and payment: 30-second quote response window; QR is generated only after Pay Now; five-minute deadline starts after QR delivery.
- Late payment proofs are sent for manual reconciliation; rejected orders are not automatically reopened.
- Refund requests are recorded and reviewed by admins; approval does not automatically transfer money.
- Auto-delivery skips customers with open support tickets.
- MST: healthy sessions are isolated from quarantined sessions; no customer waitlist is created if no provider sessions were configured; admin pause/unpause controls persist blocked accounts and are covered by tests.
- AI: Gemini/Groq/Refuseless failover with circuit breaker; normal private customer messages reach ZoNer AI without `/ai`; AI cannot mark payments verified or perform privileged actions without the existing admin confirmation workflow.
- Admins: Shop and Doremon admin allowlists are synchronized.
- Optional dashboard: read-only, bearer-token protected, disabled by default, and hosted in the same process without a second Telegram poller.

## CI validation

- Unified runtime compile/import checks: Python 3.11 and 3.12.
- Swiggy Palace CI: PostgreSQL-backed schema and feature tests.
- Latest completed run: 19 tests passed on Python 3.11 and 3.12; compile, unified import, single-poller enforcement, schema idempotence, dashboard auth, AI failover/circuit breaker, MST pool readiness, account pause/unpause and shutdown are covered.
- These are code/schema tests, not live Telegram, live MST-provider, payment, or production-host tests.

## Remaining release gates

- Complete selective review of the legacy Swiggy Palace dashboard's write operations and any unique role-based permission behavior before porting them; current dashboard is read-only and the Telegram admin panel remains authoritative.
- The legacy Swiggy Palace web dashboard's write APIs and any web-only role permissions are not ported; equivalent operational controls remain in the unified Telegram admin panel. The optional dashboard in this branch is read-only.
- Run end-to-end Telegram tests with test bot credentials and a disposable PostgreSQL database; validate live MST behavior only in an explicitly approved test environment.
- Prepare a migration/rollback checklist for the existing Termux database before production replacement.
- Do not switch, stop, or deploy the running Termux bot until a separate explicit production-switch approval is given.
