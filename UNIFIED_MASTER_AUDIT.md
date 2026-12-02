# Unified Master Integration Audit

Target: `unified-master`
Repository: `bhushanscience/Rahu-ketu`
Baseline: `main`
Scope: account for every source branch and preserve every unique, compatible feature.

## Completion rules

- Every source branch below must be reviewed and marked as audited.
- Preserve unique behavior; do not blindly copy competing snapshots.
- For duplicate implementations, select one canonical implementation and document the alternatives.
- Keep a branch-to-feature traceability matrix and add regression tests for each integrated workflow.
- Do not deploy or alter the running Termux installation as part of this branch work.
- Never copy secrets, tokens, API hashes, or Telegram session strings into the repository.

## Source branch register (29/29)

| # | Branch | Initial review target | Status |
|---:|---|---|---|
| 1 | `audit/fix-all-features-2026-12-01` | Doremon, MST, AI, engineering checks | Pending full diff audit |
| 2 | `checker-integration` | Compare with main; checker integration | Pending full diff audit |
| 3 | `feat/new-order-quote-paynow-20261202` | Quote, Pay Now, QR, mirror queue | Pending full diff audit |
| 4 | `feature/admin-menu-theme-2026-12-01` | Admin menu and theme | Pending full diff audit |
| 5 | `feature/doremon-mst-integration-2026-11-30` | Doremon + MST + AI integration | Pending full diff audit |
| 6 | `feature/swiggy-palace-full-system` | Swiggy Palace modular system, admin, dashboard | Pending full diff audit |
| 7 | `feature/zoner-ai-gemini` | Gemini provider | Pending full diff audit |
| 8 | `feature/zoner-ai-multi-provider-2026-12-01` | Gemini/Groq provider configuration | Pending full diff audit |
| 9 | `feature/zoner-ai-private-autoreply-fix-2026-12-01` | Private chat auto-reply | Pending full diff audit |
| 10 | `feature/zoner-dialog-resolution-telethon-ai-fix-2026-12-01` | Dialog resolution and Telethon AI | Pending full diff audit |
| 11 | `feature/zoner-mst-ai-manager-2026-12-01` | MST/AI manager | Pending full diff audit |
| 12 | `feature/zoner-telegram-agent` | Telegram AI agent | Pending full diff audit |
| 13 | `fix/customer-facing-neutral-order-updates` | Customer order updates | Pending full diff audit |
| 14 | `fix/dashboard-poller-guard-2026-12-01` | Dashboard poller guard | Pending full diff audit |
| 15 | `fix/doremon-direct-mst-timeout-user-ui` | Direct MST timeout and customer UI | Pending full diff audit |
| 16 | `fix/free-render-telegram-webhook` | Webhook/Render hosting option | Pending full diff audit |
| 17 | `fix/mst-mirror-safety-lock-20261202` | MST mirror queue safety lock | Pending full diff audit |
| 18 | `fix/mst-payment-timeout-2min` | MST payment timeout | Pending full diff audit |
| 19 | `fix/mst-queue-recovery-no-customer-reject` | Queue recovery/retry behavior | Pending full diff audit |
| 20 | `fix/order-services-direct-and-support-tickets-20261202` | Direct order services and support tickets | Pending full diff audit |
| 21 | `fix/owner-reply-takeover-2026-12-01` | Owner reply takeover | Pending full diff audit |
| 22 | `fix/support-queue-routing-20261201` | Support queue routing | Pending full diff audit |
| 23 | `integration/tatkal-unified-orders-2026-12-01` | Unified order lifecycle | Pending full diff audit |
| 24 | `main` | Zoner Shop baseline | Pending full diff audit |
| 25 | `performance/central-fast-response-2026-12-01` | Fast response/performance | Pending full diff audit |
| 26 | `restore/doremon-8-20pm-no-queue` | Doremon no-queue snapshot | Pending full diff audit |
| 27 | `swiggy-palace-advanced-main-merge` | Advanced Swiggy Palace flow | Pending full diff audit |
| 28 | `ui/doremon-clean-menu-20261202` | Doremon menu/UI | Pending full diff audit |
| 29 | `userbot-engine-hardening-2026-11-30` | MST queue engine hardening | Pending full diff audit |

## Initial architecture findings

- `main` contains the Zoner Shop Telegram bot in root `bot.py` (python-telegram-bot + asyncpg).
- Doremon/MST is a separate application snapshot with its own entrypoint, imports, workers, and `dm_*` database tables.
- Swiggy Palace contains a separate customer-order system and dashboard; its older schema includes generic table names such as users/orders/settings/payments.
- These applications cannot safely be combined by concatenating handlers or starting multiple pollers with the same Telegram token.
- The unified runtime needs one application lifecycle, one polling/webhook mode, explicit module registration, isolated database namespaces/migrations, and a single customer-facing menu.
- `checker-integration` appears to be an alternate/identical baseline from the initial branch inventory; confirm with full diff before marking duplicate.

## Integration workstreams

1. Branch-by-branch diff and source-file inventory.
2. Feature matrix with canonical source branch and destination module.
3. Shared runtime and single bot entrypoint.
4. Unified menu and role-aware customer/admin navigation.
5. Zoner Shop module.
6. Doremon order/MST module and queue safety.
7. Swiggy Palace manual-order module.
8. AI provider abstraction and customer/admin boundaries.
9. Support tickets, owner takeover, queue routing.
10. Database isolation, migrations, backup/rollback plan.
11. Automated tests, duplicate-poller guard, startup and health checks.
12. Termux integration guide; deployment only after separate explicit approval.

## Current status

This file records the complete source-branch scope and initial architecture findings. It does **not** claim that all 29 diffs have been fully audited, that integration is complete, or that the bot is production-ready.
