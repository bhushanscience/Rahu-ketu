# Doremoon Swiggy

Manual Swiggy-order coordination service, isolated under `swiggy_palace/`. Existing repository projects are preserved.

## Committed in this first implementation pass
- PostgreSQL schema for customers, admins, orders, quotation versions, separate order/service-charge payment records, QR templates, payment proofs, conversations, tickets, reviews, offers, tips, terms, logs and backup records.
- Telegram bot with a persistent bottom reply keyboard, customer registration, cart/address/quantity/instructions order intake, active-order duplicate constraint, My Orders, published Offers, basic Live Chat and Support entry points.
- FastAPI service with health check, token-protected order/dashboard/offer reads and basic order status update endpoint.
- Mobile dashboard shell with fixed bottom navigation: Home, Orders, Chat, Offers and Profile.
- Render blueprint for a separate web service and a single Telegram worker.

## Setup
1. Set `DATABASE_URL` to the existing PostgreSQL connection. The application creates and uses its own `doremoon_swiggy` schema; it does not drop or modify tables in the existing `public` schema.
2. The Telegram worker and dashboard run the idempotent schema bootstrap from `db.py` on startup.
2. Copy the keys in `.env.example` into Render environment settings. Set a strong random `ADMIN_API_TOKEN`.
3. Deploy using this directory's `render.yaml`; add `DATABASE_URL`, `TELEGRAM_BOT_TOKEN`, `OWNER_TELEGRAM_ID`, and dashboard token as required.
4. Keep exactly one Telegram polling worker active to avoid Telegram getUpdates conflicts.
5. Use private object storage and encrypted independent backups before collecting customer files.
6. Use a business payment account controlled by an appropriately authorized adult. Payment screenshots and QR images alone are not proof; an authorized admin must verify the transaction and UTR.

## Implemented workflow pieces
- Telegram commands: `/quote ORDER_ID FOOD_AMOUNT SERVICE_CHARGE`, `/quoteaccept ORDER_ID`, `/quotenegotiate ORDER_ID AMOUNT`, `/reject ORDER_ID [reason]`, `/proofs`, `/verifyproof PROOF_ID yes|no`, and `/track ORDER_ID HTTPS_URL`.
- Customer payment screenshot: send photo with caption `PROOF PAYMENT_ID UTR` (use `NONE` if no UTR). Delivery reminder includes Delivered/Problem confirmation buttons.
- Admin sends a QR image with caption `QR ORDER_ID SWIGGY_ORDER|SERVICE_CHARGE AMOUNT`; customer sends payment screenshot with caption `PROOF PAYMENT_ID UTR` (or `NONE`). QR expires after configured minutes; proofs remain pending until manually reviewed.
- API routes cover quote creation/decision, QR issue, payment proof, verification, tracking, support tickets, reviews, offers and pause-new-orders. Customer ownership is checked on customer API routes; use the Telegram bot for customer-facing interactions.
- Delivery scheduler queues the 45-minute reminder and conditionally marks orders `AUTO_COMPLETED` at 60 minutes only when no open ticket or dispute is present. The Telegram worker dispatches queued reminders.
- CI runs Python compilation and PostgreSQL schema/constraint tests.

## Still incomplete / external setup required
The dashboard is still a basic mobile shell; its Chat tab is a placeholder and it does not yet provide full CRUD controls for all workflows. Full role-based authorization (beyond owner Telegram command checks and a single dashboard API token), WebSocket chat synchronization, QR template manager, review moderation, tip workflow, terms acceptance, secure customer file storage, encrypted offsite backups/restore drills, customer photo/document chat, and end-to-end notification coverage still need implementation. CI validates compilation and selected database constraints only; it is not an end-to-end production test. No deployment has been performed.

Do not accept real orders or customer payments until the remaining workflows, authentication, storage, backups and tests are complete.
