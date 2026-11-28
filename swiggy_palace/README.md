# Swiggy Palace

Manual Swiggy-order coordination service, isolated under `swiggy_palace/`. Existing repository projects are preserved.

## Committed in this first implementation pass
- PostgreSQL schema for customers, admins, orders, quotation versions, separate order/service-charge payment records, QR templates, payment proofs, conversations, tickets, reviews, offers, tips, terms, logs and backup records.
- Telegram bot with a persistent bottom reply keyboard, customer registration, cart/address/quantity/instructions order intake, active-order duplicate constraint, My Orders, published Offers, basic Live Chat and Support entry points.
- FastAPI service with health check, token-protected order/dashboard/offer reads and basic order status update endpoint.
- Mobile dashboard shell with fixed bottom navigation: Home, Orders, Chat, Offers and Profile.
- Render blueprint for a separate web service and a single Telegram worker.

## Setup
1. Create PostgreSQL and run `psql "$DATABASE_URL" -f schema.sql` from this directory.
2. Copy the keys in `.env.example` into Render environment settings. Set a strong random `ADMIN_API_TOKEN`.
3. Deploy using this directory's `render.yaml`; add `DATABASE_URL`, `TELEGRAM_BOT_TOKEN`, `OWNER_TELEGRAM_ID`, and dashboard token as required.
4. Keep exactly one Telegram polling worker active to avoid Telegram getUpdates conflicts.
5. Use private object storage and encrypted independent backups before collecting customer files.
6. Use a business payment account controlled by an appropriately authorized adult. Payment screenshots and QR images alone are not proof; an authorized admin must verify the transaction and UTR.

## Not yet complete / not yet validated
Quotation negotiation, QR issuance/expiry, payment proof review and verification, full role-based admin permissions, synchronized WebSocket chat, support escalation, timed delivery auto-completion, review moderation, offer editing/version controls, tips, backup jobs/restore tests, file storage, and full terms-consent flow still need implementation. The current dashboard's Chat tab is a placeholder. No deployment or end-to-end test has been performed yet.

Do not accept real orders or customer payments until the remaining workflows, authentication, storage, backups and tests are complete.
