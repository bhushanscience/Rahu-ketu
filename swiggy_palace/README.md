# Swiggy Palace

Manual Swiggy-order coordination service. This project is isolated under `swiggy_palace/`; existing repository projects and DataSafe work are preserved.

## Included foundation
- PostgreSQL schema for customers, role-based admins, orders, quotation versions, separate order/service-charge payments, QR templates, payment proofs, chat, tickets, offers, reviews, tips, terms, audit logs and backup records.
- Database constraints for one active order per customer, one open ticket per customer and unique UTR values.
- Environment template with no real credentials.
- Next implementation stage: Telegram persistent bottom keyboard, customer order workflow, admin controls and mobile dashboard with fixed bottom navigation.

## Deployment requirements
1. Create PostgreSQL and apply `schema.sql`.
2. Configure values from `.env.example` as host secrets.
3. Run one Telegram polling worker only; do not start duplicate getUpdates workers.
4. Configure private object storage and encrypted backup destination before collecting customer files.
5. Use a business payment account controlled by an appropriately authorized adult. Payment screenshots and QR images are not proof by themselves; an authorized admin must verify transaction records and UTR.

This is a committed foundation, not a claim that all requested flows have passed end-to-end tests or are deployed. Never use real customer data until authentication, file storage, backups and all workflow tests are complete.
