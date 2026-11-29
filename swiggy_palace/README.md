# Swiggy Palace

Manual Swiggy-order coordination bot and owner dashboard, isolated under `swiggy_palace/`. Existing repository projects are preserved.

## Customer order flow

1. Customer starts the Telegram bot; no separate customer login is required.
2. Customer sends the delivery-address HTTPS link first.
3. Customer sends the cart HTTPS link and a cart screenshot (or types `SKIP`).
4. Customer enters quantity and optional instructions.
5. Admin reviews the order and sends a quotation.
6. Customer accepts with `/quoteaccept ORDER_ID` or sends a counteroffer with `/quotenegotiate ORDER_ID AMOUNT`.
7. Admin issues two separately tracked payment requests as applicable: `SWIGGY_ORDER` and `SERVICE_CHARGE`. QR screenshots and UTRs are submitted by the customer and manually verified by an authorized admin.
8. After all required payments are verified, admin shares an HTTPS tracking link.
9. The worker sends the delivery reminder, records customer delivery confirmation, and only auto-completes when there is no open support ticket or dispute.

## Telegram customer features

- Persistent menu: Place Order, My Orders, Offers, Live Chat, Support, Rate Us, Tip, Contact and Cancel.
- Active-order duplicate protection, order history and status notifications.
- Customer cancellation requests: `/cancelorder ORDER_ID reason`.
- Refund requests: `/refund ORDER_ID reason`.
- Ratings after delivery: `/rate ORDER_ID 1-5 [feedback]`.
- Tip requests: `/tip ORDER_ID AMOUNT`.
- Live-chat text, photo and document attachments; `/endchat` closes the conversation.

## Telegram owner controls

- `/admin` opens the inline owner control panel.
- `/orders`, `/quote ORDER_ID FOOD_AMOUNT SERVICE_CHARGE`, `/quoteaccept ORDER_ID`, `/quotenegotiate ORDER_ID AMOUNT`, `/reject ORDER_ID [reason]`.
- `/proofs`, `/verifyproof PROOF_ID yes|no`, `/track ORDER_ID HTTPS_URL`.
- Upload a payment QR for one order with a photo caption: `QR ORDER_ID SWIGGY_ORDER|SERVICE_CHARGE AMOUNT`.
- Save a reusable QR template with a photo caption: `SAVEQR SWIGGY_ORDER|SERVICE_CHARGE LABEL`.
- `/reply CONVERSATION_ID message`, `/tickets`, `/closeticket TICKET_ID`, `/block USER_ID reason`, `/unblock USER_ID`, and `/broadcast message`.

## Admin dashboard

The mobile-friendly dashboard is served at `/` by the FastAPI web service. It uses the private `ADMIN_API_TOKEN` header and includes:

- Overview and order search/detail/status updates.
- Quotations, tracking links, QR template creation and QR issuance.
- Payment-proof review, customer block/unblock, support-ticket management and live-chat replies.
- Offers, refund requests, review moderation, tip requests, reports and broadcast queue.
- Pause/resume new orders.

The Telegram worker owns polling, queued notifications and delivery scheduling. Keep exactly one polling worker active to avoid Telegram `getUpdates` conflicts. The dashboard service sets `RUN_TELEGRAM_BOT=false` so it never starts a second poller.

## Data and deployment

- PostgreSQL uses the isolated `doremoon_swiggy` schema. Startup migrations are idempotent and do not drop or alter the existing `public` schema.
- Use `swiggy_palace/render.yaml` for the dashboard web service and the single Telegram worker.
- Required secrets: `DATABASE_URL`, `TELEGRAM_BOT_TOKEN`, `OWNER_TELEGRAM_ID`, `ADMIN_API_TOKEN`, and `CUSTOMER_API_SECRET` (the latter is for internal customer API routes).
- Other optional settings: `BUSINESS_CONTACT`, `QR_EXPIRY_MINUTES`, `DELIVERY_REMINDER_MINUTES`, `DELIVERY_AUTO_COMPLETE_MINUTES`, `TERMS_VERSION`.
- Never commit live tokens, payment QR credentials, database URLs or customer private data.

## Validation and production prerequisites

GitHub Actions runs Python compilation and PostgreSQL schema/constraint tests. This is not an end-to-end Telegram or live-payment test.

Before accepting real orders/payments, configure and verify the Render services and secrets, confirm the authorized business payment accounts, test both payment legs and UTR review with test transactions, and configure private offsite file/database backups with a tested restore procedure. Telegram file IDs are currently used for uploaded images; a dedicated encrypted object-storage integration and independent backup/restore automation remain external production tasks. The dashboard currently uses a single owner API token; granular role-based dashboard sessions and multi-admin permission enforcement remain future hardening work.
