ALTER TABLE orders ADD COLUMN IF NOT EXISTS rejection_reason TEXT;
ALTER TABLE orders ADD COLUMN IF NOT EXISTS accepted_at TIMESTAMPTZ;
ALTER TABLE orders ADD COLUMN IF NOT EXISTS dispute_reason TEXT;
ALTER TABLE orders ADD COLUMN IF NOT EXISTS auto_complete_due_at TIMESTAMPTZ;
ALTER TABLE orders ADD COLUMN IF NOT EXISTS service_charge_required BOOLEAN NOT NULL DEFAULT FALSE;
ALTER TABLE orders ADD COLUMN IF NOT EXISTS customer_confirmed_delivery BOOLEAN NOT NULL DEFAULT FALSE;
ALTER TABLE orders ADD COLUMN IF NOT EXISTS paused_at TIMESTAMPTZ;
ALTER TABLE payments ADD COLUMN IF NOT EXISTS qr_template_id BIGINT REFERENCES qr_templates(id);
ALTER TABLE payments ADD COLUMN IF NOT EXISTS qr_custom BOOLEAN NOT NULL DEFAULT FALSE;
ALTER TABLE payments ADD COLUMN IF NOT EXISTS expires_at TIMESTAMPTZ;
ALTER TABLE payments ADD COLUMN IF NOT EXISTS required BOOLEAN NOT NULL DEFAULT TRUE;
ALTER TABLE payments ADD COLUMN IF NOT EXISTS notes TEXT;
ALTER TABLE payment_proofs ADD COLUMN IF NOT EXISTS review_note TEXT;
ALTER TABLE support_tickets ADD COLUMN IF NOT EXISTS escalated BOOLEAN NOT NULL DEFAULT FALSE;
ALTER TABLE conversations ADD COLUMN IF NOT EXISTS last_message_at TIMESTAMPTZ;
CREATE TABLE IF NOT EXISTS delivery_reminders(id BIGSERIAL PRIMARY KEY,order_id BIGINT NOT NULL REFERENCES orders(id),reminder_type TEXT NOT NULL,scheduled_at TIMESTAMPTZ NOT NULL,sent_at TIMESTAMPTZ,UNIQUE(order_id,reminder_type));
CREATE TABLE IF NOT EXISTS delivery_confirmations(id BIGSERIAL PRIMARY KEY,order_id BIGINT UNIQUE NOT NULL REFERENCES orders(id),user_id BIGINT NOT NULL REFERENCES users(id),result TEXT NOT NULL CHECK(result IN ('DELIVERED','PROBLEM')),created_at TIMESTAMPTZ NOT NULL DEFAULT now());
CREATE TABLE IF NOT EXISTS order_negotiations(id BIGSERIAL PRIMARY KEY,order_id BIGINT NOT NULL REFERENCES orders(id),quotation_id BIGINT REFERENCES quotations(id),sender_id BIGINT NOT NULL,proposed_total NUMERIC(12,2),message TEXT,status TEXT NOT NULL DEFAULT 'OPEN',created_at TIMESTAMPTZ NOT NULL DEFAULT now());
CREATE TABLE IF NOT EXISTS app_audit_events(id BIGSERIAL PRIMARY KEY,actor_id BIGINT,actor_role TEXT NOT NULL,action TEXT NOT NULL,entity_type TEXT,entity_id BIGINT,payload JSONB,created_at TIMESTAMPTZ NOT NULL DEFAULT now());
CREATE TABLE IF NOT EXISTS backup_jobs(id BIGSERIAL PRIMARY KEY,started_at TIMESTAMPTZ NOT NULL DEFAULT now(),finished_at TIMESTAMPTZ,status TEXT NOT NULL,details TEXT);
CREATE TABLE IF NOT EXISTS admin_sessions(id BIGSERIAL PRIMARY KEY,admin_id BIGINT NOT NULL REFERENCES admins(id),token_hash TEXT NOT NULL UNIQUE,expires_at TIMESTAMPTZ NOT NULL,created_at TIMESTAMPTZ NOT NULL DEFAULT now());
CREATE TABLE IF NOT EXISTS business_settings(key TEXT PRIMARY KEY,value JSONB NOT NULL,updated_by BIGINT,updated_at TIMESTAMPTZ NOT NULL DEFAULT now());
CREATE INDEX IF NOT EXISTS delivery_due_idx ON orders(auto_complete_due_at) WHERE auto_complete_due_at IS NOT NULL;
CREATE INDEX IF NOT EXISTS proof_status_idx ON payment_proofs(status,submitted_at);
-- Keep notification delivery available even if an older database missed the base schema table.
CREATE TABLE IF NOT EXISTS notifications(
  id BIGSERIAL PRIMARY KEY,
  user_id BIGINT REFERENCES users(id),
  order_id BIGINT REFERENCES orders(id),
  message TEXT NOT NULL,
  sent_at TIMESTAMPTZ,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS notifications_pending_idx ON notifications(created_at) WHERE sent_at IS NULL;
