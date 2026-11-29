ALTER TABLE notifications ADD COLUMN IF NOT EXISTS file_id TEXT;
ALTER TABLE notifications ADD COLUMN IF NOT EXISTS message_type TEXT NOT NULL DEFAULT 'TEXT';
CREATE INDEX IF NOT EXISTS notification_type_idx ON notifications(message_type,created_at) WHERE sent_at IS NULL;
