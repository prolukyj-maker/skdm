-- v17 (compatible with v8+): Index sender-key lookup across chats
CREATE INDEX IF NOT EXISTS whatsmeow_sender_keys_sender_idx ON whatsmeow_sender_keys (our_jid, sender_id);
