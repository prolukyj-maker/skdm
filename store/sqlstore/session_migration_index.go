package sqlstore

import (
	"context"
	"fmt"
)

// Only a decimal PN has no LIKE metacharacters and no case-folding ambiguity.
// Nonstandard addresses (including agent suffixes) retain the old path.
func numericSignalUser(pn string) bool {
	if len(pn) == 0 {
		return false
	}
	for i := 0; i < len(pn); i++ {
		if pn[i] < '0' || pn[i] > '9' {
			return false
		}
	}
	return true
}

// Under the schema's default BINARY collation, [pn+":", pn+";") is exactly
// the prefix pn+":". Keep replace() and conflict handling unchanged.
const migrateNumericSessionsSQL = `INSERT INTO whatsmeow_sessions (our_jid, their_id, session)
 SELECT our_jid, replace(their_id, ?2, ?3), session FROM whatsmeow_sessions
 WHERE our_jid=?1 AND their_id >= ?4 AND their_id < ?5
 ON CONFLICT (our_jid, their_id) DO UPDATE SET session=excluded.session`
const migrateNumericIdentitiesSQL = `INSERT INTO whatsmeow_identity_keys (our_jid, their_id, identity)
 SELECT our_jid, replace(their_id, ?2, ?3), identity FROM whatsmeow_identity_keys
 WHERE our_jid=?1 AND their_id >= ?4 AND their_id < ?5
 ON CONFLICT (our_jid, their_id) DO UPDATE SET identity=excluded.identity`
const migrateNumericSenderKeysSQL = `INSERT INTO whatsmeow_sender_keys (our_jid, chat_id, sender_id, sender_key)
 SELECT our_jid, chat_id, replace(sender_id, ?2, ?3), sender_key FROM whatsmeow_sender_keys
 WHERE our_jid=?1 AND sender_id >= ?4 AND sender_id < ?5
 ON CONFLICT (our_jid, chat_id, sender_id) DO UPDATE SET sender_key=excluded.sender_key`
const deleteNumericSessionsSQL = `DELETE FROM whatsmeow_sessions WHERE our_jid=?1 AND their_id >= ?2 AND their_id < ?3`
const deleteNumericIdentitiesSQL = `DELETE FROM whatsmeow_identity_keys WHERE our_jid=?1 AND their_id >= ?2 AND their_id < ?3`
const deleteNumericSenderKeysSQL = `DELETE FROM whatsmeow_sender_keys WHERE our_jid=?1 AND sender_id >= ?2 AND sender_id < ?3`

// Called only within the same transaction used by the original migration.
func (s *SQLStore) migrateNumericPNRows(ctx context.Context, pn, lid string, counts *migrationCounts) error {
	lo, hi := pn+":", pn+";"
	for _, step := range [...]struct {
		insert, delete, name string
		count                *int64
	}{
		{migrateNumericSessionsSQL, deleteNumericSessionsSQL, "sessions", &counts.sessions},
		{migrateNumericIdentitiesSQL, deleteNumericIdentitiesSQL, "identity keys", &counts.identities},
		{migrateNumericSenderKeysSQL, deleteNumericSenderKeysSQL, "sender keys", &counts.senderKeys},
	} {
		res, err := s.db.Exec(ctx, step.insert, s.JID, pn, lid, lo, hi)
		if err != nil {
			return fmt.Errorf("failed to migrate %s: %w", step.name, err)
		}
		*step.count, err = res.RowsAffected()
		if err != nil {
			return fmt.Errorf("failed to count migrated %s: %w", step.name, err)
		}
		if _, err = s.db.Exec(ctx, step.delete, s.JID, lo, hi); err != nil {
			return fmt.Errorf("failed to delete extra %s: %w", step.name, err)
		}
	}
	return nil
}
