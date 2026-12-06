package sqlstore

import (
	"context"
	"errors"
	"os"
	"strings"
	"time"

	"go.mau.fi/util/dbutil"
	"go.mau.fi/whatsmeow/store"
)

type groupSendBatch struct {
	store             *SQLStore
	group, sender     string
	loaded            bool
	original, pending []byte
	secret            *store.MessageSecretInsert
	keyRead           time.Duration
}

func (s *SQLStore) NewGroupSendBatch(ctx context.Context, sessions store.SessionStore, group, sender string) store.GroupSendBatch {
	if sessions != s || s.db.Dialect != dbutil.SQLite || s.rawDB == nil || !s.topLevelSend(ctx) || os.Getenv("IDKBOT_SQL_FAST_SESSIONS") == "0" {
		return nil
	}
	return &groupSendBatch{store: s, group: group, sender: sender}
}

func (b *groupSendBatch) GetSenderKey(ctx context.Context, group, sender string) ([]byte, error) {
	if group != b.group || sender != b.sender {
		return nil, errors.New("unexpected sender key in group send")
	}
	if b.pending != nil {
		return b.pending, nil
	}
	if !b.loaded {
		var err error
		start := time.Now()
		// Only the staged outgoing path uses the independent WAL reader.
		// Flush still compares the exact original record on the writer;
		// a concurrently changed or newly created key aborts the send.
		reader := b.store.db
		if b.store.sessionReader != nil && b.store.topLevelSend(ctx) {
			reader = b.store.sessionReader
		}
		b.original, err = b.store.getSenderKeyFrom(ctx, reader, group, sender)
		if err != nil {
			return nil, err
		}
		b.keyRead = time.Since(start)
		b.loaded = true
	}
	return b.original, nil
}

func (b *groupSendBatch) PutSenderKey(ctx context.Context, group, sender string, key []byte) error {
	if !b.loaded || group != b.group || sender != b.sender || len(key) == 0 {
		return errors.New("invalid staged sender key")
	}
	b.pending = key
	return ctx.Err()
}

func (b *groupSendBatch) StageSecret(backend store.MsgSecretStore, secret store.MessageSecretInsert) bool {
	if backend != b.store || secret.Chat.String() != b.group {
		return false
	}
	b.secret = &secret
	return true
}

func (b *groupSendBatch) Flush(ctx context.Context, sessions map[string][]byte) error {
	return b.flush(ctx, sessions, nil, false)
}

func (b *groupSendBatch) CheckedSessionWrites(ctx context.Context) bool {
	return b.store.CheckedSessionWrites(ctx)
}

func (b *groupSendBatch) FlushChecked(ctx context.Context, sessions, originals map[string][]byte) error {
	return b.flush(ctx, sessions, originals, true)
}

func (b *groupSendBatch) flush(ctx context.Context, sessions, originals map[string][]byte, checked bool) (err error) {
	if checked {
		sessionGuardAttempts.Add(1)
		defer func() { observeSessionGuard(err) }()
	}
	start := time.Now()
	var measured *store.SessionWriteMetrics
	defer func() { observeMeasuredWrite("group_send", start, len(sessions)+1, err, measured) }()
	if b.pending == nil {
		return errors.New("group cipher did not stage a sender key")
	}
	s := b.store
	m := store.GetSessionWriteMetrics(ctx)
	if m == nil {
		m = &store.SessionWriteMetrics{}
	}
	measured = m
	var stmts []sessionStatement
	if checked {
		stmts, err = prepareCheckedSessionStatements(ctx, s.JID, sessions, originals)
	} else {
		stmts, err = prepareSessionStatements(ctx, s.JID, sessions, !strings.EqualFold(os.Getenv("IDKBOT_SQLITE_SESSION_BATCH"), "off"))
	}
	if err != nil {
		return err
	}
	// INSERT fails on concurrent creation. UPDATE must match the exact
	// previous record, including its iteration, before advancing the chain.
	key := sessionStatement{requireMatch: true, query: "INSERT INTO whatsmeow_sender_keys (our_jid,chat_id,sender_id,sender_key) VALUES (?1,?2,?3,?4)", args: []any{s.JID, b.group, b.sender, b.pending}}
	if b.original != nil {
		key.query = "UPDATE whatsmeow_sender_keys SET sender_key=?4 WHERE our_jid=?1 AND chat_id=?2 AND sender_id=?3 AND sender_key=?5"
		key.args = append(key.args, b.original)
	}
	if secret := b.secret; secret != nil {
		stmts = append(stmts, sessionStatement{query: putMsgSecret, args: []any{s.JID, secret.Chat.ToNonAD(), secret.Sender.ToNonAD(), secret.ID, secret.Secret}})
	}
	stmts = append(stmts, key)
	m.Prepare = time.Since(start)
	err = flushSessionStatements(ctx, s.rawDB, &s.sessionWrites, stmts, m)
	if err == nil {
		m.GroupKeys++
		m.GroupKeyRead += b.keyRead
	}
	return err
}
