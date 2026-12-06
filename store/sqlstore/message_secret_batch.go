package sqlstore

import (
	"context"
	"strings"
)

// 128 rows * 5 parameters stays below SQLite's historical 999-variable limit.
const messageSecretBatchSize = 128

type secretRow struct {
	chat, sender any
	id           string
	key          []byte
}

func messageSecretBatchSQL(n int) string {
	return "INSERT INTO whatsmeow_message_secrets (our_jid, chat_jid, sender_jid, message_id, key) VALUES (?, ?, ?, ?, ?)" + strings.Repeat(", (?, ?, ?, ?, ?)", n-1) + " ON CONFLICT (our_jid, chat_jid, sender_jid, message_id) DO NOTHING"
}

// Caller owns the transaction. Preserve order and first-writer-wins on duplicates.
func writeSecretBatches(ctx context.Context, jid string, rows []secretRow, exec func(context.Context, string, ...any) error) error {
	for len(rows) > 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		n := min(len(rows), messageSecretBatchSize)
		args := make([]any, 0, n*5)
		for _, r := range rows[:n] {
			args = append(args, jid, r.chat, r.sender, r.id, r.key)
		}
		if err := exec(ctx, messageSecretBatchSQL(n), args...); err != nil {
			return err
		}
		rows = rows[n:]
	}
	return ctx.Err()
}
