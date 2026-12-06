package sqlstore

import (
	"context"
	"strings"
)

// Un máximo de 768 parámetros por sentencia (compatible incluso con SQLite
// compilado con el límite histórico de 999). La transacción sigue siendo única.
const sessionBatchSize = 256

var fullSessionBatchSQL = sessionBatchSQL(sessionBatchSize)

func sessionBatchSQL(n int) string {
	return "INSERT INTO whatsmeow_sessions (our_jid, their_id, session) VALUES " +
		strings.Repeat("(?,?,?),", n-1) + "(?,?,?) " +
		"ON CONFLICT (our_jid, their_id) DO UPDATE SET session=excluded.session WHERE whatsmeow_sessions.session IS DISTINCT FROM excluded.session"
}

// No inicia ni confirma transacciones: el llamador conserva la atomicidad de
// todo el conjunto. No conserva referencias a sesiones después de devolver.
func writeSessionBatches(ctx context.Context, jid string, sessions map[string][]byte, exec func(context.Context, string, ...any) error) error {
	if len(sessions) == 0 {
		return nil
	}
	args := make([]any, 0, 3*min(sessionBatchSize, len(sessions)))
	flush := func() error {
		if err := ctx.Err(); err != nil {
			return err
		}
		n := len(args) / 3
		if n == 0 {
			return nil
		}
		query := fullSessionBatchSQL
		if n != sessionBatchSize {
			query = sessionBatchSQL(n)
		}
		if err := exec(ctx, query, args...); err != nil {
			return err
		}
		clear(args)
		args = args[:0]
		return nil
	}
	for addr, sess := range sessions {
		args = append(args, jid, addr, sess)
		if len(args) == 3*sessionBatchSize {
			if err := flush(); err != nil {
				return err
			}
		}
	}
	return flush()
}
