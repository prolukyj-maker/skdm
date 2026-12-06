package sqlstore

import "context"

// Build each retained argument buffer once. The old path built a reusable
// buffer, copied each batch, then cleared it. Preserve the same SQL, row
// count, transaction boundaries and cancellation checks.
func prepareOwnedSessionBatches(ctx context.Context, jid string, sessions map[string][]byte) ([]sessionStatement, error) {
	out := make([]sessionStatement, 0, (len(sessions)+sessionBatchSize-1)/sessionBatchSize)
	var args []any
	remaining := len(sessions)
	for addr, sess := range sessions {
		if args == nil {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			args = make([]any, 0, 3*min(sessionBatchSize, remaining))
		}
		args = append(args, jid, addr, sess)
		remaining--
		if remaining == 0 || len(args) == 3*sessionBatchSize {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			n := len(args) / 3
			query := fullSessionBatchSQL
			if n != sessionBatchSize {
				query = sessionBatchSQL(n)
			}
			out = append(out, sessionStatement{query: query, args: args})
			args = nil
		}
	}
	return out, nil
}
