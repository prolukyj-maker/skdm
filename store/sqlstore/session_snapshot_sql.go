package sqlstore

import (
	"context"
	"errors"
	"os"
	"strings"
)

var ErrSessionSnapshotChanged = errors.New("peer session changed during encryption; refusing stale write")

// Each statement accepts at most 770 parameters. The conditional UPSERT and
// row-count check execute under the same transaction as the other writes.
// If one peer changed, the entire transaction is rolled back before sending.
func checkedSessionSQL(n int) string {
	return "WITH incoming(addr,previous,next) AS (VALUES " + strings.Repeat("(?,?,?),", n-1) + "(?,?,?)) " +
		"INSERT INTO whatsmeow_sessions(our_jid,their_id,session) " +
		"SELECT ?,incoming.addr,incoming.next FROM incoming LEFT JOIN whatsmeow_sessions AS current " +
		"ON current.our_jid=? AND current.their_id=incoming.addr " +
		"WHERE (incoming.previous IS NULL AND current.their_id IS NULL) OR " +
		"(incoming.previous IS NOT NULL AND current.session IS incoming.previous) " +
		"ON CONFLICT(our_jid,their_id) DO UPDATE SET session=excluded.session"
}

var fullCheckedSessionSQL = checkedSessionSQL(sessionBatchSize)

func prepareCheckedSessionStatements(ctx context.Context, jid string, sessions, originals map[string][]byte) ([]sessionStatement, error) {
	size := sessionBatchSize
	if strings.EqualFold(os.Getenv("IDKBOT_SQLITE_SESSION_BATCH"), "off") {
		size = 1
	}
	out := make([]sessionStatement, 0, (len(sessions)+size-1)/size)
	remaining := len(sessions)
	var args []any
	for addr, next := range sessions {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		old, ok := originals[addr]
		if !ok || next == nil {
			return nil, errors.New("incomplete peer session snapshot")
		}
		if args == nil {
			args = make([]any, 0, 3*min(size, remaining)+2)
		}
		var previous any
		if old != nil {
			previous = old
		}
		args = append(args, addr, previous, next)
		remaining--
		if remaining == 0 || len(args) == size*3 {
			n := len(args) / 3
			query := fullCheckedSessionSQL
			if n != sessionBatchSize {
				query = checkedSessionSQL(n)
			}
			args = append(args, jid, jid)
			out = append(out, sessionStatement{query: query, args: args, expectedRows: n})
			args = nil
		}
	}
	return out, ctx.Err()
}
