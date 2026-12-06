package sqlstore

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"sync"
	"time"

	"go.mau.fi/whatsmeow/store"
)

type sessionStatement struct {
	query        string
	args         []any
	requireMatch bool
	expectedRows int // nonzero for checked peer batches
}

// Ruta del archivo principal por *sql.DB, para medir el tamaño del -wal.
var walPaths sync.Map // *sql.DB -> string ("" si no hay archivo)

func walSize(ctx context.Context, db *sql.DB, conn *sql.Conn) int64 {
	v, ok := walPaths.Load(db)
	if !ok {
		var path string
		rows, err := conn.QueryContext(ctx, "PRAGMA database_list")
		if err == nil {
			for rows.Next() {
				var seq int
				var name, file string
				if rows.Scan(&seq, &name, &file) == nil && name == "main" {
					path = file
				}
			}
			_ = rows.Close()
		}
		walPaths.Store(db, path)
		v = path
	}
	path, _ := v.(string)
	if path == "" {
		return -1
	}
	info, err := os.Stat(path + "-wal")
	if err != nil {
		return -1
	}
	return info.Size()
}

// Prepare outside the writer reservation. The data are owned by the synchronous
// caller and are never retained beyond the flush.
func prepareSessionStatements(ctx context.Context, jid string, sessions map[string][]byte, batch bool) ([]sessionStatement, error) {
	if !batch || len(sessions) == 1 {
		out := make([]sessionStatement, 0, len(sessions))
		for addr, sess := range sessions {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			out = append(out, sessionStatement{query: putSessionQuery, args: []any{jid, addr, sess}})
		}
		return out, nil
	}
	return prepareOwnedSessionBatches(ctx, jid, sessions)
}

// This path is only used by explicitly top-level outgoing sends. Keep all
// statements in one transaction, and return success only after Commit.
func flushSessionStatements(ctx context.Context, db *sql.DB, gate *sessionPriority, statements []sessionStatement, m *store.SessionWriteMetrics) error {
	m.Measured = true
	m.Batches = len(statements)
	if len(statements) == 0 {
		return nil
	}
	start := time.Now()
	release, err := gate.acquire(ctx, true)
	m.PriorityWait = time.Since(start)
	if err != nil {
		return err
	}
	defer release()
	start = time.Now()
	conn, err := db.Conn(ctx)
	m.Connection = time.Since(start)
	if err != nil {
		return err
	}
	defer conn.Close()
	m.WALBefore = walSize(ctx, db, conn)
	for _, stmt := range statements {
		for _, a := range stmt.args {
			if b, ok := a.([]byte); ok {
				m.PayloadBytes += int64(len(b))
			}
		}
	}
	start = time.Now()
	tx, err := conn.BeginTx(ctx, nil)
	m.Begin = time.Since(start)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	start = time.Now()
	for _, stmt := range statements {
		var result sql.Result
		if result, err = tx.ExecContext(ctx, stmt.query, stmt.args...); err != nil {
			m.Execute = time.Since(start)
			return err
		}
		if stmt.requireMatch || stmt.expectedRows > 0 {
			n, err := result.RowsAffected()
			if err != nil {
				return err
			}
			if stmt.expectedRows > 0 && n != int64(stmt.expectedRows) {
				return ErrSessionSnapshotChanged
			}
			if stmt.requireMatch && n != 1 {
				return errors.New("sender key changed during group encryption")
			}
		}
	}
	m.Execute = time.Since(start)
	start = time.Now()
	err = tx.Commit()
	m.Commit = time.Since(start)
	if err == nil {
		m.Commits++
		m.WALAfter = walSize(ctx, db, conn)
	}
	return err
}
