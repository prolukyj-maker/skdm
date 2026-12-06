package sqlstore

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"go.mau.fi/whatsmeow/store"
	"testing"
	"time"
)

var fail = errors.New("simulated failure")

type fakeDriver struct{ state *fakeState }
type fakeState struct {
	begins, execs, commits, rollbacks int
	failExec                          int
	failCommit                        bool
}
type fakeConn struct{ state *fakeState }
type fakeTx struct{ state *fakeState }

func (d fakeDriver) Open(string) (driver.Conn, error)   { return &fakeConn{d.state}, nil }
func (c *fakeConn) Prepare(string) (driver.Stmt, error) { return nil, errors.New("unexpected prepare") }
func (c *fakeConn) Close() error                        { return nil }
func (c *fakeConn) Begin() (driver.Tx, error)           { c.state.begins++; return &fakeTx{c.state}, nil }
func (c *fakeConn) ExecContext(_ context.Context, _ string, _ []driver.NamedValue) (driver.Result, error) {
	c.state.execs++
	if c.state.execs == c.state.failExec {
		return nil, fail
	}
	return driver.RowsAffected(1), nil
}
func (t *fakeTx) Commit() error {
	t.state.commits++
	if t.state.failCommit {
		return fail
	}
	return nil
}
func (t *fakeTx) Rollback() error { t.state.rollbacks++; return nil }

var seq int

func openFake(t *testing.T, st *fakeState) *sql.DB {
	t.Helper()
	seq++
	name := fmt.Sprint("fake", seq)
	sql.Register(name, fakeDriver{st})
	db, e := sql.Open(name, "")
	if e != nil {
		t.Fatal(e)
	}
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { db.Close() })
	return db
}
func TestMeasuredCommit(t *testing.T) {
	for _, tc := range []struct {
		failExec                 int
		failCommit               bool
		wantCommit, wantRollback int
	}{{0, false, 1, 0}, {2, false, 0, 1}, {0, true, 1, 0}} {
		st := &fakeState{failExec: tc.failExec, failCommit: tc.failCommit}
		db := openFake(t, st)
		var gate sessionPriority
		var m store.SessionWriteMetrics
		sessions := map[string][]byte{}
		for i := 0; i < 300; i++ {
			sessions[fmt.Sprint(i)] = []byte(fmt.Sprint(i))
		}
		stmts, e := prepareSessionStatements(context.Background(), "bot", sessions, true)
		if e != nil || len(stmts) != 2 {
			t.Fatal(e, len(stmts))
		}
		// Verify copied batches preserve all values after helper clears its buffer.
		seen := map[string]bool{}
		for _, stmt := range stmts {
			for i := 1; i < len(stmt.args); i += 3 {
				a := stmt.args[i].(string)
				if seen[a] || string(stmt.args[i+1].([]byte)) != a {
					t.Fatal(a)
				}
				seen[a] = true
			}
		}
		if len(seen) != 300 {
			t.Fatal(len(seen))
		}
		e = flushSessionStatements(context.Background(), db, &gate, stmts, &m)
		if (e != nil) != (tc.failExec > 0 || tc.failCommit) || !m.Measured || m.Batches != 2 || st.begins != 1 || st.commits != tc.wantCommit || st.rollbacks != tc.wantRollback {
			t.Fatalf("%+v %+v %v", st, m, e)
		}
	}
}
func TestPoolWaitCancellation(t *testing.T) {
	st := &fakeState{}
	db := openFake(t, st)
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Millisecond)
	defer cancel()
	held, e := db.Conn(context.Background())
	if e != nil {
		t.Fatal(e)
	}
	defer held.Close()
	var gate sessionPriority
	var m store.SessionWriteMetrics
	e = flushSessionStatements(ctx, db, &gate, []sessionStatement{{query: "query"}}, &m)
	if !errors.Is(e, context.DeadlineExceeded) || m.Connection < 10*time.Millisecond || st.begins != 0 {
		t.Fatalf("%+v %v", m, e)
	}
}
