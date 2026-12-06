package sqlstore

import (
	"context"
	"errors"
	"os"
	"sync/atomic"
	"time"

	"go.mau.fi/util/dbutil"
	"go.mau.fi/whatsmeow/store"
)

// SetSessionGuardPolicy is safe to configure before or during connections.
func (c *Container) SetSessionGuardPolicy(policy func() bool) {
	if policy == nil {
		c.sessionGuardPolicy.Store(nil)
		return
	}
	c.sessionGuardPolicy.Store(&policy)
}
func (c *Container) sessionGuardEnabled() bool {
	if p := c.sessionGuardPolicy.Load(); p != nil {
		return (*p)()
	}
	return os.Getenv("IDKBOT_SKDM_SESSION_GUARD") == "1"
}

// Counters are process-wide and contain no session identifiers or key material.
type SessionGuardStats struct{ Attempts, Committed, Conflicts, Errors uint64 }

var sessionGuardAttempts, sessionGuardCommitted, sessionGuardConflicts, sessionGuardErrors atomic.Uint64

func GetSessionGuardStats() SessionGuardStats {
	return SessionGuardStats{sessionGuardAttempts.Load(), sessionGuardCommitted.Load(), sessionGuardConflicts.Load(), sessionGuardErrors.Load()}
}
func observeSessionGuard(err error) {
	switch {
	case err == nil:
		sessionGuardCommitted.Add(1)
	case errors.Is(err, ErrSessionSnapshotChanged):
		sessionGuardConflicts.Add(1)
	default:
		sessionGuardErrors.Add(1)
	}
}

// This remains opt-in until the full fork and production conflict rate are tested.
func (s *SQLStore) CheckedSessionWrites(ctx context.Context) bool {
	return s.sessionGuardEnabled() && s.db.Dialect == dbutil.SQLite && s.rawDB != nil && s.topLevelSend(ctx) && os.Getenv("IDKBOT_SQL_FAST_SESSIONS") != "0"
}

func (s *SQLStore) PutManySessionsChecked(ctx context.Context, sessions, originals map[string][]byte) (err error) {
	if len(sessions) == 0 {
		return nil
	}
	// Only the explicitly top-level SQLite path supports these guarded
	// writes. Other backends and nested transactions keep existing behavior.
	if s.db.Dialect != dbutil.SQLite || s.rawDB == nil || !s.topLevelSend(ctx) || os.Getenv("IDKBOT_SQL_FAST_SESSIONS") == "0" {
		return errors.New("checked session writes unavailable in this context")
	}
	sessionGuardAttempts.Add(1)
	defer func() { observeSessionGuard(err) }()
	started := time.Now()
	m := store.GetSessionWriteMetrics(ctx)
	if m == nil {
		m = &store.SessionWriteMetrics{}
	}
	defer func() { observeMeasuredWrite("session_batch", started, len(sessions), err, m) }()
	statements, err := prepareCheckedSessionStatements(ctx, s.JID, sessions, originals)
	m.Prepare = time.Since(started)
	if err != nil {
		return err
	}
	return flushSessionStatements(ctx, s.rawDB, &s.sessionWrites, statements, m)
}
