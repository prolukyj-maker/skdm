package store

import (
	"context"
	"time"
)

// SessionWriteMetrics is local to one outgoing session flush. Durations are
// disjoint. A zero value means the backend did not provide a breakdown.
type SessionWriteMetrics struct {
	// GroupKeyRead occurs during group encryption, before the session flush.
	GroupKeyRead                                              time.Duration
	Measured                                                  bool
	Batches, Commits, GroupKeys, SessionRows                  int
	Prepare, PriorityWait, Connection, Begin, Execute, Commit time.Duration
	// Diagnóstico de COMMIT: tamaño del archivo -wal justo antes de BEGIN y
	// justo después de COMMIT (-1 si no se pudo leer), y bytes de BLOB enviados.
	// Un salto hacia abajo entre antes/después indica checkpoint dentro del COMMIT.
	WALBefore, WALAfter, PayloadBytes int64
}

func (m *SessionWriteMetrics) Add(other SessionWriteMetrics) {
	m.Measured = m.Measured || other.Measured
	m.Batches += other.Batches
	m.Commits += other.Commits
	m.GroupKeys += other.GroupKeys
	m.SessionRows += other.SessionRows
	m.GroupKeyRead += other.GroupKeyRead
	m.Prepare += other.Prepare
	m.PriorityWait += other.PriorityWait
	m.Connection += other.Connection
	m.Begin += other.Begin
	m.Execute += other.Execute
	m.Commit += other.Commit
	m.PayloadBytes += other.PayloadBytes
	if other.Measured {
		m.WALBefore, m.WALAfter = other.WALBefore, other.WALAfter
	}
}

type outgoingSessionContextKey struct{}
type sessionMetricsContextKey struct{}

// WithTopLevelSessionWrites is for application sends outside a database
// transaction. Do not use it within a caller-owned SQL transaction.
func WithTopLevelSessionWrites(ctx context.Context) context.Context {
	return context.WithValue(ctx, outgoingSessionContextKey{}, true)
}
func WithoutTopLevelSessionWrites(ctx context.Context) context.Context {
	return context.WithValue(ctx, outgoingSessionContextKey{}, false)
}
func TopLevelSessionWrites(ctx context.Context) bool {
	v, _ := ctx.Value(outgoingSessionContextKey{}).(bool)
	return v
}
func WithSessionWriteMetrics(ctx context.Context, m *SessionWriteMetrics) context.Context {
	return context.WithValue(ctx, sessionMetricsContextKey{}, m)
}
func GetSessionWriteMetrics(ctx context.Context) *SessionWriteMetrics {
	m, _ := ctx.Value(sessionMetricsContextKey{}).(*SessionWriteMetrics)
	return m
}

// GroupSendBatch belongs to one outgoing message. The group cipher uses its
// private key record until Flush commits it together with the device sessions.
type GroupSendBatch interface {
	SenderKeyStore
	StageSecret(MsgSecretStore, MessageSecretInsert) bool
	Flush(context.Context, map[string][]byte) error
}

type GroupSendBatchStore interface {
	NewGroupSendBatch(context.Context, SessionStore, string, string) GroupSendBatch
}

// Checked writers atomically compare the records used to prepare ciphertext
// against the current durable state before publishing new records.
// A nil original represents a session that did not exist.
type CheckedSessionStore interface {
	CheckedSessionWrites(context.Context) bool
	PutManySessionsChecked(context.Context, map[string][]byte, map[string][]byte) error
}

type CheckedGroupSendBatch interface {
	CheckedSessionWrites(context.Context) bool
	FlushChecked(context.Context, map[string][]byte, map[string][]byte) error
}
