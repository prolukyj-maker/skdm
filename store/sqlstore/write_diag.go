package sqlstore

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"go.mau.fi/whatsmeow/store"
)

// Sólo tiempos de escrituras, incluyendo espera por conexión y commit.
// Sin SQL crudo, parámetros, identificadores de mensajes ni claves.
var writeSettings = sync.OnceValue(func() struct {
	threshold time.Duration
	enabled   bool
} {
	n, err := strconv.Atoi(os.Getenv("IDKBOT_SQL_WRITE_SLOW_MS"))
	if err != nil || n < 50 || n > 60000 {
		n = 250
	}
	return struct {
		threshold time.Duration
		enabled   bool
	}{time.Duration(n) * time.Millisecond, os.Getenv("IDKBOT_SQL_WRITE_LOGS") != "0"}
})

type writeWindow struct {
	last            time.Time
	count, failures int
	max             time.Duration
}

var writeState struct {
	sync.Mutex
	windows                      map[string]writeWindow
	pressureStart, pressureUntil time.Time
	pressureCount                int
}

// WritePressure is a process-wide hint, not a lock on existing sessions.
func WritePressure() bool {
	writeState.Lock()
	defer writeState.Unlock()
	return time.Now().Before(writeState.pressureUntil)
}

func observeWrite(operation string, start time.Time, rows int, err error) {
	observeMeasuredWrite(operation, start, rows, err, nil)
}

// The breakdown belongs to the emitted sample, not the window maximum.
func observeMeasuredWrite(operation string, start time.Time, rows int, err error, m *store.SessionWriteMetrics) {
	d := time.Since(start)
	settings := writeSettings()
	if errors.Is(err, context.Canceled) {
		return
	}
	if d < settings.threshold && d < 500*time.Millisecond && err == nil {
		return
	}
	now := time.Now()
	writeState.Lock()
	if d >= 500*time.Millisecond || errors.Is(err, context.DeadlineExceeded) {
		if now.Sub(writeState.pressureStart) >= 5*time.Second {
			writeState.pressureStart = now
			writeState.pressureCount = 0
		}
		writeState.pressureCount++
		if writeState.pressureCount >= 3 {
			writeState.pressureUntil = now.Add(8 * time.Second)
		}
	}
	if !settings.enabled || (d < settings.threshold && err == nil) {
		writeState.Unlock()
		return
	}
	if writeState.windows == nil {
		writeState.windows = make(map[string]writeWindow)
	}
	// Failures have their own window so they are not hidden behind slow successes.
	key := operation
	if err != nil {
		key += ":error"
	}
	w := writeState.windows[key]
	w.count++
	if err != nil {
		w.failures++
	}
	if d > w.max {
		w.max = d
	}
	emit := w.last.IsZero() || now.Sub(w.last) >= 15*time.Second
	if emit {
		writeState.windows[key] = writeWindow{last: now}
	} else {
		writeState.windows[key] = w
	}
	writeState.Unlock()
	if !emit {
		return
	}
	attrs := []any{"operacion", operation, "filas_solicitadas", rows, "duracion", d.Round(time.Millisecond), "max_intervalo", w.max.Round(time.Millisecond), "eventos", w.count, "fallos", w.failures}
	if m != nil && m.Measured {
		attrs = append(attrs, "preparar", m.Prepare.Round(time.Microsecond), "prioridad", m.PriorityWait.Round(time.Microsecond), "conexion", m.Connection.Round(time.Microsecond), "begin", m.Begin.Round(time.Microsecond), "ejecutar", m.Execute.Round(time.Microsecond), "commit", m.Commit.Round(time.Microsecond), "commits", m.Commits, "wal_antes", m.WALBefore, "wal_despues", m.WALAfter, "bytes_blob", m.PayloadBytes)
	}
	if err != nil {
		// Error class only: some driver errors include SQL arguments.
		attrs = append(attrs, "tipo_error", writeErrorClass(err))
		slog.Warn("SQL escritura fallida", attrs...)
	} else {
		slog.Warn("SQL escritura lenta", attrs...)
	}
}

func writeErrorClass(err error) string {
	if errors.Is(err, context.DeadlineExceeded) {
		return "deadline"
	}
	if errors.Is(err, context.Canceled) {
		return "cancelado"
	}
	// Classify without printing raw driver errors or SQL parameters.
	text := strings.ToLower(err.Error())
	switch {
	case strings.Contains(text, "database is locked"), strings.Contains(text, "sqlite_busy"), strings.Contains(text, "sqlite_locked"):
		return "busy/locked"
	case strings.Contains(text, "deadline exceeded"):
		return "deadline"
	case strings.Contains(text, "disk i/o"), strings.Contains(text, "sqlite_ioerr"):
		return "io"
	case strings.Contains(text, "database or disk is full"), strings.Contains(text, "sqlite_full"):
		return "disk_full"
	case strings.Contains(text, "readonly"), strings.Contains(text, "read-only"):
		return "readonly"
	case strings.Contains(text, "constraint"):
		return "constraint"
	}
	return "sql/driver"
}
