package sqlstore

import (
	"context"
	"testing"
	"time"
)

func TestWritePressureFromSlowWrites(t *testing.T) {
	writeState.Lock()
	writeState.pressureStart = time.Time{}
	writeState.pressureUntil = time.Time{}
	writeState.pressureCount = 0
	writeState.Unlock()
	t.Cleanup(func() {
		writeState.Lock()
		writeState.pressureStart = time.Time{}
		writeState.pressureUntil = time.Time{}
		writeState.pressureCount = 0
		writeState.Unlock()
	})
	observeWrite("test", time.Now().Add(-time.Second), 1, context.Canceled)
	if WritePressure() {
		t.Fatal("cancellation created pressure")
	}
	for i := 0; i < 2; i++ {
		observeWrite("test", time.Now().Add(-time.Second), 1, nil)
	}
	if WritePressure() {
		t.Fatal("pressure too early")
	}
	observeWrite("test", time.Now().Add(-time.Second), 1, nil)
	if !WritePressure() {
		t.Fatal("missing pressure")
	}
}
