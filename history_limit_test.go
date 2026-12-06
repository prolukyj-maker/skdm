package whatsmeow

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestHistoryLimitConfig(t *testing.T) {
	for raw, want := range map[string]int{"": 2, "garbage": 2, "0": 2, "33": 2, " 4 ": 4, "1": 1, "32": 32} {
		if got := historyParallelism(raw); got != want {
			t.Fatalf("%q: %d want %d", raw, got, want)
		}
	}
}
func TestHistoryLimitCancellation(t *testing.T) {
	slots := newHistoryLimit(2)
	release, err := slots.acquire(context.Background(), false)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, err = slots.acquire(ctx, true); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	release()
	if !slots.slots.TryAcquire(2) {
		t.Fatal("leaked slot")
	}
	slots.slots.Release(2)
	if _, err = slots.acquire(ctx, true); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	if !slots.slots.TryAcquire(2) {
		t.Fatal("cancelled caller admitted")
	}
	slots.slots.Release(2)
}
func TestHistoryLimitConcurrent(t *testing.T) {
	slots := newHistoryLimit(2)
	var active atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < 40; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			release, err := slots.acquire(context.Background(), false)
			if err != nil {
				t.Error(err)
				return
			}
			defer release()
			if active.Add(1) > 2 {
				t.Error("limit exceeded")
			}
			time.Sleep(time.Millisecond)
			active.Add(-1)
		}()
	}
	wg.Wait()
	if !slots.slots.TryAcquire(2) {
		t.Fatal("leaked slot")
	}
	slots.slots.Release(2)
}
func TestBackgroundSendContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if isBackgroundSend(ctx) {
		t.Fatal("normal context has background priority")
	}
	child := WithBackgroundSend(ctx)
	if !isBackgroundSend(child) {
		t.Fatal("missing priority")
	}
	cancel()
	if child.Err() != context.Canceled {
		t.Fatal("lost cancellation")
	}
}
