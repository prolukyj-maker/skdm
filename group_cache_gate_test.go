package whatsmeow

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestGroupCacheGateIsolation(t *testing.T) {
	var g groupCacheGates[string]
	release, err := g.acquire(context.Background(), "large")
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	other, err := g.acquire(ctx, "small")
	if err != nil {
		t.Fatalf("unrelated group blocked: %v", err)
	}
	other()
	if g.idleRead("large", func() { t.Fatal("active group read bypassed gate") }) {
		t.Fatal("active group reported idle")
	}
	if !g.idleRead("small", func() {}) {
		t.Fatal("unrelated hit blocked")
	}
}

func TestGroupCacheGateSameGroupAndCancel(t *testing.T) {
	var g groupCacheGates[int]
	release, err := g.acquire(context.Background(), 1)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Millisecond)
	defer cancel()
	if r, err := g.acquire(ctx, 1); !errors.Is(err, context.DeadlineExceeded) {
		if r != nil {
			r()
		}
		release()
		t.Fatalf("same group did not respect cancellation: %v", err)
	}
	release()
	r, err := g.acquire(context.Background(), 1)
	if err != nil {
		t.Fatal(err)
	}
	r()
	if len(g.active) != 0 {
		t.Fatal("gate entries retained")
	}
}

func TestGroupCacheGateSerializesSameGroup(t *testing.T) {
	var g groupCacheGates[int]
	first, _ := g.acquire(context.Background(), 7)
	entered := make(chan struct{})
	done := make(chan struct{})
	go func() {
		release, err := g.acquire(context.Background(), 7)
		if err != nil {
			return
		}
		close(entered)
		release()
		close(done)
	}()
	select {
	case <-entered:
		first()
		t.Fatal("concurrent owner for same group")
	case <-time.After(10 * time.Millisecond):
	}
	first()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("waiter not released")
	}
	if len(g.active) != 0 {
		t.Fatal("gate entries retained")
	}
}
