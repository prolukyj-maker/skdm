package sqlstore

import (
	"context"
	"errors"
	"testing"
	"time"
)

func waitQueued(t *testing.T, g *sessionPriority, high, low int) {
	t.Helper()
	until := time.Now().Add(2 * time.Second)
	for time.Now().Before(until) {
		g.mu.Lock()
		ok := g.high == high && g.low == low
		g.mu.Unlock()
		if ok {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("waiters did not queue")
}
func TestSessionPriorityOrder(t *testing.T) {
	var g sessionPriority
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	held, err := g.acquire(ctx, false)
	if err != nil {
		t.Fatal(err)
	}
	acquired := make(chan string, 2)
	done := make(chan struct{}, 2)
	run := func(high bool, name string) {
		defer func() { done <- struct{}{} }()
		release, err := g.acquire(ctx, high)
		if err != nil {
			return
		}
		acquired <- name
		release()
	}
	go run(false, "history")
	waitQueued(t, &g, 0, 1)
	go run(true, "send")
	waitQueued(t, &g, 1, 1)
	held()
	for _, want := range []string{"send", "history"} {
		select {
		case got := <-acquired:
			if got != want {
				t.Fatalf("got %s want %s", got, want)
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	<-done
	<-done
}
func TestSessionPriorityCancellation(t *testing.T) {
	var g sessionPriority
	held, _ := g.acquire(context.Background(), false)
	ctx, cancel := context.WithCancel(context.Background())
	result := make(chan error, 1)
	go func() { _, err := g.acquire(ctx, true); result <- err }()
	waitQueued(t, &g, 1, 0)
	cancel()
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("blocked cancellation")
	}
	held()
	held()
	waitQueued(t, &g, 0, 0)
	release, err := g.acquire(context.Background(), false)
	if err != nil {
		t.Fatal(err)
	}
	release()
}
func TestSessionPriorityFairness(t *testing.T) {
	var g sessionPriority
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	held, _ := g.acquire(ctx, false)
	result := make(chan string, 10)
	go func() {
		r, e := g.acquire(ctx, false)
		if e == nil {
			result <- "low"
			r()
		}
	}()
	waitQueued(t, &g, 0, 1)
	for i := 0; i < 9; i++ {
		go func() {
			r, e := g.acquire(ctx, true)
			if e == nil {
				result <- "high"
				r()
			}
		}()
	}
	waitQueued(t, &g, 9, 1)
	held()
	for i := 0; i < 10; i++ {
		want := "high"
		if i == 8 {
			want = "low"
		}
		select {
		case got := <-result:
			if got != want {
				t.Fatalf("position %d: %s want %s", i, got, want)
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
}
