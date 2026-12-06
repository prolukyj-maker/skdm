package whatsmeow

import (
	"context"
	"errors"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
)

func TestPeerBudgetGlobalConcurrent(t *testing.T) {
	var budget peerExtraBudget
	var wg sync.WaitGroup
	var bad atomic.Bool
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				n, release := budget.acquire(8, 4)
				if n < 1 || n > 5 || budget.used.Load() > 4 {
					bad.Store(true)
				}
				runtime.Gosched()
				release()
			}
		}()
	}
	wg.Wait()
	if bad.Load() || budget.used.Load() != 0 {
		t.Fatal("exceso o fuga", budget.used.Load())
	}
}

func TestPeerBudgetDegradaSinEsperar(t *testing.T) {
	var budget peerExtraBudget
	n, release := budget.acquire(4, 3)
	defer release()
	if n != 4 {
		t.Fatal(n)
	}
	eligible := make([]bool, 2000)
	for i := range eligible {
		eligible[i] = true
	}
	count := 0
	parallel, peak, err := runPeerEncryptionWithBudget(context.Background(), eligible, 8, func(n int) (int, func()) { return budget.acquire(n, 3) }, func(i int) error {
		if i != count {
			t.Fatal(i, count)
		}
		count++
		return nil
	})
	if err != nil || parallel != 0 || peak != 1 || count != 2000 {
		t.Fatal(err, parallel, peak, count)
	}
}

func TestPeerBudgetLiberaPorTramoYError(t *testing.T) {
	var budget peerExtraBudget
	eligible := make([]bool, 2000)
	for i := range eligible {
		eligible[i] = true
	}
	var calls atomic.Int32
	failure := errors.New("test")
	_, _, err := runPeerEncryptionWithBudget(context.Background(), eligible, 4, func(n int) (int, func()) {
		if budget.used.Load() != 0 {
			t.Fatal("fuga entre tramos")
		}
		calls.Add(1)
		return budget.acquire(n, 3)
	}, func(i int) error {
		if i == 130 {
			return failure
		}
		return nil
	})
	if !errors.Is(err, failure) || budget.used.Load() != 0 || calls.Load() != 2 {
		t.Fatal(err, budget.used.Load(), calls.Load())
	}
}

func TestPeerBudgetCancelacionLibera(t *testing.T) {
	var budget peerExtraBudget
	eligible := make([]bool, 2000)
	for i := range eligible {
		eligible[i] = true
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	_, _, err := runPeerEncryptionWithBudget(ctx, eligible, 4, func(n int) (int, func()) { return budget.acquire(n, 3) }, func(i int) error { cancel(); return nil })
	if !errors.Is(err, context.Canceled) || budget.used.Load() != 0 {
		t.Fatal(err, budget.used.Load())
	}
}
