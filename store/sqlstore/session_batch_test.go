package sqlstore

import (
	"context"
	"errors"
	"fmt"
	"testing"
)

func TestSessionBatchBoundaries(t *testing.T) {
	for _, n := range []int{0, 1, 255, 256, 257, 1000, 2000} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			sessions := make(map[string][]byte, n)
			for i := 0; i < n; i++ {
				sessions[fmt.Sprint(i)] = []byte(fmt.Sprint(i))
			}
			seen := make(map[string]bool, n)
			calls := 0
			err := writeSessionBatches(context.Background(), "bot", sessions, func(_ context.Context, q string, args ...any) error {
				calls++
				if args[0] != "bot" || len(args) > 768 || len(args)%3 != 0 || q != sessionBatchSQL(len(args)/3) {
					t.Fatalf("lote inválido: %d", len(args))
				}
				for i := 1; i < len(args); i += 3 {
					addr := args[i].(string)
					if seen[addr] || string(args[i+1].([]byte)) != string(sessions[addr]) {
						t.Fatalf("sesión duplicada o alterada: %s", addr)
					}
					seen[addr] = true
				}
				return nil
			})
			if err != nil || len(seen) != n || calls != (n+255)/256 {
				t.Fatalf("sesiones=%d llamadas=%d err=%v", len(seen), calls, err)
			}
		})
	}
}

func TestSessionBatchFailureStops(t *testing.T) {
	sessions := make(map[string][]byte)
	for i := 0; i < 1000; i++ {
		sessions[fmt.Sprint(i)] = []byte("dato")
	}
	fail := errors.New("fallo simulado")
	calls := 0
	err := writeSessionBatches(context.Background(), "bot", sessions, func(_ context.Context, _ string, _ ...any) error {
		calls++
		if calls == 2 {
			return fail
		}
		return nil
	})
	if !errors.Is(err, fail) || calls != 2 {
		t.Fatalf("err=%v calls=%d", err, calls)
	}
}

func TestSessionBatchCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sessions := make(map[string][]byte)
	for i := 0; i < 1000; i++ {
		sessions[fmt.Sprint(i)] = []byte("dato")
	}
	calls := 0
	err := writeSessionBatches(ctx, "bot", sessions, func(_ context.Context, _ string, _ ...any) error { calls++; cancel(); return nil })
	if !errors.Is(err, context.Canceled) || calls != 1 {
		t.Fatalf("err=%v calls=%d", err, calls)
	}
}
