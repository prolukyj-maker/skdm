package sqlstore

import (
	"context"
	"errors"
	"fmt"
	"testing"
)

func TestLIDBatchBoundaries(t *testing.T) {
	for _, n := range []int{0, 1, 255, 256, 257, 1495} {
		pairs := make([]lidPair, n)
		for i := range pairs {
			pairs[i] = lidPair{fmt.Sprintf("l%d", i), fmt.Sprintf("p%d", i)}
		}
		calls, rows := 0, 0
		err := writeLIDBatches(context.Background(), pairs, func(_ context.Context, q string, args ...any) error {
			calls++
			if calls%2 == 0 {
				rows += len(args) / 2
				if len(args) > 512 {
					t.Fatal("too many params")
				}
			}
			return nil
		})
		if err != nil || rows != n || calls != 2*((n+255)/256) {
			t.Fatalf("n=%d rows=%d calls=%d err=%v", n, rows, calls, err)
		}
	}
}
func TestLIDBatchConflictsAndFailure(t *testing.T) {
	pairs := []lidPair{{"a", "x"}, {"b", "y"}, {"a", "z"}, {"c", "y"}, {"d", "y"}}
	calls := 0
	sentinel := errors.New("failure")
	err := writeLIDBatches(context.Background(), pairs, func(_ context.Context, q string, args ...any) error {
		calls++
		if calls == 3 {
			return sentinel
		}
		return nil
	})
	if !errors.Is(err, sentinel) || calls != 3 {
		t.Fatalf("calls=%d err=%v", calls, err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err = writeLIDBatches(ctx, pairs, func(context.Context, string, ...any) error { t.Fatal("executed after cancel"); return nil }); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}
