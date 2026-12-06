package sqlstore

import (
	"context"
	"errors"
	"fmt"
	"testing"
)

func TestMessageSecretBatch(t *testing.T) {
	for _, n := range []int{0, 1, 127, 128, 129, 2622} {
		rows := make([]secretRow, n)
		for i := range rows {
			rows[i] = secretRow{"chat", "sender", fmt.Sprint(i), []byte(fmt.Sprint(i))}
		}
		calls, seen := 0, 0
		err := writeSecretBatches(context.Background(), "our", rows, func(_ context.Context, q string, args ...any) error {
			calls++
			if len(args) > 640 || len(args)%5 != 0 || q != messageSecretBatchSQL(len(args)/5) {
				t.Fatal("batch malformed")
			}
			for j := 0; j < len(args); j += 5 {
				r := rows[seen]
				if args[j] != "our" || args[j+1] != r.chat || args[j+2] != r.sender || args[j+3] != r.id || string(args[j+4].([]byte)) != string(r.key) {
					t.Fatal("row changed")
				}
				seen++
			}
			return nil
		})
		if err != nil || seen != n || calls != (n+127)/128 {
			t.Fatalf("n=%d seen=%d calls=%d err=%v", n, seen, calls, err)
		}
	}
}
func TestMessageSecretBatchStops(t *testing.T) {
	rows := make([]secretRow, 400)
	fail := errors.New("test")
	calls := 0
	err := writeSecretBatches(context.Background(), "our", rows, func(context.Context, string, ...any) error {
		calls++
		if calls == 2 {
			return fail
		}
		return nil
	})
	if !errors.Is(err, fail) || calls != 2 {
		t.Fatal(err, calls)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	calls = 0
	err = writeSecretBatches(ctx, "our", rows, func(context.Context, string, ...any) error { calls++; cancel(); return nil })
	if !errors.Is(err, context.Canceled) || calls != 1 {
		t.Fatal(err, calls)
	}
}
