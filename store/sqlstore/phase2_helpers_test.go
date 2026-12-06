package sqlstore

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
)

func TestSKDMIdentityReadQuery(t *testing.T) {
	for _, n := range []int{1, 2, 499, 500} {
		q := identityReadQuery(true, n)
		if strings.Count(q, "?") != n+1 || strings.Contains(q, "$") {
			t.Fatal(n, q)
		}
		q = identityReadQuery(false, n)
		if !strings.HasSuffix(q, fmt.Sprintf("$%d)", n+1)) || strings.Count(q, "$") != n+1 {
			t.Fatal(n, q)
		}
	}
}

func TestSKDMOwnedSessionBatches(t *testing.T) {
	for _, n := range []int{0, 1, 255, 256, 257, 2000} {
		sessions := make(map[string][]byte, n)
		for i := 0; i < n; i++ {
			k := fmt.Sprint(i)
			sessions[k] = []byte(k)
		}
		out, err := prepareOwnedSessionBatches(context.Background(), "bot", sessions)
		if err != nil || len(out) != (n+255)/256 {
			t.Fatal(n, len(out), err)
		}
		seen := map[string]bool{}
		for _, stmt := range out {
			if len(stmt.args) > 768 || len(stmt.args)%3 != 0 || stmt.query != sessionBatchSQL(len(stmt.args)/3) {
				t.Fatal("bad batch")
			}
			for i := 0; i < len(stmt.args); i += 3 {
				k := stmt.args[i+1].(string)
				if stmt.args[i] != "bot" || seen[k] || string(stmt.args[i+2].([]byte)) != string(sessions[k]) {
					t.Fatal("bad row", k)
				}
				seen[k] = true
			}
		}
		if len(seen) != n {
			t.Fatal(n, len(seen))
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if out, err := prepareOwnedSessionBatches(ctx, "bot", map[string][]byte{"a": []byte("a")}); out != nil || !errors.Is(err, context.Canceled) {
		t.Fatal(out, err)
	}
}

var phase2QuerySink string

func BenchmarkSKDMIdentityReadQuery(b *testing.B) {
	for _, tc := range []struct {
		name   string
		sqlite bool
	}{{"numbered", false}, {"sqlite", true}} {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				phase2QuerySink = identityReadQuery(tc.sqlite, 500)
			}
		})
	}
}

func BenchmarkSKDMOwnedSessionBatches(b *testing.B) {
	sessions := make(map[string][]byte, 2000)
	for i := 0; i < 2000; i++ {
		k := fmt.Sprint(i)
		sessions[k] = []byte(k)
	}
	b.Run("reference", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			out := make([]sessionStatement, 0, 8)
			err := writeSessionBatches(context.Background(), "bot", sessions, func(_ context.Context, q string, args ...any) error {
				out = append(out, sessionStatement{query: q, args: append([]any(nil), args...)})
				return nil
			})
			if err != nil || len(out) != 8 {
				b.Fatal(err)
			}
		}
	})
	b.Run("owned", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			out, err := prepareOwnedSessionBatches(context.Background(), "bot", sessions)
			if err != nil || len(out) != 8 {
				b.Fatal(err)
			}
		}
	})
}
