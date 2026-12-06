package sqlstore

import (
	"context"
	"fmt"
	"testing"
)

func TestCheckedSessionBatchBoundaries(t *testing.T) {
	for _, mode := range []string{"on", "off"} {
		t.Run(mode, func(t *testing.T) {
			t.Setenv("IDKBOT_SQLITE_SESSION_BATCH", mode)
			next, old := map[string][]byte{}, map[string][]byte{}
			for i := 0; i < 525; i++ {
				addr := fmt.Sprint(i)
				next[addr] = []byte("next" + addr)
				if i%2 == 0 {
					old[addr] = []byte("old" + addr)
				} else {
					old[addr] = nil
				}
			}
			statements, err := prepareCheckedSessionStatements(context.Background(), "bot", next, old)
			if err != nil {
				t.Fatal(err)
			}
			expected := 3
			if mode == "off" {
				expected = 525
			}
			if len(statements) != expected {
				t.Fatal(len(statements), expected)
			}
			seen := map[string]bool{}
			for _, stmt := range statements {
				if len(stmt.args) > 770 || len(stmt.args) != 3*stmt.expectedRows+2 {
					t.Fatal("bad parameter count")
				}
				if stmt.args[len(stmt.args)-1] != "bot" || stmt.args[len(stmt.args)-2] != "bot" {
					t.Fatal("bad tenant")
				}
				for i := 0; i < len(stmt.args)-2; i += 3 {
					addr := stmt.args[i].(string)
					if seen[addr] || string(stmt.args[i+2].([]byte)) != string(next[addr]) {
						t.Fatal("bad peer")
					}
					seen[addr] = true
					if old[addr] == nil {
						if stmt.args[i+1] != nil {
							t.Fatal("missing session must bind SQL NULL")
						}
					} else if string(stmt.args[i+1].([]byte)) != string(old[addr]) {
						t.Fatal("bad original")
					}
				}
			}
			if len(seen) != 525 {
				t.Fatal(len(seen))
			}
		})
	}
}

func TestCheckedSessionBatchRejectsIncompleteAndCancelled(t *testing.T) {
	if _, err := prepareCheckedSessionStatements(context.Background(), "bot", map[string][]byte{"a": []byte("new")}, nil); err == nil {
		t.Fatal("missing original accepted")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := prepareCheckedSessionStatements(ctx, "bot", map[string][]byte{"a": []byte("new")}, map[string][]byte{"a": nil}); err == nil {
		t.Fatal("cancelled batch accepted")
	}
}
