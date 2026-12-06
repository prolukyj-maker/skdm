package sqlstore

import (
	"context"
	"fmt"
	"testing"

	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
)

func migrationFixtures(n int) []store.LIDMapping {
	out := make([]store.LIDMapping, n)
	for i := range out {
		out[i] = store.LIDMapping{PN: types.NewJID(fmt.Sprint(10000+i), types.DefaultUserServer), LID: types.NewJID(fmt.Sprint(20000+i), types.HiddenUserServer)}
	}
	return out
}

func TestSessionMigrationBatchTransactions(t *testing.T) {
	st := &fakeState{}
	s := NewSQLStore(NewWithDB(openFake(t, st), "sqlite3", nil), types.NewJID("123", types.DefaultUserServer))
	pairs := migrationFixtures(130)
	pairs = append(pairs, pairs[0], pairs[64])
	if err := s.MigrateManyPNToLID(context.Background(), pairs); err != nil {
		t.Fatal(err)
	}
	if st.begins != 3 || st.commits != 3 || st.execs != 130*6 {
		t.Fatalf("unexpected transactions: %+v", st)
	}
	for _, pair := range pairs {
		if !s.migratedPNSessionsCache.Has(pair.PN.SignalAddressUser()) {
			t.Fatal("missing marker")
		}
	}
	if err := s.MigrateManyPNToLID(context.Background(), pairs); err != nil {
		t.Fatal(err)
	}
	if st.begins != 3 || st.execs != 130*6 {
		t.Fatalf("warm path opened transaction: %+v", st)
	}
}

func TestSessionMigrationBatchFailure(t *testing.T) {
	for _, st := range []*fakeState{{failExec: 7}, {failCommit: true}} {
		s := NewSQLStore(NewWithDB(openFake(t, st), "sqlite3", nil), types.NewJID("123", types.DefaultUserServer))
		pairs := migrationFixtures(5)
		if err := s.MigrateManyPNToLID(context.Background(), pairs); err == nil {
			t.Fatal("expected failure")
		}
		for _, pair := range pairs {
			if s.migratedPNSessionsCache.Has(pair.PN.SignalAddressUser()) {
				t.Fatal("published marker before commit")
			}
		}
		st.failExec = 0
		st.failCommit = false
		if err := s.MigrateManyPNToLID(context.Background(), pairs); err != nil {
			t.Fatal(err)
		}
		for _, pair := range pairs {
			if !s.migratedPNSessionsCache.Has(pair.PN.SignalAddressUser()) {
				t.Fatal("retry did not publish marker")
			}
		}
	}
}
