package store

import (
	"context"
	"testing"
)

func TestSessionEvidenceMissingRecord(t *testing.T) {
	_, _, status := CachedSessionIdentityStatus(context.Background(), "missing")
	if status != SessionEvidenceNoRecord {
		t.Fatal(status)
	}
	_, _, ok := CachedSessionIdentity(context.Background(), "missing")
	if ok {
		t.Fatal("missing record cannot be trusted")
	}
}
