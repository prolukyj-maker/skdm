package sqlstore

import (
	"fmt"
	"strings"
)

const identityReadChunk = 500
const identityReadPrefix = "SELECT their_id, identity FROM whatsmeow_identity_keys WHERE our_jid="

var fullSQLiteIdentityReadQuery = sqliteIdentityReadQuery(identityReadChunk)

func sqliteIdentityReadQuery(n int) string {
	return identityReadPrefix + "? AND their_id IN (?" + strings.Repeat(",?", n-1) + ")"
}

// The identity store continues to use the existing transaction/writer path.
// Only the SQL text and parameter construction change.
func identityReadQuery(sqlite bool, n int) string {
	if sqlite {
		if n == identityReadChunk {
			return fullSQLiteIdentityReadQuery
		}
		return sqliteIdentityReadQuery(n)
	}
	placeholders := make([]string, n)
	for i := range placeholders {
		placeholders[i] = fmt.Sprintf("$%d", i+2)
	}
	return identityReadPrefix + "$1 AND their_id IN (" + strings.Join(placeholders, ",") + ")"
}
