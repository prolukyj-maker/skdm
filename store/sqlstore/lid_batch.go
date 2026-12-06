package sqlstore

import (
	"context"
	"strings"
)

const lidBatchSize = 256

type lidPair struct{ lid, pn string }

// Split into runs with unique keys. When either side repeats, flush before
// accepting the conflicting pair, preserving the original sequential order.
// Caller owns the transaction; no cache is changed here.
func writeLIDBatches(ctx context.Context, pairs []lidPair, exec func(context.Context, string, ...any) error) error {
	for len(pairs) > 0 {
		n := 0
		lids, pns := make(map[string]bool), make(map[string]bool)
		for n < len(pairs) && n < lidBatchSize {
			p := pairs[n]
			if lids[p.lid] || pns[p.pn] {
				break
			}
			lids[p.lid] = true
			pns[p.pn] = true
			n++
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		delArgs := make([]any, 0, n)
		putArgs := make([]any, 0, 2*n)
		for _, p := range pairs[:n] {
			delArgs = append(delArgs, p.pn)
			putArgs = append(putArgs, p.lid, p.pn)
		}
		del, put := lidBatchSQL(n)
		if err := exec(ctx, del, delArgs...); err != nil {
			return err
		}
		if err := exec(ctx, put, putArgs...); err != nil {
			return err
		}
		pairs = pairs[n:]
	}
	return nil
}

func lidBatchSQL(n int) (string, string) {
	return "DELETE FROM whatsmeow_lid_map WHERE pn IN (?" + strings.Repeat(",?", n-1) + ")", "INSERT INTO whatsmeow_lid_map (lid,pn) VALUES (?,?)" + strings.Repeat(", (?,?)", n-1) + " ON CONFLICT (lid) DO UPDATE SET pn=excluded.pn WHERE whatsmeow_lid_map.pn<>excluded.pn"
}
