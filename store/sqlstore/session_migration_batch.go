package sqlstore

import (
	"context"

	"go.mau.fi/util/dbutil"
	"go.mau.fi/whatsmeow/store"
)

var _ store.BatchSessionMigrator = (*SQLStore)(nil)

// Keep transaction duration bounded so other writers can make progress.
const sessionMigrationBatchSize = 64

type pendingMigration struct {
	pn, lid string
	counts  migrationCounts
}

func (s *SQLStore) MigrateManyPNToLID(ctx context.Context, mappings []store.LIDMapping) error {
	// Preserve existing behavior for other dialects and caller-owned transactions.
	_, nested := s.db.Execable(ctx).(dbutil.Transaction)
	if nested || s.db.Dialect != dbutil.SQLite {
		for _, mapping := range mappings {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := s.MigratePNToLID(ctx, mapping.PN, mapping.LID); err != nil {
				return err
			}
		}
		return nil
	}
	var pending []pendingMigration
	var seen map[string]struct{}
	for _, mapping := range mappings {
		pn := mapping.PN.SignalAddressUser()
		if s.migratedPNSessionsCache.Has(pn) {
			continue
		}
		if seen == nil {
			seen = make(map[string]struct{})
		}
		if _, ok := seen[pn]; ok {
			continue
		}
		seen[pn] = struct{}{}
		pending = append(pending, pendingMigration{pn: pn, lid: mapping.LID.SignalAddressUser()})
	}
	// The first mapping of a PN wins, as in repeated top-level migrations.
	for start := 0; start < len(pending); start += sessionMigrationBatchSize {
		if err := ctx.Err(); err != nil {
			return err
		}
		part := pending[start:min(start+sessionMigrationBatchSize, len(pending))]
		var completed []int
		err := s.db.DoTxn(ctx, nil, func(txCtx context.Context) error {
			completed = completed[:0]
			for i := range part {
				if err := txCtx.Err(); err != nil {
					return err
				}
				m := &part[i]
				if s.migratedPNSessionsCache.Has(m.pn) {
					continue
				}
				if err := s.migratePNToLIDRows(txCtx, m.pn, m.lid, &m.counts); err != nil {
					return err
				}
				completed = append(completed, i)
			}
			return nil
		})
		if err != nil {
			return err
		}
		// A failed commit must never publish markers for rolled-back records.
		for _, i := range completed {
			m := part[i]
			s.migratedPNSessionsCache.Add(m.pn)
			s.logMigration(m.pn, m.lid, m.counts)
		}
	}
	return ctx.Err()
}
