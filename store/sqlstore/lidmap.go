// Copyright (c) 2025 Tulir Asokan
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

// Package sqlstore contains an SQL-backed implementation of the interfaces in the store package.
package sqlstore

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"go.mau.fi/whatsmeow/util/idkcache"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/util/dbutil"
	"go.mau.fi/util/exslices"

	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
)

type CachedLIDMap struct {
	db *dbutil.Database

	pnToLIDCache map[string]*lidEntry
	lidToPNCache map[string]*lidEntry
	account      *idkcache.Account
	closed       bool
	lidCacheLock sync.RWMutex
}

var _ store.LIDStore = (*CachedLIDMap)(nil)

func NewCachedLIDMap(db *dbutil.Database) *CachedLIDMap {
	return &CachedLIDMap{
		db: db,

		pnToLIDCache: make(map[string]*lidEntry),
		lidToPNCache: make(map[string]*lidEntry),
	}
}

const (
	deleteExistingLIDMappingQuery = `DELETE FROM whatsmeow_lid_map WHERE (lid<>$1 AND pn=$2)`
	putLIDMappingQuery            = `
		INSERT INTO whatsmeow_lid_map (lid, pn)
		VALUES ($1, $2)
		ON CONFLICT (lid) DO UPDATE SET pn=excluded.pn WHERE whatsmeow_lid_map.pn<>excluded.pn
	`
	getLIDForPNQuery       = `SELECT lid FROM whatsmeow_lid_map WHERE pn=$1`
	getPNForLIDQuery       = `SELECT pn FROM whatsmeow_lid_map WHERE lid=$1`
	getAllLIDMappingsQuery = `SELECT lid, pn FROM whatsmeow_lid_map`
)

var convertLIDRow = dbutil.ConvertRowFn[store.LIDMapping](func(rows dbutil.Scannable) (store.LIDMapping, error) {
	var lidUser, pnUser string
	err := rows.Scan(&lidUser, &pnUser)
	if err != nil {
		return store.LIDMapping{}, err
	}
	return store.LIDMapping{
		LID: types.JID{User: lidUser, Server: types.DefaultUserServer},
		PN:  types.JID{User: pnUser, Server: types.DefaultUserServer},
	}, nil
})

func (s *CachedLIDMap) FillCache(ctx context.Context) error {
	s.lidCacheLock.Lock()
	defer s.lidCacheLock.Unlock()
	res := convertLIDRow.NewRowIter(s.db.Query(ctx, getAllLIDMappingsQuery))
	return s.scanManyLids(res, nil)
}

func (s *CachedLIDMap) scanManyLids(res dbutil.RowIter[store.LIDMapping], fn func(lid, pn string)) error {
	return res.Iter(func(mapping store.LIDMapping) (bool, error) {
		s.applyLIDCache(mapping.LID.User, mapping.PN.User)
		if fn != nil {
			fn(mapping.LID.User, mapping.PN.User)
		}
		return true, nil
	})
}

func (s *CachedLIDMap) getLIDMapping(ctx context.Context, source types.JID, targetServer, query string) (types.JID, error) {
	s.lidCacheLock.RLock()
	targetUser, ok := s.lookup(source.User, targetServer)
	s.account.Lookup(ok)
	s.lidCacheLock.RUnlock()
	asJID := func(user string) types.JID {
		if user == "" {
			return types.EmptyJID
		}
		return types.JID{User: user, Device: source.Device, Server: targetServer}
	}
	if ok {
		return asJID(targetUser), nil
	}
	s.lidCacheLock.Lock()
	defer s.lidCacheLock.Unlock()
	if targetUser, ok = s.lookup(source.User, targetServer); ok {
		return asJID(targetUser), nil
	}
	err := s.db.QueryRow(ctx, query, source.User).Scan(&targetUser)
	if errors.Is(err, sql.ErrNoRows) {
		// continue with empty result
	} else if err != nil {
		return types.JID{}, err
	}
	if targetServer == types.HiddenUserServer {
		s.applyLIDCache(targetUser, source.User)
	} else {
		s.applyLIDCache(source.User, targetUser)
	}
	return asJID(targetUser), nil
}

func (s *CachedLIDMap) GetLIDForPN(ctx context.Context, pn types.JID) (types.JID, error) {
	if pn.Server != types.DefaultUserServer {
		return types.JID{}, fmt.Errorf("invalid GetLIDForPN call with non-PN JID %s", pn)
	}
	return s.getLIDMapping(
		ctx, pn, types.HiddenUserServer, getLIDForPNQuery,
	)
}

func (s *CachedLIDMap) GetPNForLID(ctx context.Context, lid types.JID) (types.JID, error) {
	if lid.Server != types.HiddenUserServer {
		return types.JID{}, fmt.Errorf("invalid GetPNForLID call with non-LID JID %s", lid)
	}
	return s.getLIDMapping(
		ctx, lid, types.DefaultUserServer, getPNForLIDQuery,
	)
}

func (s *CachedLIDMap) GetManyLIDsForPNs(ctx context.Context, pns []types.JID) (map[types.JID]types.JID, error) {
	if len(pns) == 0 {
		return nil, nil
	}

	result := make(map[types.JID]types.JID, len(pns))

	s.lidCacheLock.RLock()
	missingPNs := make([]string, 0, len(pns))
	missingPNDevices := make(map[string][]types.JID)
	for _, pn := range pns {
		if pn.Server != types.DefaultUserServer {
			continue
		}
		lidUser, ok := lookupLID(s.pnToLIDCache[pn.User], types.HiddenUserServer)
		s.account.Lookup(ok)
		if ok {
			if lidUser == "" {
				continue
			}
			result[pn] = types.JID{User: lidUser, Device: pn.Device, Server: types.HiddenUserServer}
		} else {
			if _, exists := missingPNDevices[pn.User]; !exists {
				missingPNs = append(missingPNs, pn.User)
			}
			missingPNDevices[pn.User] = append(missingPNDevices[pn.User], pn)
		}
	}
	s.lidCacheLock.RUnlock()

	if len(missingPNs) == 0 {
		return result, nil
	}

	s.lidCacheLock.Lock()
	defer s.lidCacheLock.Unlock()

	// Otro lector pudo rellenar el mapa mientras esperábamos el candado.
	missingPNs = slices.DeleteFunc(missingPNs, func(pn string) bool {
		if lidUser, ok := lookupLID(s.pnToLIDCache[pn], types.HiddenUserServer); ok {
			if lidUser == "" {
				return true
			}
			for _, dev := range missingPNDevices[pn] {
				result[dev] = types.JID{User: lidUser, Device: dev.Device, Server: types.HiddenUserServer}
			}
			return true
		}
		return false
	})
	if len(missingPNs) == 0 {
		return result, nil
	}

	var res dbutil.RowIter[store.LIDMapping]
	if s.db.Dialect == dbutil.Postgres && PostgresArrayWrapper != nil {
		res = convertLIDRow.NewRowIter(s.db.Query(
			ctx,
			`SELECT lid, pn FROM whatsmeow_lid_map WHERE pn = ANY($1)`,
			PostgresArrayWrapper(missingPNs),
		))
	} else {
		placeholders := make([]string, len(missingPNs))
		for i := range missingPNs {
			placeholders[i] = fmt.Sprintf("$%d", i+1)
		}
		res = convertLIDRow.NewRowIter(s.db.Query(
			ctx,
			fmt.Sprintf(`SELECT lid, pn FROM whatsmeow_lid_map WHERE pn IN (%s)`, strings.Join(placeholders, ",")),
			exslices.CastToAny(missingPNs)...,
		))
	}
	err := s.scanManyLids(res, func(lid, pn string) {
		for _, dev := range missingPNDevices[pn] {
			lidDev := dev
			lidDev.Server = types.HiddenUserServer
			lidDev.User = lid
			result[dev] = lidDev
		}
	})
	return result, err
}

func (s *CachedLIDMap) PutLIDMapping(ctx context.Context, lid, pn types.JID) (err error) {
	if lid.Server != types.HiddenUserServer || pn.Server != types.DefaultUserServer {
		return fmt.Errorf("invalid PutLIDMapping call %s/%s", lid, pn)
	}
	started := time.Now()
	s.lidCacheLock.Lock()
	wrote := false
	defer func() {
		s.lidCacheLock.Unlock()
		if wrote {
			observeWrite("lid_map", started, 1, err)
		}
	}()
	if s.matches(lid.User, pn.User) {
		return nil
	}
	wrote = true
	err = s.db.DoTxn(ctx, nil, func(ctx context.Context) error {
		if _, e := s.db.Exec(ctx, deleteExistingLIDMappingQuery, lid.User, pn.User); e != nil {
			return e
		}
		_, e := s.db.Exec(ctx, putLIDMappingQuery, lid.User, pn.User)
		return e
	})
	if err == nil {
		s.applyLIDCache(lid.User, pn.User)
	}
	return err
}

func (s *CachedLIDMap) PutManyLIDMappings(ctx context.Context, mappings []store.LIDMapping) (err error) {
	if len(mappings) == 0 {
		return nil
	}
	started := time.Now()
	s.lidCacheLock.Lock()
	n := 0
	defer func() {
		s.lidCacheLock.Unlock()
		if n > 0 {
			observeWrite("lid_map", started, n, err)
		}
	}()
	pairs := make([]lidPair, 0, len(mappings))
	lids, pns := make(map[string]int), make(map[string]int)
	for _, m := range mappings {
		if m.LID.Server != types.HiddenUserServer || m.PN.Server != types.DefaultUserServer {
			zerolog.Ctx(ctx).Debug().Msg("Ignoring invalid entry in PutManyLIDMappings")
			continue
		}
		pairs = append(pairs, lidPair{m.LID.User, m.PN.User})
		lids[m.LID.User]++
		pns[m.PN.User]++
	}
	// Filter exact cache hits only if the incoming keys cannot conflict.
	// Do not mutate the caller's slice or publish speculative cache entries.
	pairs = slices.DeleteFunc(pairs, func(p lidPair) bool {
		return lids[p.lid] == 1 && pns[p.pn] == 1 && s.matches(p.lid, p.pn)
	})
	if len(pairs) == 0 {
		return nil
	}
	n = len(pairs)
	err = s.db.DoTxn(ctx, nil, func(ctx context.Context) error {
		if s.db.Dialect == dbutil.SQLite {
			return writeLIDBatches(ctx, pairs, func(ctx context.Context, q string, args ...any) error { _, e := s.db.Exec(ctx, q, args...); return e })
		}
		for _, p := range pairs {
			if _, e := s.db.Exec(ctx, deleteExistingLIDMappingQuery, p.lid, p.pn); e != nil {
				return e
			}
			if _, e := s.db.Exec(ctx, putLIDMappingQuery, p.lid, p.pn); e != nil {
				return e
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	for _, p := range pairs {
		s.applyLIDCache(p.lid, p.pn)
	}
	return nil
}

// Both indexes point to one eviction unit. A missing inverse after a remap
// could otherwise leave an obsolete identity usable for permission checks.
type lidEntry struct {
	lid, pn string
	created time.Time
	hits    atomic.Uint32
}

func (e *lidEntry) bytes() int64 { return int64(160 + len(e.lid) + len(e.pn)) }
func (e *lidEntry) expired(now time.Time) bool {
	ttl := 5 * time.Minute
	if e.pn == "" || e.lid == "" {
		ttl = 30 * time.Second
	}
	return now.Sub(e.created) >= ttl
}
func lookupLID(e *lidEntry, server string) (string, bool) {
	if e == nil || e.expired(time.Now()) {
		return "", false
	}
	if e.hits.Load() < 31 {
		e.hits.Add(1)
	}
	if server == types.HiddenUserServer {
		return e.lid, true
	}
	return e.pn, true
}
func (s *CachedLIDMap) lookup(user, server string) (string, bool) {
	if server == types.HiddenUserServer {
		return lookupLID(s.pnToLIDCache[user], server)
	}
	return lookupLID(s.lidToPNCache[user], server)
}

func (s *CachedLIDMap) matches(lid, pn string) bool {
	e := s.pnToLIDCache[pn]
	return e != nil && e.lid == lid && s.lidToPNCache[lid] == e && !e.expired(time.Now())
}

// ManageCache attaches the process budget before the container is published.
func (s *CachedLIDMap) ManageCache(c *idkcache.Coordinator, scope string) {
	s.lidCacheLock.Lock()
	defer s.lidCacheLock.Unlock()
	if s.account != nil || s.closed {
		return
	}
	clear(s.lidToPNCache)
	clear(s.pnToLIDCache)
	s.account = c.Register(scope, s.maintain)
}
func (s *CachedLIDMap) closeCache() {
	s.lidCacheLock.Lock()
	defer s.lidCacheLock.Unlock()
	s.closed = true
	s.account.Close()
	s.pnToLIDCache = nil
	s.lidToPNCache = nil
}
func (s *CachedLIDMap) remove(e *lidEntry, eviction bool) {
	if e == nil {
		return
	}
	if e.lid != "" {
		delete(s.lidToPNCache, e.lid)
	}
	if e.pn != "" {
		delete(s.pnToLIDCache, e.pn)
	}
	s.account.Remove(e.bytes(), eviction)
}
func (s *CachedLIDMap) evict(now time.Time, mode idkcache.Mode) {
	var victim *lidEntry
	var score float64
	for _, index := range []map[string]*lidEntry{s.pnToLIDCache, s.lidToPNCache} {
		n := 0
		for _, e := range index {
			if mode == idkcache.Purge || e.expired(now) {
				s.remove(e, true)
			} else if mode == idkcache.Pressure {
				w := idkcache.Weight(now, e.created, e.bytes(), e.hits.Load())
				if victim == nil || w > score {
					victim, score = e, w
				}
			}
			n++
			if n == 16 {
				break
			}
		}
	}
	if victim != nil {
		s.remove(victim, true)
	}
}
func (s *CachedLIDMap) maintain(now time.Time, mode idkcache.Mode) bool {
	if !s.lidCacheLock.TryLock() {
		return false
	}
	defer s.lidCacheLock.Unlock()
	if mode == idkcache.Purge {
		s.pnToLIDCache = nil
		s.lidToPNCache = nil
		s.account.Clear()
	} else {
		s.evict(now, mode)
	}
	if len(s.pnToLIDCache)+len(s.lidToPNCache) == 0 {
		s.pnToLIDCache = nil
		s.lidToPNCache = nil
	}
	return len(s.pnToLIDCache)+len(s.lidToPNCache) == 0
}
func (s *CachedLIDMap) applyLIDCache(lid, pn string) {
	if s.closed || (lid == "" && pn == "") {
		return
	}
	s.remove(s.lidToPNCache[lid], false)
	s.remove(s.pnToLIDCache[pn], false)
	now := time.Now()
	for len(s.lidToPNCache)+len(s.pnToLIDCache)+2 > 5000 {
		s.evict(now, idkcache.Pressure)
	}
	e := &lidEntry{lid: lid, pn: pn, created: now}
	if !s.account.Admit(e.bytes()) {
		return
	}
	if s.lidToPNCache == nil {
		s.lidToPNCache = make(map[string]*lidEntry)
		s.pnToLIDCache = make(map[string]*lidEntry)
	}
	if lid != "" {
		s.lidToPNCache[lid] = e
	}
	if pn != "" {
		s.pnToLIDCache[pn] = e
	}
}
