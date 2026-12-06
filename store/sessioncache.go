// Copyright (c) 2025 Tulir Asokan
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package store

import (
	"context"
	"fmt"

	"github.com/rs/zerolog"
	"go.mau.fi/libsignal/state/record"

	"go.mau.fi/util/exsync"
)

type contextKey int

const (
	contextKeySessionCache contextKey = iota
	contextKeySessionGuard
)

type sessionCacheEntry struct {
	Dirty  bool
	Found  bool
	Record *record.Session
	// Original is immutable and belongs to this send only.
	Original []byte
	Known    bool
}

type sessionCache = exsync.Map[string, sessionCacheEntry]

func getSessionCache(ctx context.Context) *sessionCache {
	if ctx == nil {
		return nil
	}
	val := ctx.Value(contextKeySessionCache)
	if val == nil {
		return nil
	}
	if cache, ok := val.(*sessionCache); ok {
		return cache
	}
	return nil
}

func getCachedSession(ctx context.Context, addr string) *record.Session {
	cache := getSessionCache(ctx)
	if cache == nil {
		return nil
	}
	sess, ok := cache.Get(addr)
	if !ok {
		return nil
	}
	return sess.Record
}

func putCachedSession(ctx context.Context, addr string, record *record.Session) bool {
	cache := getSessionCache(ctx)
	if cache == nil {
		return false
	}
	entry, _ := cache.Get(addr)
	entry.Dirty, entry.Found, entry.Record = true, true, record
	cache.Set(addr, entry)
	return true
}

// SessionRecordRunner processes distinct, in-memory records and must join all
// workers before returning. It must not execute SQL or mutate the session cache.
type SessionRecordRunner func(context.Context, int, func(int)) error

func (device *Device) WithCachedSessions(ctx context.Context, addresses []string) (map[string]bool, context.Context, error) {
	return device.WithCachedSessionsRunner(ctx, addresses, nil)
}

// WithCachedSessionsRunner permits bounded parallel decoding of independent
// records. SQL reads and publication of the cache remain serial.
func (device *Device) WithCachedSessionsRunner(ctx context.Context, addresses []string, run SessionRecordRunner) (map[string]bool, context.Context, error) {
	if len(addresses) == 0 {
		return nil, ctx, nil
	}

	keepOriginal := device.keepSessionOriginal(ctx)
	ctx = context.WithValue(ctx, contextKeySessionGuard, keepOriginal)
	sessions, err := device.Sessions.GetManySessions(ctx, addresses)
	if err != nil {
		return nil, ctx, fmt.Errorf("failed to prefetch sessions: %w", err)
	}
	wrapped := make(map[string]sessionCacheEntry, len(sessions))
	existingSessions := make(map[string]bool, len(sessions))
	if run == nil || len(sessions) < 64 {
		for addr, rawSess := range sessions {
			entry, err := decodeSessionRecord(rawSess)
			if err != nil {
				logSessionDecodeError(ctx, addr, err)
				continue
			}
			if !keepOriginal {
				entry.Original = nil
			}
			existingSessions[addr] = entry.Found
			wrapped[addr] = entry
		}
	} else {
		type decoded struct {
			address string
			entry   sessionCacheEntry
			err     error
		}
		items := make([]decoded, 0, len(sessions))
		for addr := range sessions {
			items = append(items, decoded{address: addr})
		}
		if err = run(ctx, len(items), func(i int) {
			item := &items[i]
			item.entry, item.err = decodeSessionRecord(sessions[item.address])
		}); err != nil {
			return nil, ctx, err
		}
		for _, item := range items {
			if item.err != nil {
				logSessionDecodeError(ctx, item.address, item.err)
				continue
			}
			if !keepOriginal {
				item.entry.Original = nil
			}
			existingSessions[item.address] = item.entry.Found
			wrapped[item.address] = item.entry
		}
	}

	ctx = context.WithValue(ctx, contextKeySessionCache, (*sessionCache)(exsync.NewMapWithData(wrapped)))
	ctx = device.withIdentityCache(ctx, addresses)
	return existingSessions, ctx, nil
}

func decodeSessionRecord(raw []byte) (sessionCacheEntry, error) {
	if raw == nil {
		return sessionCacheEntry{Known: true, Record: record.NewSession(SignalProtobufSerializer.Session, SignalProtobufSerializer.State)}, nil
	}
	rec, err := record.NewSessionFromBytes(raw, SignalProtobufSerializer.Session, SignalProtobufSerializer.State)
	return sessionCacheEntry{Found: true, Record: rec, Original: raw, Known: true}, err
}

func logSessionDecodeError(ctx context.Context, address string, err error) {
	zerolog.Ctx(ctx).Err(err).Str("address", address).Msg("Failed to deserialize session")
}

func (device *Device) PutCachedSessions(ctx context.Context) error {
	return device.PutOutgoingSessions(ctx, nil)
}

func (device *Device) PutOutgoingSessions(ctx context.Context, batch GroupSendBatch) error {
	return device.PutOutgoingSessionsRunner(ctx, batch, nil)
}

// PutOutgoingSessionsRunner serializes independent dirty records before the
// original atomic commit. No worker can publish or persist a record itself.
func (device *Device) PutOutgoingSessionsRunner(ctx context.Context, batch GroupSendBatch, run SessionRecordRunner) error {
	cache := getSessionCache(ctx)
	if cache == nil {
		if batch != nil {
			return batch.Flush(ctx, nil)
		}
		return nil
	}
	dirtySessions := make(map[string][]byte)
	var originals map[string][]byte
	// The records are never published across sends.
	guardedBatch, hasGuardedBatch := batch.(CheckedGroupSendBatch)
	guardedStore, hasGuardedStore := device.Sessions.(CheckedSessionStore)
	guard := device.keepSessionOriginal(ctx)
	checkedBatch := hasGuardedBatch && guard
	checkedStore := batch == nil && hasGuardedStore && guard
	if guard && !checkedBatch && !checkedStore {
		return fmt.Errorf("checked session backend unavailable")
	}
	if checkedBatch || checkedStore {
		originals = make(map[string][]byte)
		for addr, item := range cache.Iter() {
			if item.Dirty {
				if !item.Known {
					return fmt.Errorf("missing original session for checked write")
				}
				originals[addr] = item.Original
			}
		}
	}
	if run == nil {
		for addr, item := range cache.Iter() {
			if item.Dirty {
				dirtySessions[addr] = item.Record.Serialize()
			}
		}
	} else {
		type pendingRecord struct {
			address string
			record  *record.Session
			data    []byte
		}
		var pending []pendingRecord
		seen := make(map[*record.Session]struct{})
		alias := false
		for addr, item := range cache.Iter() {
			if item.Dirty {
				if _, exists := seen[item.Record]; exists {
					alias = true
				}
				seen[item.Record] = struct{}{}
				pending = append(pending, pendingRecord{address: addr, record: item.Record})
			}
		}
		if len(pending) < 64 || alias {
			for i := range pending {
				if err := ctx.Err(); err != nil {
					return err
				}
				pending[i].data = pending[i].record.Serialize()
			}
		} else if err := run(ctx, len(pending), func(i int) {
			pending[i].data = pending[i].record.Serialize()
		}); err != nil {
			return err
		}
		dirtySessions = make(map[string][]byte, len(pending))
		for _, item := range pending {
			dirtySessions[item.address] = item.data
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if checkedBatch {
		if err := guardedBatch.FlushChecked(ctx, dirtySessions, originals); err != nil {
			return err
		}
	} else if batch != nil {
		if err := batch.Flush(ctx, dirtySessions); err != nil {
			return err
		}
	} else if len(dirtySessions) > 0 {
		var err error
		if checkedStore {
			err = guardedStore.PutManySessionsChecked(ctx, dirtySessions, originals)
		} else {
			err = device.Sessions.PutManySessions(ctx, dirtySessions)
		}
		if err != nil {
			return fmt.Errorf("failed to store cached sessions: %w", err)
		}
	}
	if m := GetSessionWriteMetrics(ctx); m != nil && m.Measured && m.Commits > 0 {
		m.SessionRows += len(dirtySessions)
	}
	cache.Clear()
	return nil
}

// ResetCachedSessionAfterDelete updates only this operation's private snapshot.
// Call after the backend has successfully deleted the session, not before.
func (device *Device) ResetCachedSessionAfterDelete(ctx context.Context, addr string) {
	if cache := getSessionCache(ctx); cache != nil {
		if _, ok := cache.Get(addr); ok {
			entry, _ := decodeSessionRecord(nil)
			cache.Set(addr, entry)
		}
	}
}

func (device *Device) keepSessionOriginal(ctx context.Context) bool {
	if guard, ok := ctx.Value(contextKeySessionGuard).(bool); ok {
		return guard
	}
	backend, ok := device.Sessions.(CheckedSessionStore)
	return ok && backend.CheckedSessionWrites(ctx)
}

// SessionEvidenceStatus explains why the existing exact identity check cannot
// establish an SKDM baseline. It does not change trust or session state.
type SessionEvidenceStatus uint8

const (
	SessionEvidenceOK SessionEvidenceStatus = iota
	SessionEvidenceNoRecord
	SessionEvidenceNoIdentity
	SessionEvidenceBaseKey
	SessionEvidenceNoTrustedIdentity
	SessionEvidenceIdentityMismatch
)

// CachedSessionIdentity binds the experimental baseline to the pairwise session
// and independently preloaded trusted identity. Absence falls back to full encryption.
func CachedSessionIdentity(ctx context.Context, address string) ([32]byte, []byte, bool) {
	key, base, status := CachedSessionIdentityStatus(ctx, address)
	return key, base, status == SessionEvidenceOK
}

func CachedSessionIdentityStatus(ctx context.Context, address string) ([32]byte, []byte, SessionEvidenceStatus) {
	rec := getCachedSession(ctx, address)
	if rec == nil {
		return [32]byte{}, nil, SessionEvidenceNoRecord
	}
	state := rec.SessionState()
	if state == nil || state.RemoteIdentityKey() == nil || state.RemoteIdentityKey().PublicKey() == nil {
		return [32]byte{}, nil, SessionEvidenceNoIdentity
	}
	key := state.RemoteIdentityKey().PublicKey().PublicKey()
	base := state.SenderBaseKey()
	if len(base) != 33 {
		return key, base, SessionEvidenceBaseKey
	}
	cache, ok := ctx.Value(contextKeyIdentityCache).(*identityCache)
	if !ok || cache == nil {
		return key, base, SessionEvidenceNoTrustedIdentity
	}
	cache.mu.RLock()
	known, found := cache.keys[address]
	cache.mu.RUnlock()
	if !found {
		return key, base, SessionEvidenceNoTrustedIdentity
	}
	if known != key {
		return key, base, SessionEvidenceIdentityMismatch
	}
	return key, base, SessionEvidenceOK
}
