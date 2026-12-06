package sqlstore

import (
	"sync"
	"time"

	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/util/idkcache"
)

// A container can create several SQLStore wrappers for the same device.
type contactKey struct {
	device string
	jid    types.JID
}
type contactEntry struct {
	info    *types.ContactInfo
	created time.Time
	bytes   int64
	hits    uint32
}
type contactMemo struct {
	mu      sync.Mutex
	entries map[contactKey]*contactEntry
	account *idkcache.Account
	closed  bool
}

func (c *Container) ManageCaches(coord *idkcache.Coordinator, scope string) {
	c.LIDMap.ManageCache(coord, scope)
	m := &c.contacts
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.account == nil && !m.closed {
		m.clear()
		m.account = coord.Register(scope, m.maintain)
	}
}
func (m *contactMemo) clear() { m.entries = nil; m.account.Clear() }
func (m *contactMemo) close() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.closed = true
	m.entries = nil
	m.account.Close()
}
func (m *contactMemo) remove(k contactKey, eviction bool) {
	if e := m.entries[k]; e != nil {
		delete(m.entries, k)
		m.account.Remove(e.bytes, eviction)
	}
}
func (m *contactMemo) get(k contactKey) *types.ContactInfo {
	e := m.entries[k]
	hit := e != nil && time.Since(e.created) < 10*time.Minute
	m.account.Lookup(hit)
	if !hit {
		return nil
	}
	e.hits = min(e.hits+1, 31)
	return e.info
}
func (m *contactMemo) remember(k contactKey, info *types.ContactInfo) {
	if m.closed {
		return
	}
	m.remove(k, false)
	n := int64(256 + len(k.device) + len(k.jid.User) + len(info.FirstName) + len(info.FullName) + len(info.PushName) + len(info.BusinessName) + len(info.RedactedPhone))
	now := time.Now()
	if len(m.entries) >= 1024 {
		m.evict(now, idkcache.Pressure)
	}
	if !m.account.Admit(n) {
		return
	}
	if m.entries == nil {
		m.entries = make(map[contactKey]*contactEntry)
	}
	m.entries[k] = &contactEntry{info: info, created: now, bytes: n}
}
func (m *contactMemo) evict(now time.Time, mode idkcache.Mode) {
	var victim contactKey
	var score float64
	i := 0
	for k, e := range m.entries {
		if mode == idkcache.Purge || now.Sub(e.created) >= 10*time.Minute {
			m.remove(k, true)
		} else if mode == idkcache.Pressure {
			w := idkcache.Weight(now, e.created, e.bytes, e.hits)
			if w > score {
				victim, score = k, w
			}
		}
		i++
		if i == 16 {
			break
		}
	}
	if score > 0 {
		m.remove(victim, true)
	}
	if len(m.entries) == 0 {
		m.entries = nil
	}
}
func (m *contactMemo) maintain(now time.Time, mode idkcache.Mode) bool {
	if !m.mu.TryLock() {
		return false
	}
	defer m.mu.Unlock()
	if mode == idkcache.Purge {
		m.clear()
	} else {
		m.evict(now, mode)
	}
	return len(m.entries) == 0
}
