// Package idkcache coordinates disposable, in-memory views across sessions.
// Sources own their existing indexes and locks. The coordinator never holds its
// registry lock while visiting a source and never stores application payloads.
package idkcache

import (
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"
)

type Mode uint8

const (
	Expired Mode = iota
	Pressure
	Purge
)

type Coordinator struct {
	mu           sync.Mutex
	sources      []*Account
	next         int
	budget, used atomic.Int64
	need         atomic.Int64 // largest refused reservation, until headroom is available
	cleaning     atomic.Bool  // accelerate manual purges until a complete idle round
}

type Account struct {
	c                                                         *Coordinator
	scope                                                     string
	step                                                      func(time.Time, Mode) bool
	bytes, entries, hits, misses, evictions, refused, pending atomic.Int64
	purgeRequested, purgeDone                                 atomic.Uint64
	closed                                                    atomic.Bool
	index                                                     int // protected by c.mu
}

var Global = New(32 << 20)

func New(budget int64) *Coordinator {
	c := &Coordinator{}
	c.SetBudget(budget)
	return c
}
func (c *Coordinator) SetBudget(n int64) { c.budget.Store(max(0, n)) }
func (c *Coordinator) Budget() int64     { return c.budget.Load() }
func (c *Coordinator) Used() int64       { return c.used.Load() }

func (a *Account) purging() bool { return a.purgeRequested.Load() != a.purgeDone.Load() }

// Scope uses the SQLite directory so shared stores have one owner even if
// several bots refer to them. Empty is reserved for a process-wide query.
func Scope(dir string) string {
	if dir == "" {
		return "(shared)"
	}
	p, err := filepath.Abs(dir)
	if err != nil {
		return filepath.Clean(dir)
	}
	return p
}

// step must try the source lock and perform a bounded amount of work.
// Return true when a requested purge is complete.
func (c *Coordinator) Register(scope string, step func(time.Time, Mode) bool) *Account {
	a := &Account{c: c, scope: scope, step: step}
	c.mu.Lock()
	a.index = len(c.sources)
	c.sources = append(c.sources, a)
	c.mu.Unlock()
	return a
}

// Admit, Remove, Clear and Close are called under the source's write lock.
// A nil account supports independent users of the fork with local limits.
func (a *Account) Admit(bytes int64) bool {
	if !a.grow(bytes) {
		return false
	}
	if a != nil {
		a.entries.Add(1)
	}
	return true
}

// Resize changes the reservation for one existing entry, preserving its count.
func (a *Account) Resize(oldBytes, newBytes int64) bool {
	if newBytes <= oldBytes {
		a.Shrink(oldBytes - newBytes)
		return true
	}
	return a.grow(newBytes - oldBytes)
}
func (a *Account) grow(bytes int64) bool {
	if a == nil {
		return true
	}
	if bytes <= 0 || a.closed.Load() || a.purging() {
		return false
	}
	for {
		used := a.c.used.Load()
		if bytes > a.c.budget.Load()-used {
			a.refused.Add(1)
			if bytes <= a.c.Budget() {
				for n := a.c.need.Load(); bytes > n; n = a.c.need.Load() {
					if a.c.need.CompareAndSwap(n, bytes) {
						break
					}
				}
			}
			return false
		}
		if a.c.used.CompareAndSwap(used, used+bytes) {
			break
		}
	}
	a.bytes.Add(bytes)

	return true
}
func (a *Account) Shrink(bytes int64) {
	if a != nil {
		a.c.used.Add(-bytes)
		a.bytes.Add(-bytes)
	}
}
func (a *Account) Remove(bytes int64, eviction bool) {
	if a == nil {
		return
	}
	a.c.used.Add(-bytes)
	a.bytes.Add(-bytes)
	a.entries.Add(-1)
	if eviction {
		a.evictions.Add(1)
	}
}
func (a *Account) Clear() {
	if a == nil {
		return
	}
	a.c.used.Add(-a.bytes.Swap(0))
	a.evictions.Add(a.entries.Swap(0))
}
func (a *Account) Lookup(hit bool) {
	if a == nil {
		return
	}
	if hit {
		a.hits.Add(1)
	} else {
		a.misses.Add(1)
	}
}
func (a *Account) Close() {
	if a == nil || a.closed.Swap(true) {
		return
	}
	a.Clear()
	c := a.c
	c.mu.Lock()
	last := len(c.sources) - 1
	c.sources[a.index] = c.sources[last]
	c.sources[a.index].index = a.index
	c.sources[last] = nil
	c.sources = c.sources[:last]
	c.mu.Unlock()
}

func (a *Account) Pending(delta int64) {
	if a != nil {
		a.pending.Add(delta)
	}
}

type Stats struct{ Bytes, Entries, Hits, Misses, Evictions, Refused, Pending, Sources, Cleaning int64 }

func (c *Coordinator) Stats(scope string) (s Stats) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, a := range c.sources {
		if scope != "" && a.scope != scope {
			continue
		}
		s.Bytes += a.bytes.Load()
		s.Entries += a.entries.Load()
		s.Hits += a.hits.Load()
		s.Misses += a.misses.Load()
		s.Evictions += a.evictions.Load()
		s.Refused += a.refused.Load()
		s.Pending += a.pending.Load()
		if a.purging() {
			s.Cleaning++
		}
		s.Sources++
	}
	return
}
func (c *Coordinator) RequestClean(scope string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, a := range c.sources {
		if scope == "" || a.scope == scope {
			a.purgeRequested.Add(1)
			c.cleaning.Store(true)
		}
	}
}
func (c *Coordinator) ResetStats(scope string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, a := range c.sources {
		if scope != "" && a.scope != scope {
			continue
		}
		a.hits.Store(0)
		a.misses.Store(0)
		a.evictions.Store(0)
		a.refused.Store(0)
	}
}

// pressure retains a refused reservation across rounds. Do not evict healthy
// entries simply because the budget is nearly full; use a small cushion only
// after an admission actually failed. A reduced budget is enforced gradually.
func (c *Coordinator) pressure() bool {
	budget, used := c.Budget(), c.Used()
	need := c.need.Load()
	if need > budget {
		c.need.CompareAndSwap(need, 0)
		need = 0
	}
	if used > budget {
		return true
	}
	if need == 0 {
		return false
	}
	if budget-used >= max(need, budget/16) {
		c.need.CompareAndSwap(need, 0)
		return false
	}
	return true
}

// Step advances a bounded round-robin batch without waiting for message or SQL
// locks. The single maintenance worker uses larger batches under pressure.
func (c *Coordinator) Step(now time.Time) {
	var batch [128]*Account
	limit := 32
	if c.pressure() || c.cleaning.Load() {
		limit = len(batch)
	}
	c.mu.Lock()
	n := min(len(c.sources), limit)
	for i := range n {
		if c.next >= len(c.sources) {
			c.next = 0
		}
		batch[i] = c.sources[c.next]
		c.next++
	}
	// Under the registry lock, a concurrent RequestClean cannot be lost.
	if c.cleaning.Load() {
		active := false
		for _, a := range c.sources {
			if a.purging() {
				active = true
				break
			}
		}
		if !active {
			c.cleaning.Store(false)
		}
	}
	c.mu.Unlock()
	for _, a := range batch[:n] {
		if a.closed.Load() {
			continue
		}
		mode := Expired
		request := a.purgeRequested.Load()
		if request != a.purgeDone.Load() {
			mode = Purge
		} else if a.entries.Load() == 0 {
			continue
		} else if c.pressure() {
			mode = Pressure
		}
		if a.step(now, mode) && mode == Purge {
			// A request issued during the callback remains pending.
			a.purgeDone.Store(request)
		}
	}
}

// Weight ranks a sample for eviction. Old, large and rarely read entries
// have a higher score. Frequency saturates so yesterday's hot item can age out.
func Weight(now, inserted time.Time, bytes int64, hits uint32) float64 {
	age := max(0.0, now.Sub(inserted).Seconds()) + 1
	return age * float64(bytes) / float64(1+min(hits, uint32(31)))
}
