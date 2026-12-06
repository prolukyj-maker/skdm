package whatsmeow

import (
	"context"
	"sync"
)

// A cache miss owns only its group. Cache notifications and invalidations for
// that group preserve their original ordering relative to the lookup. No lock
// on the map itself is held across network or storage operations.
type groupCacheGates[K comparable] struct {
	mu     sync.RWMutex
	active map[K]*groupCacheGate
}
type groupCacheGate struct {
	token chan struct{}
	refs  int
}

func (g *groupCacheGates[K]) acquire(ctx context.Context, key K) (func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	g.mu.Lock()
	if g.active == nil {
		g.active = make(map[K]*groupCacheGate)
	}
	e := g.active[key]
	if e == nil {
		e = &groupCacheGate{token: make(chan struct{}, 1)}
		g.active[key] = e
	}
	e.refs++
	g.mu.Unlock()
	unref := func() {
		g.mu.Lock()
		e.refs--
		if e.refs == 0 {
			delete(g.active, key)
		}
		g.mu.Unlock()
	}
	select {
	case e.token <- struct{}{}:
		if err := ctx.Err(); err != nil {
			<-e.token
			unref()
			return nil, err
		}
		return func() { <-e.token; unref() }, nil
	case <-ctx.Done():
		unref()
		return nil, ctx.Err()
	}
}

// idleRead keeps a hit allocation-free. The callback must only read memory;
// no owner for this key can start until it returns.
func (g *groupCacheGates[K]) idleRead(key K, read func()) bool {
	g.mu.RLock()
	defer g.mu.RUnlock()
	if g.active[key] != nil {
		return false
	}
	read()
	return true
}
