package sqlstore

import (
	"context"
	"sync"
)

// Coordinates outgoing session batches and automatic historical secret chunks
// for ONE container. It does not reorder ordinary decryption transactions.
// After 8 preferred grants, a waiting historical chunk receives a turn.
type sessionPriority struct {
	mu                sync.Mutex
	changed           chan struct{}
	active            bool
	high, low, streak int
}

func (g *sessionPriority) notifyLocked() {
	if g.changed != nil {
		close(g.changed)
	}
	g.changed = make(chan struct{})
}

func (g *sessionPriority) acquire(ctx context.Context, preferred bool) (func(), error) {
	g.mu.Lock()
	if preferred {
		g.high++
	} else {
		g.low++
	}
	remove := func() {
		if preferred {
			g.high--
		} else {
			g.low--
		}
	}
	for {
		if err := ctx.Err(); err != nil {
			remove()
			g.notifyLocked()
			g.mu.Unlock()
			return nil, err
		}
		allowed := !g.active && ((preferred && (g.low == 0 || g.streak < 8)) || (!preferred && (g.high == 0 || g.streak >= 8)))
		if allowed {
			remove()
			g.active = true
			if preferred && g.low > 0 {
				g.streak++
			} else {
				g.streak = 0
			}
			g.mu.Unlock()
			var once sync.Once
			return func() { once.Do(func() { g.mu.Lock(); g.active = false; g.notifyLocked(); g.mu.Unlock() }) }, nil
		}
		if g.changed == nil {
			g.changed = make(chan struct{})
		}
		ch := g.changed
		g.mu.Unlock()
		select {
		case <-ctx.Done():
		case <-ch:
		}
		g.mu.Lock()
	}
}
