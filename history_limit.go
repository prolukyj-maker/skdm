package whatsmeow

import (
	"context"
	"os"
	"strconv"
	"strings"
	"sync"

	"golang.org/x/sync/semaphore"
)

// Limit automatic history downloads/persistence across all clients, not live
// messages or manual history requests. Waiting is cancellable during shutdown.
type historyLimit struct {
	slots *semaphore.Weighted
	limit int64
}

func newHistoryLimit(n int) *historyLimit {
	return &historyLimit{semaphore.NewWeighted(int64(n)), int64(n)}
}

var globalHistoryLimit = sync.OnceValue(func() *historyLimit { return newHistoryLimit(historyParallelism(os.Getenv("IDKBOT_HISTORY_WORKERS"))) })

func historyParallelism(raw string) int {
	n, err := strconv.Atoi(strings.TrimSpace(raw))
	if err != nil || n < 1 || n > 32 {
		return 2
	}
	return n
}

// A pressured job waits for active downloads to drain. Weighted admission
// preserves queue order and cancellation without interrupting their writes.
func (h *historyLimit) acquire(ctx context.Context, pressure bool) (func(), error) {
	weight := int64(1)
	if pressure {
		weight = h.limit
	}
	if err := h.slots.Acquire(ctx, weight); err != nil {
		return nil, err
	}
	return func() { h.slots.Release(weight) }, nil
}
