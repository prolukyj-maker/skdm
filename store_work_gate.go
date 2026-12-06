package whatsmeow

import "sync"

// storeWork tracks known background workers that may use the session store.
// Admission and sealing share a lock: Wait cannot race with a late Add.
type storeWork struct {
	mu     sync.Mutex
	sealed bool
	wg     sync.WaitGroup
}

func (w *storeWork) start() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.sealed {
		return false
	}
	w.wg.Add(1)
	return true
}
func (w *storeWork) done() { w.wg.Done() }
func (w *storeWork) seal() { w.mu.Lock(); w.sealed = true; w.mu.Unlock() }
func (w *storeWork) wait() { w.wg.Wait() }
