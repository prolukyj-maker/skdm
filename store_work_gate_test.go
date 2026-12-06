package whatsmeow

import (
	"sync"
	"testing"
	"time"
)

func TestStoreWorkDrain(t *testing.T) {
	var w storeWork
	if !w.start() {
		t.Fatal("initial admission")
	}
	w.seal()
	if w.start() {
		t.Fatal("admission after seal")
	}
	done := make(chan struct{})
	go func() { w.wait(); close(done) }()
	select {
	case <-done:
		t.Fatal("returned before active work")
	case <-time.After(10 * time.Millisecond):
	}
	w.done()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("drain stuck")
	}
}
func TestStoreWorkConcurrentSeal(t *testing.T) {
	var w storeWork
	var callers sync.WaitGroup
	for i := 0; i < 200; i++ {
		callers.Add(1)
		go func() {
			defer callers.Done()
			if w.start() {
				w.done()
			}
		}()
	}
	w.seal()
	w.wait()
	callers.Wait()
	if w.start() {
		t.Fatal("reopened")
	}
}
