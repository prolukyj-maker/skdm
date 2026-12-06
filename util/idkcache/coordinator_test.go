package idkcache

import (
	"fmt"
	"sync"
	"testing"
	"time"
)

func TestNoPressureWithoutDeniedAdmission(t *testing.T) {
	c := New(100)
	var a *Account
	a = c.Register("a", func(_ time.Time, mode Mode) bool {
		if mode == Pressure {
			t.Fatal("eviction without pressure")
		}
		return false
	})
	if !a.Admit(95) {
		t.Fatal("admission")
	}
	c.Step(time.Now())
	if c.Used() != 95 {
		t.Fatal(c.Used())
	}
	a.Close()
}

func TestPressureSurvivesEmptyBatch(t *testing.T) {
	c := New(100)
	for i := 0; i < 256; i++ {
		c.Register("empty", func(time.Time, Mode) bool { return true })
	}
	var a *Account
	a = c.Register("holder", func(_ time.Time, mode Mode) bool {
		if mode == Pressure {
			a.Remove(80, true)
			return true
		}
		return false
	})
	if !a.Admit(80) || a.Admit(40) {
		t.Fatal("admission")
	}
	for i := 0; i < 8; i++ {
		c.Step(time.Now())
	}
	if c.Used() != 0 || !a.Admit(40) {
		t.Fatal("pressure lost")
	}
	a.Close()
}

func TestPurgeRequestedDuringCallback(t *testing.T) {
	c := New(100)
	calls := 0
	a := c.Register("a", func(_ time.Time, mode Mode) bool {
		if mode != Purge {
			t.Fatal(mode)
		}
		calls++
		if calls == 1 {
			c.RequestClean("a")
		}
		return true
	})
	c.RequestClean("a")
	c.Step(time.Now())
	if !a.purging() {
		t.Fatal("second request lost")
	}
	c.Step(time.Now())
	if a.purging() || calls != 2 {
		t.Fatal(calls)
	}
	a.Close()
}

func TestCoordinatorConcurrentSources(t *testing.T) {
	for _, n := range []int{60, 500} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			c := New(16 << 10)
			var wg sync.WaitGroup
			done := make(chan struct{})
			wg.Add(1)
			go func() {
				defer wg.Done()
				for {
					select {
					case <-done:
						return
					default:
						c.Step(time.Now())
					}
				}
			}()
			var users sync.WaitGroup
			for i := 0; i < n; i++ {
				users.Add(1)
				go func() {
					defer users.Done()
					var mu sync.Mutex
					var a *Account
					var count int
					mu.Lock()
					a = c.Register("test", func(_ time.Time, mode Mode) bool {
						if !mu.TryLock() {
							return false
						}
						defer mu.Unlock()
						if mode != Expired && count > 0 {
							a.Remove(128, true)
							count--
						}
						return count == 0
					})
					mu.Unlock()
					for j := 0; j < 50; j++ {
						mu.Lock()
						if a.Admit(128) {
							count++
						}
						mu.Unlock()
					}
					mu.Lock()
					a.Close()
					mu.Unlock()
				}()
			}
			users.Wait()
			close(done)
			wg.Wait()
			if s := c.Stats(""); s.Bytes != 0 || s.Entries != 0 || s.Sources != 0 || c.Used() != 0 {
				t.Fatal(s)
			}
		})
	}
}
