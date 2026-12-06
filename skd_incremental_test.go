package whatsmeow

import (
	"fmt"
	"sync"
	"testing"
	"time"
)

func skdTestDevices(n int) []int {
	d := make([]int, n)
	for i := range d {
		d[i] = i + 1
	}
	return d
}
func TestSKDModeOptIn(t *testing.T) {
	for _, v := range []struct{ in, want string }{{"", "off"}, {"true", "off"}, {"shadow", "shadow"}, {"on", "on"}, {" OFF ", "off"}} {
		t.Setenv("IDKBOT_SKDM_INCREMENTAL", v.in)
		if got := skdMode(); got != v.want {
			t.Fatalf("%q: %s", v.in, got)
		}
	}
}
func TestSKDGeneration(t *testing.T) {
	key := make([]byte, 33)
	key[0] = 5
	a, ok := skdGeneration(1, key, "sender")
	if !ok {
		t.Fatal("valid")
	}
	b, _ := skdGeneration(2, key, "sender")
	c, _ := skdGeneration(1, key, "other")
	key[5] = 1
	d, _ := skdGeneration(1, key, "sender")
	if a == b || a == c || a == d {
		t.Fatal("fingerprint reused")
	}
	if _, ok := skdGeneration(1, key[:32], "sender"); ok {
		t.Fatal("accepted malformed key")
	}
}
func TestSKDAckNotConfirmation(t *testing.T) {
	var s skdTracker[int]
	now := time.Now()
	d := skdTestDevices(1000)
	g := [32]byte{1}
	_, _, a := s.plan(0, "first", s.snapshot(), g, 1, d, now, true)
	s.read(0, 1, []string{"first"}, now)
	s.ack(a, d[:800], now)
	selected, n, _ := s.plan(0, "second", s.snapshot(), g, 2, d, now, true)
	if n != 0 || len(selected) != 1000 {
		t.Fatal("ack or early receipt counted")
	}
	s.read(0, 801, []string{"first"}, now)
	s.read(0, 2, []string{"wrong"}, now)
	s.read(0, 3, []string{"first"}, now)
	selected, n, _ = s.plan(0, "third", s.snapshot(), g, 3, d, now, true)
	if n != 1 || len(selected) != 999 || selected[2] == 3 {
		t.Fatal(n, len(selected))
	}
	selected, n, _ = s.plan(0, "shadow", s.snapshot(), g, 4, d, now, false)
	if n != 1 || len(selected) != 1000 {
		t.Fatal("shadow omitted device")
	}
}
func TestSKDInvalidateAndLateAck(t *testing.T) {
	var s skdTracker[int]
	now := time.Now()
	d := skdTestDevices(64)
	g := [32]byte{1}
	e := s.snapshot()
	_, _, a := s.plan(0, "old", e, g, 1, d, now, true)
	s.invalidate(0)
	if s.valid(a) {
		t.Fatal("old ticket")
	}
	s.ack(a, d, now)
	s.read(0, 1, []string{"old"}, now)
	_, n, b := s.plan(0, "old-epoch", e, g, 2, d, now, true)
	if n != 0 || b != nil {
		t.Fatal("stale metadata")
	}
	_, _, a = s.plan(0, "new", s.snapshot(), g, 3, d, now, true)
	s.ack(a, d, now)
	s.read(0, 1, []string{"new"}, now)
	s.reset()
	_, n, _ = s.plan(0, "reset", s.snapshot(), g, 4, d, now, true)
	if n != 0 {
		t.Fatal("reset kept confirmations")
	}
}
func TestSKDFullRedistribution(t *testing.T) {
	for _, kind := range []string{"rotation", "rollback", "gap", "membership", "time", "count", "duplicates"} {
		t.Run(kind, func(t *testing.T) {
			var s skdTracker[int]
			now := time.Now()
			d := skdTestDevices(64)
			g := [32]byte{1}
			_, _, a := s.plan(0, "first", s.snapshot(), g, 1, d, now, true)
			s.ack(a, d, now)
			s.read(0, 1, []string{"first"}, now)
			it := uint32(2)
			switch kind {
			case "rotation":
				g[0] = 2
			case "rollback":
				it = 1
			case "gap":
				it = 100
			case "membership":
				d[1] = 1000
			case "time":
				now = now.Add(skdFullInterval)
			case "duplicates":
				d[1] = d[0]
			case "count":
				for j := 1; j < skdFullEvery; j++ {
					_, n, _ := s.plan(0, fmt.Sprint(j), s.snapshot(), g, it, d, now, true)
					if n != 1 {
						t.Fatal("early full", j)
					}
					it++
				}
			}
			sel, n, _ := s.plan(0, "reset", s.snapshot(), g, it, d, now, true)
			if n != 0 || len(sel) != 64 {
				t.Fatal(n, len(sel))
			}
		})
	}
}
func TestSKDBoundedAndConcurrent(t *testing.T) {
	var s skdTracker[int]
	d := skdTestDevices(2000)
	g := [32]byte{1}
	now := time.Now()
	for i := 0; i < skdMaxGroups+3; i++ {
		for j := 1; j < 6; j++ {
			_, _, ticket := s.plan(i, fmt.Sprint(j), s.snapshot(), g, uint32(j), d, now.Add(time.Duration(i*10+j)*time.Millisecond), true)
			s.ack(ticket, d, now)
		}
	}
	if len(s.groups) != skdMaxGroups {
		t.Fatal(len(s.groups))
	}
	for _, group := range s.groups {
		if len(group.pending) > skdMaxPending {
			t.Fatal("pending unbounded")
		}
	}
	var wg sync.WaitGroup
	for j := 0; j < 8; j++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for k := 0; k < 100; k++ {
				switch i % 4 {
				case 0:
					s.reset()
				case 1:
					s.read(1, k, []string{"1"}, now)
				case 2:
					s.invalidate(k)
				case 3:
					_, _, a := s.plan(1, fmt.Sprint(k), s.snapshot(), g, uint32(k), d, now, true)
					s.ack(a, d, now)
				}
			}
		}(j)
	}
	wg.Wait()
}
func TestSKDNoEmptyDistribution(t *testing.T) {
	var s skdTracker[int]
	d := skdTestDevices(64)
	g := [32]byte{1}
	now := time.Now()
	_, _, a := s.plan(0, "first", s.snapshot(), g, 1, d, now, true)
	s.ack(a, d, now)
	for _, device := range d {
		s.read(0, device, []string{"first"}, now)
	}
	sel, n, _ := s.plan(0, "second", s.snapshot(), g, 2, d, now, true)
	if n != 64 || len(sel) != 64 {
		t.Fatal(n, len(sel))
	}
}
func BenchmarkSKDPlan2000(b *testing.B) {
	var s skdTracker[int]
	d := skdTestDevices(2000)
	g := [32]byte{1}
	now := time.Now()
	_, _, a := s.plan(0, "first", s.snapshot(), g, 1, d, now, true)
	s.ack(a, d, now)
	for _, device := range d[:1000] {
		s.read(0, device, []string{"first"}, now)
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		s.plan(0, "bench", s.snapshot(), g, uint32(i+2), d, now, true)
	}
}

func TestSKD2000IsolationAndPotential(t *testing.T) {
	var s skdTracker[int]
	d := skdTestDevices(2000)
	now := time.Now()
	g := [32]byte{1}
	_, _, a := s.plan(0, "a", s.snapshot(), g, 1, d, now, false)
	s.ack(a, d, now)
	for _, device := range d[:1000] {
		s.read(0, device, []string{"a"}, now)
	}
	sel, n, _ := s.plan(0, "b", s.snapshot(), g, 2, d, now, false)
	if n != 1000 || len(sel) != 2000 {
		t.Fatal(n, len(sel))
	}
	sel, n, _ = s.plan(0, "c", s.snapshot(), g, 3, d, now, true)
	if n != 1000 || len(sel) != 1000 || sel[0] != 1001 {
		t.Fatal(n, len(sel))
	}
	sel, n, _ = s.plan(1, "d", s.snapshot(), g, 4, d, now, true)
	if n != 0 || len(sel) != 2000 {
		t.Fatal("leaked between groups")
	}
	var other skdTracker[int]
	_, n, _ = other.plan(0, "a", other.snapshot(), g, 4, d, now, true)
	if n != 0 {
		t.Fatal("leaked between sessions")
	}
}
