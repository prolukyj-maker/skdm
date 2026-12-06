package whatsmeow

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestPeerWorkersLargeGroups(t *testing.T) {
	t.Setenv("IDKBOT_PEER_CIPHER_WORKERS", "")
	for _, tc := range []struct{ devices, target int }{{63, 1}, {64, 2}, {127, 2}, {128, 4}, {511, 4}, {512, 8}, {2000, 8}} {
		if got := peerEncryptionWorkers(true, tc.devices); got != min(tc.target, runtime.GOMAXPROCS(0)) {
			t.Fatalf("%d devices: got %d", tc.devices, got)
		}
	}
	t.Setenv("IDKBOT_PEER_CIPHER_WORKERS", "auto")
	if got := peerEncryptionWorkers(true, 512); got != min(8, runtime.GOMAXPROCS(0)) {
		t.Fatal(got)
	}
	t.Setenv("IDKBOT_PEER_CIPHER_WORKERS", "1")
	if peerEncryptionWorkers(true, 2000) != 1 {
		t.Fatal("serial override ignored")
	}
	t.Setenv("IDKBOT_PEER_CIPHER_WORKERS", "100")
	if got := peerEncryptionWorkers(true, 2000); got != min(8, runtime.GOMAXPROCS(0)) {
		t.Fatal(got)
	}
	if peerEncryptionWorkers(false, 2000) != 1 || peerEncryptionWorkers(true, 63) != 1 {
		t.Fatal("small/private chat parallel")
	}
	t.Setenv("IDKBOT_PEER_CIPHER_WORKERS", "invalid")
	if peerEncryptionWorkers(true, 2000) != 1 {
		t.Fatal("invalid setting")
	}
}

func TestPeerEligibilityAliasesAndPrekeys(t *testing.T) {
	got := peerParallelEligibility([]string{"same:1", "different:1", "same:1", "new:1", ""}, []bool{true, true, true, false, true})
	want := []bool{false, true, false, false, false}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("index %d: %v", i, got)
		}
	}
}

func TestPeerStressBarriersAndOrder(t *testing.T) {
	const n = 2000
	addresses := make([]string, n)
	established := make([]bool, n)
	for i := range addresses {
		addresses[i] = fmt.Sprint(i)
		established[i] = true
	}
	addresses[500] = addresses[1500]
	established[1000] = false
	eligible := peerParallelEligibility(addresses, established)
	results := make([]int, n)
	var active, seen atomic.Int32
	parallel, peak, err := runPeerEncryption(context.Background(), eligible, 4, func(i int) error {
		now := active.Add(1)
		defer active.Add(-1)
		if now > 4 || (!eligible[i] && now != 1) {
			return fmt.Errorf("invalid concurrency at %d: %d", i, now)
		}
		if !eligible[i] && seen.Load() != int32(i) {
			return fmt.Errorf("barrier order at %d", i)
		}
		if results[i] != 0 {
			return fmt.Errorf("duplicate %d", i)
		}
		results[i] = i + 1
		seen.Add(1)
		runtime.Gosched()
		return nil
	})
	if err != nil || peak != 4 || parallel != n-3 || active.Load() != 0 {
		t.Fatalf("parallel=%d peak=%d active=%d err=%v", parallel, peak, active.Load(), err)
	}
	for i, value := range results {
		if value != i+1 {
			t.Fatal(i, value)
		}
	}
}

func TestPeerCancellationJoinsWorkers(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	eligible := make([]bool, 1000)
	for i := range eligible {
		eligible[i] = true
	}
	started := make(chan struct{}, 4)
	release := make(chan struct{})
	done := make(chan error, 1)
	var active atomic.Int32
	go func() {
		_, _, err := runPeerEncryption(ctx, eligible, 4, func(i int) error {
			active.Add(1)
			defer active.Add(-1)
			started <- struct{}{}
			<-release
			return nil
		})
		done <- err
	}()
	for i := 0; i < 4; i++ {
		select {
		case <-started:
		case <-time.After(3 * time.Second):
			t.Fatal("workers not started")
		}
	}
	cancel()
	select {
	case <-done:
		t.Fatal("returned before workers drained")
	default:
	}
	close(release)
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) || active.Load() != 0 {
			t.Fatal(err, active.Load())
		}
	case <-time.After(3 * time.Second):
		t.Fatal("did not drain")
	}
}

func TestPeerErrorStopsBeforeNextBarrier(t *testing.T) {
	eligible := make([]bool, 100)
	for i := range eligible {
		eligible[i] = true
	}
	eligible[50] = false
	failure := errors.New("failure")
	var barrier atomic.Bool
	_, _, err := runPeerEncryption(context.Background(), eligible, 4, func(i int) error {
		if i == 0 {
			return failure
		}
		if i >= 50 {
			barrier.Store(true)
		}
		return nil
	})
	if !errors.Is(err, failure) || barrier.Load() {
		t.Fatal(err, barrier.Load())
	}
}

func TestPeerPaddingImmutableAllValues(t *testing.T) {
	backing := bytes.Repeat([]byte{0x5a}, 100)
	plaintext := backing[:40]
	original := bytes.Clone(backing)
	var wg sync.WaitGroup
	for i := 0; i < 256; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			out := paddedPeerPlaintext(plaintext, byte(i))
			n := i & 15
			if n == 0 {
				n = 15
			}
			if len(out) != 40+n || !bytes.Equal(out[:40], plaintext) || !bytes.Equal(out[40:], bytes.Repeat([]byte{byte(n)}, n)) {
				t.Errorf("invalid padding %d", i)
			}
			out[0] = 0
		}(i)
	}
	wg.Wait()
	if !bytes.Equal(backing, original) {
		t.Fatal("shared input mutated")
	}
}

// CPU sintética: mide únicamente el planificador con trabajo independiente,
// no libsignal, la red ni el almacenamiento de WhatsApp.
func BenchmarkPeerSynthetic2000(b *testing.B) {
	eligible := make([]bool, 2000)
	for i := range eligible {
		eligible[i] = true
	}
	for _, workers := range []int{1, 2, 4, 8} {
		b.Run(fmt.Sprint(workers), func(b *testing.B) {
			results := make([][32]byte, len(eligible))
			b.ReportAllocs()
			b.ResetTimer()
			for j := 0; j < b.N; j++ {
				_, _, err := runPeerEncryption(context.Background(), eligible, workers, func(i int) error {
					digest := sha256.Sum256([]byte{byte(i), byte(i >> 8)})
					for k := 0; k < 500; k++ {
						digest = sha256.Sum256(digest[:])
					}
					results[i] = digest
					return nil
				})
				if err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func TestPeerShortRunsStaySerial(t *testing.T) {
	eligible := make([]bool, 63)
	for i := range eligible {
		eligible[i] = i%16 != 15
	}
	next := 0
	parallel, peak, err := runPeerEncryption(context.Background(), eligible, 8, func(i int) error {
		if i != next {
			return fmt.Errorf("order: %d != %d", i, next)
		}
		next++
		return nil
	})
	if err != nil || next != len(eligible) || parallel != 0 || peak != 1 {
		t.Fatal(err, next, parallel, peak)
	}
}

func TestPeerSerialParallelSameSyntheticResults(t *testing.T) {
	eligible := make([]bool, 2000)
	for i := range eligible {
		eligible[i] = i%251 != 0
	}
	run := func(workers int) [][32]byte {
		results := make([][32]byte, len(eligible))
		_, _, err := runPeerEncryption(context.Background(), eligible, workers, func(i int) error {
			results[i] = sha256.Sum256(paddedPeerPlaintext([]byte{byte(i), byte(i >> 8)}, byte(i)))
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		return results
	}
	serial, parallel := run(1), run(4)
	for i := range serial {
		if serial[i] != parallel[i] {
			t.Fatal("different output", i)
		}
	}
}
