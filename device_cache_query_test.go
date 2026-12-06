package whatsmeow

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type pruebaCacheDispositivos struct {
	q     deviceCacheQueries[int]
	mu    sync.Mutex
	cache map[int][]int
}

func (p *pruebaCacheDispositivos) consultar(ctx context.Context, keys []int, fetch func(context.Context, []int) (map[int][]int, error)) ([]int, error) {
	return consultarCacheDispositivos(ctx, &p.q, &p.mu, p.cache, keys, func(v []int) bool { return len(v) > 0 }, func(dst, v []int) []int { return append(dst, v...) }, fetch)
}
func TestDeviceCacheHitNoEsperaRed(t *testing.T) {
	p := &pruebaCacheDispositivos{cache: map[int][]int{1: {10}}}
	inicio, liberar, fin := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	defer close(liberar)
	go func() {
		_, err := p.consultar(context.Background(), []int{2}, func(context.Context, []int) (map[int][]int, error) {
			close(inicio)
			<-liberar
			return map[int][]int{2: {20}}, nil
		})
		fin <- err
	}()
	<-inicio
	hit := make(chan []int, 1)
	go func() { v, _ := p.consultar(context.Background(), []int{1}, nil); hit <- v }()
	select {
	case v := <-hit:
		if !reflect.DeepEqual(v, []int{10}) {
			t.Fatal(v)
		}
	case <-time.After(time.Second):
		t.Fatal("un hit esperó la red")
	}
	// La notificación también puede tomar el mutex durante el fetch.
	notificado := make(chan struct{})
	go func() { p.mu.Lock(); p.cache[1] = []int{11}; p.mu.Unlock(); close(notificado) }()
	select {
	case <-notificado:
	case <-time.After(time.Second):
		t.Fatal("notificación bloqueada por la red")
	}
}
func TestDeviceCacheComparteMissYCancelacion(t *testing.T) {
	p := &pruebaCacheDispositivos{cache: map[int][]int{}}
	var llamadas atomic.Int32
	inicio, liberar := make(chan struct{}), make(chan struct{})
	fetch := func(ctx context.Context, keys []int) (map[int][]int, error) {
		if llamadas.Add(1) == 1 {
			close(inicio)
		}
		<-liberar
		return map[int][]int{2: {20}}, nil
	}
	var wg sync.WaitGroup
	for i := 0; i < 30; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			v, e := p.consultar(context.Background(), []int{2}, fetch)
			if e != nil || !reflect.DeepEqual(v, []int{20}) {
				t.Errorf("resultado %v %v", v, e)
			}
		}()
	}
	<-inicio
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	if _, e := p.consultar(ctx, []int{2}, fetch); !errors.Is(e, context.DeadlineExceeded) {
		t.Errorf("cancelación: %v", e)
	}
	close(liberar)
	wg.Wait()
	if llamadas.Load() != 1 {
		t.Fatalf("consultas: %d", llamadas.Load())
	}
}
func TestDeviceCacheNoResucitaEntradaInvalidada(t *testing.T) {
	p := &pruebaCacheDispositivos{cache: map[int][]int{}}
	llamadas := 0
	v, e := p.consultar(context.Background(), []int{2}, func(context.Context, []int) (map[int][]int, error) {
		llamadas++
		if llamadas == 1 {
			p.mu.Lock()
			p.q.invalidar(2)
			delete(p.cache, 2)
			p.mu.Unlock()
			return map[int][]int{2: {20}}, nil
		}
		return map[int][]int{2: {21}}, nil
	})
	if e != nil || llamadas != 2 || !reflect.DeepEqual(v, []int{21}) {
		t.Fatalf("%v %v %d", v, e, llamadas)
	}
}
func TestDeviceCacheNotificacionGanaYNoComparteSlice(t *testing.T) {
	p := &pruebaCacheDispositivos{cache: map[int][]int{1: {10}}}
	v, e := p.consultar(context.Background(), []int{1, 2}, func(context.Context, []int) (map[int][]int, error) {
		p.mu.Lock()
		p.q.invalidar(2)
		p.cache[2] = []int{22}
		p.cache[1][0] = 11
		p.mu.Unlock()
		return map[int][]int{2: {20}}, nil
	})
	if e != nil || !reflect.DeepEqual(v, []int{11, 22}) {
		t.Fatalf("%v %v", v, e)
	}
	p.cache[2][0] = 99
	if v[1] != 22 {
		t.Fatal("slice compartido")
	}
}
func TestDeviceCacheInestabilidadAcotada(t *testing.T) {
	p := &pruebaCacheDispositivos{cache: map[int][]int{}}
	n := 0
	_, e := p.consultar(context.Background(), []int{1}, func(context.Context, []int) (map[int][]int, error) {
		n++
		p.mu.Lock()
		p.q.invalidar(1)
		p.mu.Unlock()
		return map[int][]int{1: {10}}, nil
	})
	if e == nil || n != 3 || len(p.cache) != 0 {
		t.Fatalf("%v %d %v", e, n, p.cache)
	}
}
func TestDeviceCacheGrupoMil(t *testing.T) {
	p := &pruebaCacheDispositivos{cache: map[int][]int{}}
	keys := make([]int, 1000)
	for i := range keys {
		keys[i] = i
		p.cache[i] = []int{i * 2, i*2 + 1}
	}
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				v, e := p.consultar(context.Background(), keys, nil)
				if e != nil || len(v) != 2000 {
					t.Errorf("%v, %d", e, len(v))
					return
				}
			}
		}()
	}
	wg.Wait()
}
func BenchmarkDeviceCacheGrupoMil(b *testing.B) {
	for _, n := range []int{100, 1000} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			p := &pruebaCacheDispositivos{cache: map[int][]int{}}
			keys := make([]int, n)
			for i := range keys {
				keys[i] = i
				p.cache[i] = []int{i * 2, i*2 + 1}
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				v, e := p.consultar(context.Background(), keys, nil)
				if e != nil || len(v) != 2*n {
					b.Fatal(e)
				}
			}
		})
	}
}

func TestDeviceMappingWaitIsolatedAndMeasured(t *testing.T) {
	p := &pruebaCacheDispositivos{cache: map[int][]int{1: {10}, 2: {20}}}
	p.mu.Lock()
	p.q.beginMapping(1, 3)
	p.mu.Unlock()
	var stats DeviceLookupStats
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := consultarCacheDispositivos(ctx, &p.q, &p.mu, p.cache, []int{1}, func(v []int) bool { return len(v) > 0 }, func(dst, v []int) []int { return append(dst, v...) }, nil, &stats)
		done <- err
	}()
	hit := make(chan []int, 1)
	go func() { v, _ := p.consultar(context.Background(), []int{2}, nil); hit <- v }()
	select {
	case v := <-hit:
		if !reflect.DeepEqual(v, []int{20}) {
			t.Fatal(v)
		}
	case <-time.After(time.Second):
		t.Fatal("unrelated hit blocked by mapping")
	}
	if err := <-done; !errors.Is(err, context.DeadlineExceeded) || stats.MappingWait == 0 {
		t.Fatalf("mapping wait: %v %+v", err, stats)
	}
	p.q.endMapping(&p.mu, 1, 3)
	var next DeviceLookupStats
	v, err := consultarCacheDispositivos(context.Background(), &p.q, &p.mu, p.cache, []int{1, 4}, func(v []int) bool { return len(v) > 0 }, func(dst, v []int) []int { return append(dst, v...) }, func(_ context.Context, keys []int) (map[int][]int, error) { return map[int][]int{4: {40}}, nil }, &next)
	if err != nil || !reflect.DeepEqual(v, []int{10, 40}) || next.Hits != 1 || next.Misses != 1 || next.Fetches != 1 || next.Requested != 1 {
		t.Fatalf("%v %v %+v", v, err, next)
	}
}

func TestVerifiedDeviceDelta(t *testing.T) {
	old := []int{1, 2}
	hash := func(v []int) string { return fmt.Sprint(v) }
	for _, tc := range []struct {
		tag, expected string
		device        int
		valid         bool
		want          []int
	}{
		{"add", "[1 2 3]", 3, true, []int{1, 2, 3}},
		{"remove", "[2]", 1, true, []int{2}},
		{"add", "wrong", 3, false, nil},
		{"update", "[1 2]", 1, false, nil},
		{"remove", "", 1, false, nil},
	} {
		got, ok := applyVerifiedDeviceDelta(old, tc.device, tc.tag, tc.expected, hash)
		if ok != tc.valid || !reflect.DeepEqual(got, tc.want) || !reflect.DeepEqual(old, []int{1, 2}) {
			t.Fatalf("%+v: %v %v original %v", tc, got, ok, old)
		}
	}
}
