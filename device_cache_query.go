package whatsmeow

import (
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	"go.mau.fi/whatsmeow/types"
)

// deviceCacheQueries serializa únicamente las consultas de dispositivos que
// tienen misses. Los hits y las notificaciones no esperan la red. pending se
// protege con el mismo mutex que el mapa de dispositivos.
type deviceCacheQueries[K comparable] struct {
	once     sync.Once
	gate     chan struct{}
	pending  map[K]bool
	mappings map[K]*deviceMappingWait
}

// A mapping update must finish before its own device list is used, but must
// not hold the cache mutex across SQLite I/O. The map is protected by mu.
type deviceMappingWait struct {
	done chan struct{}
	refs int
}

func (q *deviceCacheQueries[K]) beginMapping(keys ...K) {
	if q.mappings == nil {
		q.mappings = make(map[K]*deviceMappingWait)
	}
	for _, k := range keys {
		w := q.mappings[k]
		if w == nil {
			w = &deviceMappingWait{done: make(chan struct{})}
			q.mappings[k] = w
		}
		w.refs++
	}
}
func (q *deviceCacheQueries[K]) endMapping(mu *sync.Mutex, keys ...K) {
	mu.Lock()
	defer mu.Unlock()
	for _, k := range keys {
		w := q.mappings[k]
		if w == nil {
			continue
		}
		w.refs--
		if w.refs == 0 {
			delete(q.mappings, k)
			close(w.done)
		}
	}
}

// Returns with mu held only on success. Wait outside the mutex, and recheck
// after wakeup so no new mapping notification can slip past the snapshot.
func lockDeviceSnapshot[K comparable](ctx context.Context, q *deviceCacheQueries[K], mu *sync.Mutex, keys []K, stats *DeviceLookupStats) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		lockDeviceCache(mu, stats)
		var done <-chan struct{}
		if len(q.mappings) > 0 {
			for _, k := range keys {
				if w := q.mappings[k]; w != nil {
					done = w.done
					break
				}
			}
		}
		if done == nil {
			return nil
		}
		mu.Unlock()
		var start time.Time
		if stats != nil {
			start = time.Now()
		}
		select {
		case <-done:
		case <-ctx.Done():
		}
		if stats != nil {
			stats.MappingWait += time.Since(start)
		}
	}
}

// invalidar se llama bajo el mutex de la caché, incluso si no había entrada.
func (q *deviceCacheQueries[K]) invalidar(key K) {
	if _, ok := q.pending[key]; ok {
		q.pending[key] = true
	}
}

// DeviceLookupStats describes the device lookup, not encryption. Counts refer
// to initial cache checks (including prewarm and actual lookup), not unique peers.
type DeviceLookupStats struct {
	Hits, Misses, Fetches, Requested         int
	LockWait, GateWait, MappingWait, Network time.Duration
}

func lockDeviceCache(mu *sync.Mutex, stats *DeviceLookupStats) {
	if stats == nil {
		mu.Lock()
		return
	}
	start := time.Now()
	mu.Lock()
	stats.LockWait += time.Since(start)
}

func consultarCacheDispositivos[K comparable, V any, R any](ctx context.Context, q *deviceCacheQueries[K], mu *sync.Mutex, cache map[K]V, keys []K, usable func(V) bool, appendValue func([]R, V) []R, fetch func(context.Context, []K) (map[K]V, error), metrics ...*DeviceLookupStats) ([]R, error) {
	var stats *DeviceLookupStats
	if len(metrics) > 0 {
		stats = metrics[0]
	}
	// La foto se copia bajo el candado: las notificaciones pueden modificar slices.
	foto := func(ausentes map[K]bool, initial bool) ([]R, []K) {
		out := make([]R, 0, len(keys))
		var faltan []K
		var vistos map[K]bool
		for _, k := range keys {
			if v, ok := cache[k]; ok && usable(v) {
				out = appendValue(out, v)
				if initial && stats != nil {
					stats.Hits++
				}
			} else if !ausentes[k] && !vistos[k] {
				faltan = append(faltan, k)
				if initial && stats != nil {
					stats.Misses++
				}
				if vistos == nil {
					vistos = make(map[K]bool)
				}
				vistos[k] = true
			}
		}
		return out, faltan
	}
	if err := lockDeviceSnapshot(ctx, q, mu, keys, stats); err != nil {
		return nil, err
	}
	out, faltan := foto(nil, true)
	mu.Unlock()
	if len(faltan) == 0 {
		return out, nil
	}
	q.once.Do(func() { q.gate = make(chan struct{}, 1) })
	var gateStart time.Time
	if stats != nil {
		gateStart = time.Now()
	}
	select {
	case q.gate <- struct{}{}:
	case <-ctx.Done():
		if stats != nil {
			stats.GateWait += time.Since(gateStart)
		}
		return nil, ctx.Err()
	}
	if stats != nil {
		stats.GateWait += time.Since(gateStart)
	}
	defer func() { <-q.gate }()
	ausentes := make(map[K]bool)
	for intento := 0; ; intento++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if err := lockDeviceSnapshot(ctx, q, mu, keys, stats); err != nil {
			return nil, err
		}
		out, faltan = foto(ausentes, false)
		if len(faltan) == 0 {
			mu.Unlock()
			return out, nil
		}
		if intento == 3 {
			mu.Unlock()
			return nil, errors.New("la lista de dispositivos cambió durante tres consultas consecutivas")
		}
		q.pending = make(map[K]bool, len(faltan))
		for _, k := range faltan {
			q.pending[k] = false
		}
		mu.Unlock()
		var netStart time.Time
		if stats != nil {
			stats.Fetches++
			stats.Requested += len(faltan)
			netStart = time.Now()
		}
		respuesta, err := fetch(ctx, faltan)
		if stats != nil {
			stats.Network += time.Since(netStart)
		}
		lockDeviceCache(mu, stats)
		if err == nil {
			for _, k := range faltan {
				// Una notificación más reciente tiene prioridad sobre la respuesta de red.
				if q.pending[k] {
					continue
				}
				if v, ok := respuesta[k]; ok && usable(v) {
					cache[k] = v
				} else {
					ausentes[k] = true
				}
			}
		}
		q.pending = nil
		mu.Unlock()
		if err != nil {
			return nil, err
		}
	}
}

// applyVerifiedDeviceDelta never mutates the stored snapshot on failure.
// Missing or mismatched hashes require a fresh lookup, not a guessed list.
func applyVerifiedDeviceDelta[T comparable](old []T, device T, tag, expected string, hash func([]T) string) ([]T, bool) {
	if len(old) == 0 || expected == "" {
		return nil, false
	}
	next := slices.Clone(old)
	switch tag {
	case "add":
		if !slices.Contains(next, device) {
			next = append(next, device)
		}
	case "remove":
		next = slices.DeleteFunc(next, func(v T) bool { return v == device })
	default:
		return nil, false
	}
	if len(next) == 0 || hash(next) != expected {
		return nil, false
	}
	return next, true
}

// A phash mismatch can result from a stale linked-device list even when the
// membership is unchanged. Fence pending lookups before dropping those lists.
func (cli *Client) invalidateParticipantDevices(members []types.JID) {
	cli.userDevicesCacheLock.Lock()
	defer cli.userDevicesCacheLock.Unlock()
	for _, jid := range members {
		cli.userDevicesQueries.invalidar(jid)
		delete(cli.userDevicesCache, jid)
	}
}

// Check only for cold entries; do not copy the hot device lists twice.
// The actual send still calls GetUserDevices with the latest membership.
func (cli *Client) hasColdGroupDevices(members []types.JID, metrics ...*DeviceLookupStats) bool {
	var stats *DeviceLookupStats
	if len(metrics) > 0 {
		stats = metrics[0]
	}
	lockDeviceCache(&cli.userDevicesCacheLock, stats)
	defer cli.userDevicesCacheLock.Unlock()
	for _, jid := range members {
		if jid.IsBot() && jid.Server != types.MessengerServer {
			continue
		}
		if cli.userDevicesQueries.mappings[jid] != nil || !cli.userDevicesCache[jid].vigente() {
			return true
		}
	}
	return false
}
