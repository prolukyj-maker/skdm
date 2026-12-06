package store

import (
	"context"
	"sync"
)

// Caché de identidades de solo lectura para un envío. libsignal consulta
// IsTrustedIdentity y SaveIdentity por cada dispositivo (2 consultas SQL por
// destinatario). Con cientos de dispositivos eso domina el tiempo de cifrado,
// así que se leen todas de una vez junto con las sesiones. Solo se sirven
// aciertos exactos: cualquier ausencia o diferencia cae al almacén normal, por
// lo que el comportamiento de confianza y guardado no cambia.

type contextKeyIdentity int

const contextKeyIdentityCache contextKeyIdentity = 0

// ManyIdentityGetter lo implementan los almacenes que pueden leer varias
// identidades en una sola consulta.
type ManyIdentityGetter interface {
	GetManyIdentities(ctx context.Context, addresses []string) (map[string][32]byte, error)
}

type identityCache struct {
	mu   sync.RWMutex
	keys map[string][32]byte
}

func cachedIdentityMatches(ctx context.Context, address string, key [32]byte) bool {
	if ctx == nil {
		return false
	}
	cache, ok := ctx.Value(contextKeyIdentityCache).(*identityCache)
	if !ok {
		return false
	}
	cache.mu.RLock()
	known, ok := cache.keys[address]
	cache.mu.RUnlock()
	return ok && known == key
}

// withIdentityCache precarga las identidades de addresses. Ante cualquier
// error devuelve ctx sin cambios (se usará la ruta SQL normal).
func (device *Device) withIdentityCache(ctx context.Context, addresses []string) context.Context {
	getter, ok := device.Identities.(ManyIdentityGetter)
	if !ok || len(addresses) == 0 {
		return ctx
	}
	found, err := getter.GetManyIdentities(ctx, addresses)
	if err != nil || len(found) == 0 {
		return ctx
	}
	return context.WithValue(ctx, contextKeyIdentityCache, &identityCache{keys: found})
}

func invalidateCachedIdentity(ctx context.Context, addr string) {
	if ctx == nil {
		return
	}
	if cache, ok := ctx.Value(contextKeyIdentityCache).(*identityCache); ok {
		cache.mu.Lock()
		delete(cache.keys, addr)
		cache.mu.Unlock()
	}
}

// Invalidate only after the identity removal succeeded.
func (device *Device) InvalidateCachedIdentity(ctx context.Context, addr string) {
	invalidateCachedIdentity(ctx, addr)
}
