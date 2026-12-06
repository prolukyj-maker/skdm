package store

import (
	"context"
	"testing"

	"go.mau.fi/libsignal/ecc"
	"go.mau.fi/libsignal/keys/identity"
	"go.mau.fi/libsignal/keys/prekey"
	"go.mau.fi/libsignal/protocol"
	"go.mau.fi/libsignal/session"
	"go.mau.fi/libsignal/util/optional"
	"go.mau.fi/whatsmeow/util/keys"
)

type scopedSessionTestBackend struct {
	SessionStore
	reads, existence int
}

func (b *scopedSessionTestBackend) GetManySessions(_ context.Context, addresses []string) (map[string][]byte, error) {
	out := make(map[string][]byte, len(addresses))
	for _, addr := range addresses {
		out[addr] = nil
	}
	return out, nil
}
func (b *scopedSessionTestBackend) GetSession(context.Context, string) ([]byte, error) {
	b.reads++
	return nil, nil
}
func (b *scopedSessionTestBackend) HasSession(context.Context, string) (bool, error) {
	b.existence++
	return false, nil
}

func TestSessionCacheScopeAndReset(t *testing.T) {
	backend := &scopedSessionTestBackend{}
	device := &Device{Sessions: backend}
	ctx := context.Background()
	a := protocol.NewSignalAddress("a", 1)
	b := protocol.NewSignalAddress("b", 1)
	_, scoped, err := device.WithCachedSessions(ctx, []string{a.String()})
	if err != nil {
		t.Fatal(err)
	}
	if found, err := device.ContainsSession(scoped, a); err != nil || found || backend.existence != 0 {
		t.Fatal(found, err, backend.existence)
	}
	first, err := device.LoadSession(scoped, b)
	if err != nil {
		t.Fatal(err)
	}
	second, err := device.LoadSession(scoped, b)
	if err != nil || first != second || backend.reads != 1 {
		t.Fatal("fallback not cached", err, backend.reads)
	}
	if err = device.StoreSession(scoped, b, first); err != nil {
		t.Fatal(err)
	}
	if found, err := device.ContainsSession(scoped, b); err != nil || !found || backend.existence != 0 {
		t.Fatal(found, err, backend.existence)
	}
	device.ResetCachedSessionAfterDelete(scoped, b.String())
	if found, err := device.ContainsSession(scoped, b); err != nil || found {
		t.Fatal(found, err)
	}
	reset, err := device.LoadSession(scoped, b)
	if err != nil || reset == first {
		t.Fatal("deleted record reused", err)
	}
	other, err := device.LoadSession(ctx, b)
	if err != nil || other == reset || backend.reads != 2 {
		t.Fatal("cache escaped scope", err, backend.reads)
	}
}

func TestIdentityCacheLocalInvalidation(t *testing.T) {
	key := [32]byte{1}
	ctx := context.WithValue(context.Background(), contextKeyIdentityCache, &identityCache{keys: map[string][32]byte{"a": key, "b": key}})
	if !cachedIdentityMatches(ctx, "a", key) {
		t.Fatal("missing cache hit")
	}
	invalidateCachedIdentity(ctx, "a")
	if cachedIdentityMatches(ctx, "a", key) || !cachedIdentityMatches(ctx, "b", key) {
		t.Fatal("invalidated wrong identity")
	}
}

type guardScopeBackend struct {
	scopedSessionTestBackend
	on                 bool
	checked, unchecked int
}

func (b *guardScopeBackend) CheckedSessionWrites(context.Context) bool { return b.on }
func (b *guardScopeBackend) PutManySessionsChecked(_ context.Context, sessions, originals map[string][]byte) error {
	b.checked++
	if len(sessions) != len(originals) {
		panic("missing original")
	}
	return nil
}
func (b *guardScopeBackend) PutManySessions(context.Context, map[string][]byte) error {
	b.unchecked++
	return nil
}

func TestGuardPolicyFrozenPerSend(t *testing.T) {
	backend := &guardScopeBackend{on: true}
	device := &Device{Sessions: backend, IdentityKey: keys.NewKeyPair()}
	peer := keys.NewKeyPair()
	signed := peer.CreateSignedPreKey(1)
	identityKey := identity.NewKey(ecc.NewDjbECPublicKey(*peer.Pub))
	bundle := prekey.NewBundle(1, 1, optional.NewEmptyUint32(), 1, nil, ecc.NewDjbECPublicKey(*signed.Pub), *signed.Signature, identityKey)
	ctx := context.Background()
	a := protocol.NewSignalAddress("a", 1)
	for _, startOn := range []bool{true, false} {
		backend.on = startOn
		_, scoped, err := device.WithCachedSessions(ctx, []string{a.String()})
		if err != nil {
			t.Fatal(err)
		}
		backend.on = !startOn
		scoped = context.WithValue(scoped, contextKeyIdentityCache, &identityCache{keys: map[string][32]byte{a.String(): *peer.Pub}})
		if err = session.NewBuilderFromSignal(device, a, SignalProtobufSerializer).ProcessBundle(scoped, bundle); err != nil {
			t.Fatal(err)
		}
		if err = device.PutCachedSessions(scoped); err != nil {
			t.Fatal(err)
		}
	}
	if backend.checked != 1 || backend.unchecked != 1 {
		t.Fatal(backend.checked, backend.unchecked)
	}
}
