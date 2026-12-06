package whatsmeow

import (
	"context"
	"testing"
	"time"

	"go.mau.fi/whatsmeow/types"
)

func usuarios(n ...string) (out []types.JID) {
	for _, u := range n {
		out = append(out, types.NewJID(u, types.HiddenUserServer))
	}
	return
}

func TestUsuarioSinDispositivosNoRepiteUsync(t *testing.T) {
	m := usuarios("1", "2", "3")
	cli := &Client{userDevicesCache: map[types.JID]deviceCache{}}
	llamadas := 0
	fetch := func(_ context.Context, pedidos []types.JID) (map[types.JID]deviceCache, error) {
		llamadas++
		out := map[types.JID]deviceCache{m[0]: {devices: m[:1]}, m[1]: {devices: m[1:2]}}
		cli.marcarSinDispositivos(pedidos, out, time.Now())
		return out, nil
	}
	consultar := func() []types.JID {
		d, err := consultarCacheDispositivos(context.Background(), &cli.userDevicesQueries, &cli.userDevicesCacheLock, cli.userDevicesCache, m,
			deviceCache.vigente, func(dst []types.JID, v deviceCache) []types.JID { return append(dst, v.devices...) }, fetch)
		if err != nil {
			t.Fatal(err)
		}
		return d
	}
	for range 5 {
		if d := consultar(); len(d) != 2 {
			t.Fatalf("dispositivos: %v", d)
		}
	}
	if llamadas != 1 {
		t.Fatalf("usync se llamó %d veces", llamadas)
	}
	if cli.hasColdGroupDevices(m) {
		t.Fatal("el grupo sigue marcado como frío")
	}
	// Al vencer se vuelve a preguntar.
	cli.userDevicesCache[m[2]] = deviceCache{vacioHasta: time.Now().Add(-time.Second)}
	if !cli.hasColdGroupDevices(m) {
		t.Fatal("la entrada vencida debe consultarse")
	}
	consultar()
	if llamadas != 2 {
		t.Fatalf("usync tras vencer: %d", llamadas)
	}
}

func TestCacheNegativaConservadora(t *testing.T) {
	m := usuarios("1", "2", "3")
	cli := &Client{}
	chica := map[types.JID]deviceCache{m[0]: {devices: m[:1]}}
	cli.marcarSinDispositivos(m[:2], chica, time.Now())
	if len(chica) != 1 {
		t.Fatal("una consulta pequeña no debe recordar vacíos")
	}
	vacia := map[types.JID]deviceCache{}
	cli.marcarSinDispositivos(m, vacia, time.Now())
	if len(vacia) != 0 {
		t.Fatal("una respuesta sin dispositivos no debe recordarse")
	}
}

func TestRewarmUnaVezPorMinuto(t *testing.T) {
	var l rewarmLimiter
	g, ahora := types.NewJID("1", types.GroupServer), time.Now()
	if !l.permitir(g, ahora) || l.permitir(g, ahora.Add(time.Second)) || !l.permitir(g, ahora.Add(rewarmPausa)) {
		t.Fatal("límite de recarga incorrecto")
	}
}
