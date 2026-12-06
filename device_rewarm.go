package whatsmeow

import (
	"context"
	"sync"
	"time"

	"go.mau.fi/whatsmeow/types"
)

const (
	rewarmPausa = time.Minute
	rewarmPlazo = 30 * time.Second
)

// rewarmLimiter admite una recarga por grupo cada rewarmPausa.
type rewarmLimiter struct {
	mu     sync.Mutex
	ultimo map[types.JID]time.Time
}

func (l *rewarmLimiter) permitir(chat types.JID, ahora time.Time) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if t, ok := l.ultimo[chat]; ok && ahora.Sub(t) < rewarmPausa {
		return false
	}
	if l.ultimo == nil {
		l.ultimo = make(map[types.JID]time.Time)
	}
	for k, t := range l.ultimo {
		if ahora.Sub(t) >= rewarmPausa {
			delete(l.ultimo, k)
		}
	}
	l.ultimo[chat] = ahora
	return true
}

// recalentarGrupo vuelve a cargar participantes y dispositivos en segundo plano
// tras un desajuste de phash, para que el siguiente envío no pague el usync.
// El envío vuelve a leer la caché: esta carga nunca sustituye esa lectura.
func (cli *Client) recalentarGrupo(chat types.JID) {
	if !cli.deviceRewarm.permitir(chat, time.Now()) {
		return
	}
	base := cli.BackgroundEventCtx
	if base == nil {
		base = context.Background()
	}
	go func() {
		ctx, cancel := context.WithTimeout(base, rewarmPlazo)
		defer cancel()
		data, err := cli.getCachedGroupData(ctx, chat)
		if err == nil {
			_, err = cli.GetUserDevices(ctx, data.Members)
		}
		if err != nil && cli.Log != nil {
			cli.Log.Debugf("Device rewarm for %s failed: %v", chat, err)
		}
	}()
}
