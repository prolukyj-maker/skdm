package whatsmeow

import (
	"context"
	"os"
	"strings"
	"sync"
)

// sendPriorityLock mantiene un solo cifrado/envío activo. Da preferencia
// a revocaciones de mensajes existentes incluso dentro del mismo chat.
// Revocaciones > mensajes normales > reacciones. FIFO dentro de cada clase.
// Después de ocho turnos prioritarios concede uno al envío más antiguo.
type sendPriorityLock struct {
	mu         sync.Mutex
	active     bool
	queue      []*sendWaiter
	streak     int
	pendingACK map[string]struct{}
}
type sendWaiter struct {
	chat    string
	class   sendClass
	ready   chan struct{}
	waitACK bool
}

// WithBackgroundSend lowers only the queue priority of optional automatic
// messages. It never bypasses encryption, pacing or urgent revocations.
type backgroundSendKey struct{}

func WithBackgroundSend(ctx context.Context) context.Context {
	return context.WithValue(ctx, backgroundSendKey{}, true)
}
func isBackgroundSend(ctx context.Context) bool {
	v, _ := ctx.Value(backgroundSendKey{}).(bool)
	return v
}

type sendClass uint8

const (
	sendReaction sendClass = iota
	sendNormal
	sendUrgent
)

// Conserva la interfaz usada por sendfb y las pruebas existentes.
func (l *sendPriorityLock) acquire(ctx context.Context, chat string, priority bool) error {
	class := sendNormal
	if priority {
		class = sendUrgent
	}
	return l.acquireClass(ctx, chat, class)
}

func (l *sendPriorityLock) acquireClass(ctx context.Context, chat string, class sendClass) error {
	return l.acquireEligible(ctx, chat, class, false)
}

// Only ordinary SendMessage calls that release at the socket use this gate.
// Retry and selective sends retain their existing turn semantics.
const maxPendingSendACK = 8

func (l *sendPriorityLock) eligible(chat string, waitACK bool) bool {
	if !waitACK {
		return true
	}
	_, pending := l.pendingACK[chat]
	return !pending && len(l.pendingACK) < maxPendingSendACK
}

func (l *sendPriorityLock) acquireEligible(ctx context.Context, chat string, class sendClass, waitACK bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	l.mu.Lock()
	if !l.active && len(l.queue) == 0 && l.eligible(chat, waitACK) {
		l.active = true
		l.mu.Unlock()
		return nil
	}
	w := &sendWaiter{chat: chat, class: class, ready: make(chan struct{}), waitACK: waitACK}
	l.queue = append(l.queue, w)
	l.dispatchLocked()
	l.mu.Unlock()
	select {
	case <-w.ready:
		if err := ctx.Err(); err != nil {
			l.release()
			return err
		}
		return nil
	case <-ctx.Done():
		l.mu.Lock()
		for i, v := range l.queue {
			if v == w {
				l.remove(i)
				l.dispatchLocked()
				l.mu.Unlock()
				return ctx.Err()
			}
		}
		// Si release ya concedió el turno, somos responsables de liberarlo.
		l.mu.Unlock()
		l.release()
		return ctx.Err()
	}
}
func (l *sendPriorityLock) remove(i int) *sendWaiter {
	w := l.queue[i]
	copy(l.queue[i:], l.queue[i+1:])
	l.queue[len(l.queue)-1] = nil
	l.queue = l.queue[:len(l.queue)-1]
	return w
}
func (l *sendPriorityLock) release() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.active = false
	l.dispatchLocked()
}

// dispatchLocked selects the oldest eligible waiter in the highest eligible
// class, with the original fairness policy. Blocked chats never own the turn.
func (l *sendPriorityLock) dispatchLocked() {
	if l.active {
		return
	}
	if len(l.queue) == 0 {
		l.streak = 0
		return
	}
	i := -1
	for j, w := range l.queue {
		if !l.eligible(w.chat, w.waitACK) {
			continue
		}
		if i < 0 || (l.streak < 8 && w.class > l.queue[i].class) {
			i = j
		}
		if l.streak >= 8 || l.queue[i].class == sendUrgent {
			break
		}
	}
	if i < 0 {
		return
	}
	w := l.remove(i)
	l.active = true
	if w.class != sendReaction && l.streak < 8 {
		l.streak++
	} else {
		l.streak = 0
	}
	close(w.ready)
}

// releaseAwaitACK atomically releases the turn and marks this chat pending.
// The caller must own a turn obtained with waitACK=true, and must finish the
// returned callback after ACK processing (including invalidation) or failure.
func (l *sendPriorityLock) releaseAwaitACK(chat string) func() {
	l.mu.Lock()
	if l.pendingACK == nil {
		l.pendingACK = make(map[string]struct{})
	}
	l.pendingACK[chat] = struct{}{}
	l.active = false
	l.dispatchLocked()
	l.mu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			l.mu.Lock()
			delete(l.pendingACK, chat)
			l.dispatchLocked()
			l.mu.Unlock()
		})
	}
}

// releaseTurnAtSocket decide si SendMessage suelta el turno de envío en cuanto
// la trama quedó escrita en el socket, en vez de esperar el ACK del servidor.
// Activo por defecto; IDKBOT_SEND_RELEASE_AT_SOCKET=0|off|false|no lo desactiva
// y restaura el comportamiento anterior (turno retenido hasta el ACK).
var releaseTurnAtSocket = sync.OnceValue(func() bool {
	switch strings.ToLower(strings.TrimSpace(os.Getenv("IDKBOT_SEND_RELEASE_AT_SOCKET"))) {
	case "0", "off", "false", "no":
		return false
	}
	return true
})
