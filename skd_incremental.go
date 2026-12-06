package whatsmeow

import (
	"crypto/sha256"
	"encoding/binary"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	skdMaxGroups    = 32
	skdMaxDevices   = 4096
	skdMinDevices   = 64
	skdMaxPending   = 3
	skdFullEvery    = 32
	skdFullInterval = 2 * time.Minute
)

// off conserva exactamente la ruta anterior. shadow mide sin omitir nada.
// on es experimental: no activar en producción sin comprobar el protocolo real.
func skdMode() string {
	switch strings.ToLower(strings.TrimSpace(os.Getenv("IDKBOT_SKDM_INCREMENTAL"))) {
	case "shadow":
		return "shadow"
	case "on":
		return "on"
	default:
		return "off"
	}
}

// skdConfirmAck (opt-in, solo con IDKBOT_SKDM_INCREMENTAL=on) da la clave de
// grupo por recibida cuando el servidor confirma el envío (ACK con el mismo
// phash), sin esperar recibos de lectura. Si un dispositivo no pudo descifrarla,
// su recibo de reintento invalida el grupo y el siguiente envío redistribuye a
// todos; el reintento individual también incluye la clave.
//
//	IDKBOT_SKDM_CONFIRM=ack
//	IDKBOT_SKDM_FULL_MINUTES  redistribución completa cada N min (30; por defecto 2 sin ack)
//	IDKBOT_SKDM_FULL_SENDS    ... o cada N envíos (500; por defecto 32 sin ack)
func skdConfirmAck() bool {
	return skdMode() == "on" && strings.ToLower(strings.TrimSpace(os.Getenv("IDKBOT_SKDM_CONFIRM"))) == "ack"
}

func skdFullIntervalCfg() time.Duration {
	if !skdConfirmAck() {
		return skdFullInterval
	}
	if n, err := strconv.Atoi(strings.TrimSpace(os.Getenv("IDKBOT_SKDM_FULL_MINUTES"))); err == nil && n >= 1 {
		return time.Duration(min(n, 1440)) * time.Minute
	}
	return 30 * time.Minute
}

func skdFullSendsCfg() int {
	if !skdConfirmAck() {
		return skdFullEvery
	}
	if n, err := strconv.Atoi(strings.TrimSpace(os.Getenv("IDKBOT_SKDM_FULL_SENDS"))); err == nil && n >= 1 {
		return min(n, 5000)
	}
	return 500
}

// Solo una huella de la clave pública y del identificador de generación.
// No guardamos la chain key ni interpretamos manualmente el formato de red.
func skdGeneration(id uint32, signing []byte, sender string) (generation [32]byte, ok bool) {
	if len(signing) != 33 || signing[0] != 5 || sender == "" {
		return generation, false
	}
	h := sha256.New()
	var b [4]byte
	binary.BigEndian.PutUint32(b[:], id)
	h.Write(b[:])
	h.Write(signing)
	h.Write([]byte(sender))
	copy(generation[:], h.Sum(nil))
	return generation, true
}

type skdGroup[D comparable] struct {
	generation         [32]byte
	iteration          uint32
	members, confirmed map[D]struct{}
	pending            map[string]skdPending[D]
	full, used         time.Time
	sends              int
}
type skdPending[D comparable] struct {
	devices map[D]struct{}
	at      time.Time
}
type skdTicket[D comparable] struct {
	chat  D
	group *skdGroup[D]
	epoch uint64
	id    string
}
type skdTracker[D comparable] struct {
	mu     sync.Mutex
	epoch  uint64
	groups map[D]*skdGroup[D]
}

func (s *skdTracker[D]) snapshot() uint64 { s.mu.Lock(); defer s.mu.Unlock(); return s.epoch }
func (s *skdTracker[D]) invalidate(chat D) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.epoch++
	delete(s.groups, chat)
}
func (s *skdTracker[D]) valid(t *skdTicket[D]) bool {
	if t == nil {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.epoch == t.epoch && s.groups[t.chat] == t.group
}
func (s *skdTracker[D]) reset() { s.mu.Lock(); defer s.mu.Unlock(); s.epoch++; s.groups = nil }

// Solo se considera candidato un dispositivo exacto que confirmó una distribución
// anterior de esta generación. Se reinicia ante cambios de miembros o iteración.
func (s *skdTracker[D]) plan(chat D, id string, epoch uint64, gen [32]byte, iteration uint32, devices []D, now time.Time, active bool) (selected []D, candidates int, ticket *skdTicket[D]) {
	s.mu.Lock()
	defer s.mu.Unlock()
	interval, fullSends, ackMode := skdFullIntervalCfg(), skdFullSendsCfg(), skdConfirmAck()
	if epoch != s.epoch {
		return devices, 0, nil
	}
	if len(devices) < skdMinDevices || len(devices) > skdMaxDevices {
		delete(s.groups, chat)
		return devices, 0, nil
	}
	members := make(map[D]struct{}, len(devices))
	for _, d := range devices {
		if _, ok := members[d]; ok {
			delete(s.groups, chat)
			return devices, 0, nil
		}
		members[d] = struct{}{}
	}
	g := s.groups[chat]
	same := g != nil && len(g.members) == len(devices)
	if same {
		for _, d := range devices {
			if _, ok := g.members[d]; !ok {
				same = false
				break
			}
		}
	}
	if !same || g.generation != gen || iteration <= g.iteration || iteration-g.iteration > skdFullEvery || now.Sub(g.full) >= interval || g.sends >= fullSends {
		if s.groups == nil {
			s.groups = make(map[D]*skdGroup[D])
		}
		if g == nil && len(s.groups) >= skdMaxGroups {
			var oldest D
			var at time.Time
			for k, v := range s.groups {
				if at.IsZero() || v.used.Before(at) {
					oldest, at = k, v.used
				}
			}
			delete(s.groups, oldest)
		}
		g = &skdGroup[D]{generation: gen, members: members, confirmed: make(map[D]struct{}), pending: make(map[string]skdPending[D]), full: now}
		s.groups[chat] = g
	}
	g.iteration = iteration
	g.used = now
	g.sends++
	for k, p := range g.pending {
		if now.Sub(p.at) >= interval {
			delete(g.pending, k)
		}
	}
	for _, d := range devices {
		if _, ok := g.confirmed[d]; ok {
			candidates++
		}
	}
	selected = devices
	// Mantener al menos una distribución individual hasta validar mensajes sin
	// nodos de participantes con el servidor real.
	if active && candidates > 0 && (candidates < len(devices) || ackMode) {
		selected = make([]D, 0, len(devices)-candidates)
		for _, d := range devices {
			if _, ok := g.confirmed[d]; !ok {
				selected = append(selected, d)
			}
		}
	}
	return selected, candidates, &skdTicket[D]{chat: chat, group: g, epoch: epoch, id: id}
}

// Solo el ACK exitoso permite empezar a esperar recibos. Un ACK por sí solo
// nunca confirma un dispositivo. Los recibos que llegan antes se ignoran.
func (s *skdTracker[D]) ack(t *skdTicket[D], sent []D, now time.Time) {
	if t == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	g := s.groups[t.chat]
	if g != t.group || s.epoch != t.epoch {
		return
	}
	// ID reutilizado: no atribuir recibos ambiguos.
	if _, ok := g.pending[t.id]; ok {
		delete(s.groups, t.chat)
		s.epoch++
		return
	}
	p := skdPending[D]{devices: make(map[D]struct{}), at: now}
	for _, d := range sent {
		if _, ok := g.members[d]; ok {
			if _, known := g.confirmed[d]; !known {
				p.devices[d] = struct{}{}
			}
		}
	}
	if len(p.devices) == 0 {
		return
	}
	if len(g.pending) >= skdMaxPending {
		var oldest string
		var at time.Time
		for k, v := range g.pending {
			if at.IsZero() || v.at.Before(at) {
				oldest, at = k, v.at
			}
		}
		delete(g.pending, oldest)
	}
	g.pending[t.id] = p
}
func (s *skdTracker[D]) read(chat, device D, ids []string, now time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	g := s.groups[chat]
	interval := skdFullIntervalCfg()
	if g == nil || now.Sub(g.full) >= interval {
		return
	}
	for _, id := range ids {
		p, ok := g.pending[id]
		if !ok || now.Sub(p.at) >= interval {
			continue
		}
		if _, ok = p.devices[device]; ok {
			g.confirmed[device] = struct{}{}
			delete(p.devices, device)
			if len(p.devices) == 0 {
				delete(g.pending, id)
			}
		}
	}
}

// ackConfirmed es la variante de ack para skdConfirmAck: tras el ACK exitoso,
// los dispositivos cuyo nodo se envió cuentan como confirmados para esta
// generación. Un ticket invalidado o de otra época no confirma nada.
func (s *skdTracker[D]) ackConfirmed(t *skdTicket[D], sent []D) {
	if t == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	g := s.groups[t.chat]
	if g != t.group || s.epoch != t.epoch {
		return
	}
	for _, d := range sent {
		if _, ok := g.members[d]; ok {
			g.confirmed[d] = struct{}{}
		}
	}
}

// IDKBOT_SKDM_CONFIRM=ack: SKDM V2 confía en el ACK del servidor (sin recibos).
func skdmAckEvidence() bool {
	return strings.EqualFold(strings.TrimSpace(os.Getenv("IDKBOT_SKDM_CONFIRM")), "ack")
}

func skdmWindow() time.Duration {
	if skdmAckEvidence() {
		return 30 * time.Minute
	}
	return skdFullInterval
}

// SKDMAckMode informa al panel si el modo ACK está activo en este proceso.
func SKDMAckMode() bool { return skdmAckEvidence() }
