package whatsmeow

import (
	"os"
	"runtime"
	"strconv"
	"sync/atomic"
)

// Presupuesto de workers ADICIONALES en todo el proceso. El primer worker
// de cada envío no depende de este cupo, de modo que no hay espera circular
// con los candados de sesión. No es un límite global del cifrado serial.
type peerExtraBudget struct{ used atomic.Int32 }

var globalPeerExtras peerExtraBudget

func peerExtraLimit() int {
	procs := runtime.GOMAXPROCS(0)
	def := min(8, procs/2, max(0, procs-1))
	n, err := strconv.Atoi(os.Getenv("IDKBOT_PEER_EXTRA_WORKERS_GLOBAL"))
	if err != nil || n < 0 {
		return def
	}
	return min(n, 64, max(0, procs-1))
}

// Reserva parcial sin espera. Recalcula el límite para cada tramo y devuelve
// una liberación que el llamador ejecuta exactamente una vez tras el join.
func (b *peerExtraBudget) acquire(workers, limit int) (int, func()) {
	for {
		used := b.used.Load()
		extra := min(max(0, workers-1), max(0, limit-int(used)))
		if extra == 0 {
			return 1, func() {}
		}
		if b.used.CompareAndSwap(used, used+int32(extra)) {
			return extra + 1, func() { b.used.Add(-int32(extra)) }
		}
	}
}

func acquireGlobalPeerWorkers(workers int) (int, func()) {
	return globalPeerExtras.acquire(workers, peerExtraLimit())
}

// PeerExtraWorkersStats informa del cupo adicional compartido por los clientes
// de este proceso. El cifrado secuencial no se cuenta en estas métricas.
func PeerExtraWorkersStats() (used, limit int) {
	return int(globalPeerExtras.used.Load()), peerExtraLimit()
}
