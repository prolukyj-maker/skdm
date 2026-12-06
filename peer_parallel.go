package whatsmeow

import (
	"context"
	"os"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
)

const minParallelPeerRun = 16

// El objetivo automático crece con el fan-out. El presupuesto global concede
// únicamente los cupos libres; las barreras de sesiones siguen intactas.
func peerEncryptionWorkers(group bool, count int) int {
	if !group || count < 64 {
		return 1
	}
	raw := os.Getenv("IDKBOT_PEER_CIPHER_WORKERS")
	if raw == "" || raw == "auto" {
		target := 2
		if count >= 512 {
			target = 8
		} else if count >= 128 {
			target = 4
		}
		return min(target, runtime.GOMAXPROCS(0))
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n < 2 {
		return 1
	}
	return min(n, 8, runtime.GOMAXPROCS(0))
}

// Una dirección Signal repetida debe quedarse en el camino serial, incluso
// cuando los JID de transporte (PN/LID) sean diferentes. Las sesiones nuevas
// o no confirmadas tampoco se procesan en paralelo.
func peerParallelEligibility(addresses []string, established []bool) []bool {
	counts := make(map[string]int, len(addresses))
	for _, address := range addresses {
		if address != "" {
			counts[address]++
		}
	}
	eligible := make([]bool, len(addresses))
	for i, address := range addresses {
		eligible[i] = address != "" && counts[address] == 1 && established[i]
	}
	return eligible
}

// Conserva barreras seriales para prekeys y sesiones compartidas. Los resultados
// se guardan por índice en el llamador, nunca por orden de finalización.
// No retorna hasta que todos los trabajadores hayan salido, incluso al cancelar.
func runPeerEncryption(ctx context.Context, eligible []bool, workers int, run func(int) error) (parallel, peak int, err error) {
	return runPeerEncryptionWithBudget(ctx, eligible, workers, nil, run)
}

// Los tramos acotados devuelven periódicamente los cupos globales, sin cambiar
// las barreras de las sesiones compartidas ni el orden de los resultados.
func runPeerEncryptionWithBudget(ctx context.Context, eligible []bool, workers int, acquire func(int) (int, func()), run func(int) error) (parallel, peak int, err error) {
	peak = 1
	for i := 0; i < len(eligible); {
		if err = ctx.Err(); err != nil {
			return
		}
		end := i + 1
		if workers > 1 && eligible[i] {
			for end < len(eligible) && eligible[end] {
				end++
			}
		}
		if workers <= 1 || end-i < minParallelPeerRun {
			for ; i < end; i++ {
				if err = ctx.Err(); err != nil {
					return
				}
				if err = run(i); err != nil {
					return
				}
			}
			continue
		}
		for i < end {
			if err = ctx.Err(); err != nil {
				return
			}
			stop := end
			if acquire != nil {
				stop = min(end, i+128)
			}
			n := min(workers, stop-i)
			release := func() {}
			if acquire != nil {
				n, release = acquire(n)
			}
			if n > 1 {
				parallel += stop - i
				peak = max(peak, n)
			}
			err = func() error {
				defer release()
				if n > 1 {
					return runPeerRange(ctx, i, stop, n, run)
				}
				for j := i; j < stop; j++ {
					if e := ctx.Err(); e != nil {
						return e
					}
					if e := run(j); e != nil {
						return e
					}
				}
				return ctx.Err()
			}()
			if err != nil {
				return
			}
			i = stop
		}
	}
	err = ctx.Err()
	return
}

func runPeerRange(ctx context.Context, start, end, workers int, run func(int) error) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var next atomic.Int64
	next.Store(int64(start))
	var wg sync.WaitGroup
	var once sync.Once
	var firstErr error
	work := func() {
		for ctx.Err() == nil {
			i := int(next.Add(1) - 1)
			if i >= end {
				return
			}
			if err := run(i); err != nil {
				once.Do(func() { firstErr = err; cancel() })
				return
			}
		}
	}
	for w := 1; w < workers; w++ {
		wg.Go(work)
	}
	work()
	wg.Wait()
	if firstErr != nil {
		return firstErr
	}
	return ctx.Err()
}

// Un búfer privado por cifrado evita escribir en la capacidad sobrante de un
// plaintext compartido. El nibble aleatorio y el formato de padding no cambian.
func paddedPeerPlaintext(plaintext []byte, randomByte byte) []byte {
	pad := randomByte & 0xf
	if pad == 0 {
		pad = 0xf
	}
	out := make([]byte, len(plaintext)+int(pad))
	copy(out, plaintext)
	for i := len(plaintext); i < len(out); i++ {
		out[i] = pad
	}
	return out
}

// runSessionRecordWork shares the existing budget with peer encryption. The
// caller has exclusive ownership of each record, and performs all SQL after
// the workers have joined. This never parallelizes prekey processing.
func runSessionRecordWork(ctx context.Context, count, workers int, work func(int)) error {
	for start := 0; start < count; {
		if err := ctx.Err(); err != nil {
			return err
		}
		end := min(start+128, count)
		n, release := acquireGlobalPeerWorkers(min(workers, end-start))
		err := func() error {
			defer release()
			if n < 2 || end-start < 16 {
				for i := start; i < end; i++ {
					if err := ctx.Err(); err != nil {
						return err
					}
					work(i)
				}
				return ctx.Err()
			}
			return runPeerRange(ctx, start, end, n, func(i int) error { work(i); return nil })
		}()
		if err != nil {
			return err
		}
		start = end
	}
	return ctx.Err()
}
