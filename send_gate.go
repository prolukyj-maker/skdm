package whatsmeow

import (
	"context"
	"time"

	waBinary "go.mau.fi/whatsmeow/binary"
)

// SendGate permite que el llamador prepare y persista un mensaje mientras corre
// su pausa de ritmo humano, y que la trama solo se escriba en el socket cuando
// llega NotBefore. El cifrado y el COMMIT ocurren dentro del plazo de la pausa
// en vez de sumarse a ella.
//
// Garantías: la trama nunca sale antes de NotBefore; OnWritten se llama una vez
// que la escritura al socket tuvo éxito (el llamador además debe liberar lo que
// retenga si SendMessage falla antes de llegar ahí). Waited es el tiempo que la
// escritura esperó a NotBefore (0 si la preparación tardó más que la pausa).
type SendGate struct {
	NotBefore time.Time
	OnWritten func()
	Waited    time.Duration
}

type sendGateKey struct{}

// WithSendGate asocia g a los envíos de mensaje hechos con el contexto devuelto.
// Solo afecta a la trama del mensaje, no a usync, prekeys ni recibos.
func WithSendGate(ctx context.Context, g *SendGate) context.Context {
	return context.WithValue(ctx, sendGateKey{}, g)
}

// sendMessageNodeAndGetData escribe la trama del mensaje respetando SendGate.
func (cli *Client) sendMessageNodeAndGetData(ctx context.Context, node waBinary.Node) ([]byte, error) {
	return cli.sendCheckedMessageNode(ctx, node, nil)
}

func (cli *Client) sendCheckedMessageNode(ctx context.Context, node waBinary.Node, check func() error) ([]byte, error) {
	g, _ := ctx.Value(sendGateKey{}).(*SendGate)
	if g != nil && !g.NotBefore.IsZero() {
		if d := time.Until(g.NotBefore); d > 0 {
			t := time.NewTimer(d)
			select {
			case <-t.C:
				g.Waited = d
			case <-ctx.Done():
				t.Stop()
				return nil, ctx.Err()
			}
		}
	}
	data, err := cli.sendCheckedNode(ctx, node, check)
	if err == nil && g != nil && g.OnWritten != nil {
		g.OnWritten()
	}
	return data, err
}
