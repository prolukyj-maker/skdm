package whatsmeow

import (
	"context"
	"errors"
	"testing"
	"time"

	waBinary "go.mau.fi/whatsmeow/binary"
)

func TestSendGateEsperaNotBeforeYNoLlamaOnWrittenSiFalla(t *testing.T) {
	cli := &Client{} // sin socket: la escritura falla con ErrNotConnected
	llamado := false
	g := &SendGate{NotBefore: time.Now().Add(60 * time.Millisecond), OnWritten: func() { llamado = true }}
	ini := time.Now()
	_, err := cli.sendMessageNodeAndGetData(WithSendGate(t.Context(), g), waBinary.Node{Tag: "message"})
	if !errors.Is(err, ErrNotConnected) {
		t.Fatalf("esperaba ErrNotConnected, obtuve %v", err)
	}
	if time.Since(ini) < 55*time.Millisecond || g.Waited <= 0 {
		t.Fatalf("no esperó NotBefore (%v, waited=%v)", time.Since(ini), g.Waited)
	}
	if llamado {
		t.Fatal("OnWritten no debe llamarse si la escritura falla")
	}
}

func TestSendGateCancelaEspera(t *testing.T) {
	cli := &Client{}
	ctx, cancel := context.WithCancel(t.Context())
	g := &SendGate{NotBefore: time.Now().Add(time.Hour)}
	go func() { time.Sleep(20 * time.Millisecond); cancel() }()
	if _, err := cli.sendMessageNodeAndGetData(WithSendGate(ctx, g), waBinary.Node{Tag: "message"}); !errors.Is(err, context.Canceled) {
		t.Fatalf("esperaba context.Canceled, obtuve %v", err)
	}
}

func TestSendGateAusenteNoEspera(t *testing.T) {
	cli := &Client{}
	ini := time.Now()
	if _, err := cli.sendMessageNodeAndGetData(t.Context(), waBinary.Node{Tag: "message"}); !errors.Is(err, ErrNotConnected) {
		t.Fatal(err)
	}
	if time.Since(ini) > 50*time.Millisecond {
		t.Fatal("sin puerta no debe esperar")
	}
}
