package whatsmeow

import (
	"testing"
	"time"
)

func TestSKDAckConfirmaYOmite(t *testing.T) {
	t.Setenv("IDKBOT_SKDM_INCREMENTAL", "on")
	t.Setenv("IDKBOT_SKDM_CONFIRM", "ack")
	var tr skdTracker[int]
	devs := skdTestDevices(100)
	now := time.Now()
	gen := [32]byte{1}
	sel, cand, tk := tr.plan(1, "a", tr.snapshot(), gen, 1, devs, now, true)
	if len(sel) != 100 || cand != 0 || tk == nil {
		t.Fatalf("primer envío debe ser completo: %d %d", len(sel), cand)
	}
	tr.ackConfirmed(tk, devs)
	sel, cand, tk = tr.plan(1, "b", tr.snapshot(), gen, 2, devs, now.Add(5*time.Second), true)
	if cand != 100 || len(sel) != 0 {
		t.Fatalf("segundo envío debe omitir a todos: sel=%d cand=%d", len(sel), cand)
	}
	tr.ackConfirmed(tk, sel)
}

func TestSKDAckNoConfirmaConTicketInvalido(t *testing.T) {
	t.Setenv("IDKBOT_SKDM_INCREMENTAL", "on")
	t.Setenv("IDKBOT_SKDM_CONFIRM", "ack")
	var tr skdTracker[int]
	devs := skdTestDevices(100)
	now := time.Now()
	gen := [32]byte{1}
	_, _, tk := tr.plan(1, "a", tr.snapshot(), gen, 1, devs, now, true)
	tr.invalidate(1)
	tr.ackConfirmed(tk, devs)
	sel, cand, _ := tr.plan(1, "b", tr.snapshot(), gen, 2, devs, now.Add(time.Second), true)
	if cand != 0 || len(sel) != 100 {
		t.Fatalf("tras invalidar debe redistribuir a todos: sel=%d cand=%d", len(sel), cand)
	}
}

func TestSKDAckCambioDeMiembrosRedistribuye(t *testing.T) {
	t.Setenv("IDKBOT_SKDM_INCREMENTAL", "on")
	t.Setenv("IDKBOT_SKDM_CONFIRM", "ack")
	var tr skdTracker[int]
	devs := skdTestDevices(100)
	now := time.Now()
	gen := [32]byte{1}
	_, _, tk := tr.plan(1, "a", tr.snapshot(), gen, 1, devs, now, true)
	tr.ackConfirmed(tk, devs)
	nuevos := append(skdTestDevices(100), 101)
	sel, cand, _ := tr.plan(1, "b", tr.snapshot(), gen, 2, nuevos, now.Add(time.Second), true)
	if cand != 0 || len(sel) != 101 {
		t.Fatalf("un miembro nuevo debe forzar distribución completa: sel=%d cand=%d", len(sel), cand)
	}
}

func TestSKDAckIntervaloYEnvios(t *testing.T) {
	t.Setenv("IDKBOT_SKDM_INCREMENTAL", "on")
	t.Setenv("IDKBOT_SKDM_CONFIRM", "ack")
	if skdFullIntervalCfg() != 30*time.Minute || skdFullSendsCfg() != 500 {
		t.Fatal("valores por defecto de ack")
	}
	t.Setenv("IDKBOT_SKDM_FULL_MINUTES", "10")
	t.Setenv("IDKBOT_SKDM_FULL_SENDS", "50")
	if skdFullIntervalCfg() != 10*time.Minute || skdFullSendsCfg() != 50 {
		t.Fatal("variables de entorno ignoradas")
	}
	var tr skdTracker[int]
	devs := skdTestDevices(100)
	now := time.Now()
	gen := [32]byte{1}
	_, _, tk := tr.plan(1, "a", tr.snapshot(), gen, 1, devs, now, true)
	tr.ackConfirmed(tk, devs)
	sel, cand, _ := tr.plan(1, "b", tr.snapshot(), gen, 2, devs, now.Add(11*time.Minute), true)
	if cand != 0 || len(sel) != 100 {
		t.Fatalf("pasado el intervalo debe redistribuir: sel=%d cand=%d", len(sel), cand)
	}
}

func TestSKDSinAckLoConservadorSigueIgual(t *testing.T) {
	t.Setenv("IDKBOT_SKDM_INCREMENTAL", "on")
	t.Setenv("IDKBOT_SKDM_CONFIRM", "")
	if skdConfirmAck() || skdFullIntervalCfg() != skdFullInterval || skdFullSendsCfg() != skdFullEvery {
		t.Fatal("sin la variable no debe cambiar nada")
	}
	t.Setenv("IDKBOT_SKDM_INCREMENTAL", "off")
	t.Setenv("IDKBOT_SKDM_CONFIRM", "ack")
	if skdConfirmAck() {
		t.Fatal("ack solo aplica con INCREMENTAL=on")
	}
}
