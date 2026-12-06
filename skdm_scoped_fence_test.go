package whatsmeow

import (
	"testing"
	"time"

	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
)

func skdmFenceSample(o *SKDMObserver, chat types.JID, id string, iteration uint32, device types.JID) MessageDebugTimings {
	t := MessageDebugTimings{SKDMode: "activo", skdmStarted: time.Now().Add(-time.Second), skdmID: id, skdmEligible: true, skdmCount: 1, PeerEncrypted: 1, skdmDevices: []types.JID{device}, skdmIteration: iteration}
	o.prepare(chat, &t)
	t.SocketWrittenAt = time.Now()
	t.skdmACK = time.Now()
	return t
}

func TestSKDMScopedFenceUnrelatedEviction(t *testing.T) {
	var o SKDMObserver
	o.SetPolicy(func() string { return "activo" })
	a, b := types.NewJID("a", types.GroupServer), types.NewJID("b", types.GroupServer)
	d := types.JID{User: "42", Server: types.HiddenUserServer, Device: 1}
	first := skdmFenceSample(&o, a, "a1", 1, d)
	o.record(a, first, time.Millisecond, false)
	o.observeReceipt(&events.Receipt{MessageSource: types.MessageSource{Chat: a, Sender: d, IsGroup: true}, Type: types.ReceiptTypeRead, MessageIDs: []string{"a1"}})
	pending := skdmFenceSample(&o, a, "a2", 2, d)
	pending.skdmOmitted = o.selectOmissions(a, &pending)
	if !o.canSkip(a, &pending) {
		t.Fatal("no initial evidence")
	}
	o.mu.Lock()
	o.drop(b)
	o.mu.Unlock()
	if !o.canSkip(a, &pending) {
		t.Fatal("unrelated eviction invalidated the active chat")
	}
	pending.SKDSkipped, pending.PeerEncrypted = 1, 0
	o.record(a, pending, time.Millisecond, false)
	if o.GroupStats(a).Incremental != 1 || o.GroupStats(a).ValidDevices != 1 || len(o.inFlight) != 0 {
		t.Fatal("incremental evidence lost or ticket leaked")
	}
}

func TestSKDMScopedFenceInvalidatedBeforeACK(t *testing.T) {
	for _, reason := range []string{"local", "global", "evict", "bad_ack"} {
		t.Run(reason, func(t *testing.T) {
			var o SKDMObserver
			o.SetPolicy(func() string { return "activo" })
			chat := types.NewJID("a", types.GroupServer)
			d := types.JID{User: "42", Server: types.HiddenUserServer, Device: 1}
			sample := skdmFenceSample(&o, chat, "a1", 1, d)
			switch reason {
			case "local":
				o.incident(chat, skdmMembership)
			case "global":
				o.incident(types.EmptyJID, skdmDisconnect)
			case "evict":
				o.mu.Lock()
				o.drop(chat)
				o.mu.Unlock()
			case "bad_ack":
				sample.skdmBadACK = true
			}
			o.record(chat, sample, time.Millisecond, false)
			if o.groups[chat].baseline.evidence != nil || len(o.inFlight) != 0 {
				t.Fatal("stale ACK recreated evidence or ticket leaked")
			}
		})
	}
}

func TestSKDMQueuedRecoveryAndCancelledWait(t *testing.T) {
	var o SKDMObserver
	o.SetPolicy(func() string { return "activo" })
	chat := types.NewJID("a", types.GroupServer)
	d := types.JID{User: "42", Server: types.HiddenUserServer, Device: 1}
	o.incident(chat, skdmWelcome)
	sample := skdmFenceSample(&o, chat, "repair", 1, d)
	o.record(chat, sample, time.Millisecond, false)
	o.observeReceipt(&events.Receipt{MessageSource: types.MessageSource{Chat: chat, Sender: d, IsGroup: true}, Type: types.ReceiptTypeRead, MessageIDs: []string{"repair"}})
	before := o.GroupStats(chat)
	if before.Recovering != 0 || before.AfterWelcome != 1 || before.ValidDevices != 1 {
		t.Fatal(before)
	}
	// A command cancelled before it owns the send turn did not advance a ratchet.
	o.record(chat, MessageDebugTimings{SKDMode: "activo", skdmNotPrepared: true}, time.Millisecond, true)
	after := o.GroupStats(chat)
	if after.ValidDevices != 1 || after.Recovering != 0 || after.Failed != 1 {
		t.Fatal(after)
	}
}
