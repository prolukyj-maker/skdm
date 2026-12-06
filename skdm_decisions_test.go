package whatsmeow

import (
	"fmt"
	"testing"
	"time"

	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
)

func TestSKDMDecisionScopedAdmission(t *testing.T) {
	for _, event := range []string{"other membership", "other retry", "same membership", "global disconnect", "unscoped device", "unscoped identity"} {
		t.Run(event, func(t *testing.T) {
			var o SKDMObserver
			o.SetPolicy(func() string { return "activo" })
			a, b := types.NewJID("a", types.GroupServer), types.NewJID("b", types.GroupServer)
			d := types.JID{User: "42", Server: types.HiddenUserServer, Device: 1}
			sample := skdmFenceSample(&o, a, "a1", 1, d)
			switch event {
			case "other membership":
				o.incident(b, skdmMembership)
			case "other retry":
				o.retryIncident(&events.Receipt{MessageSource: types.MessageSource{Chat: b, Sender: d, IsGroup: true}, Type: types.ReceiptTypeRetry}, true)
			case "same membership":
				o.incident(a, skdmMembership)
			case "global disconnect":
				o.incident(types.EmptyJID, skdmDisconnect)
			case "unscoped device":
				o.deviceChange(types.NewJID("42", types.DefaultUserServer), types.NewJID("42", types.HiddenUserServer), false, true)
			case "unscoped identity":
				o.signalChange(d.SignalAddress().String(), true)
			}
			o.record(a, sample, time.Millisecond, false)
			expected := event == "other membership" || event == "other retry"
			if got := o.groups[a].baseline.evidence != nil; got != expected {
				t.Fatalf("baseline = %v, want %v", got, expected)
			}
			if got := o.GroupStats(a).ScopedAdmissionsSaved; (got == 1) != expected {
				t.Fatalf("scoped metric=%d", got)
			}
			o.observeReceipt(&events.Receipt{MessageSource: types.MessageSource{Chat: a, Sender: d, IsGroup: true}, Type: types.ReceiptTypeRead, MessageIDs: []string{"a1"}})
			next := skdmFenceSample(&o, a, "a2", 2, d)
			if got := o.selectOmissions(a, &next)[d]; got != expected {
				t.Fatalf("omission = %v, want %v", got, expected)
			}
		})
	}
}

func TestSKDMDecisionCancelledUntrackedDoesNotEvict(t *testing.T) {
	var o SKDMObserver
	o.SetPolicy(func() string { return "activo" })
	d := types.JID{User: "42", Server: types.HiddenUserServer, Device: 1}
	first := types.NewJID("first", types.GroupServer)
	o.record(first, skdmFenceSample(&o, first, "initial", 1, d), time.Millisecond, false)
	o.observeReceipt(&events.Receipt{MessageSource: types.MessageSource{Chat: first, Sender: d, IsGroup: true}, Type: types.ReceiptTypeRead, MessageIDs: []string{"initial"}})
	for i := 1; i < skdmGroupLimit; i++ {
		j := types.NewJID(fmt.Sprint(i), types.GroupServer)
		o.record(j, MessageDebugTimings{}, time.Millisecond, false)
	}
	unknown := types.NewJID("cancelled", types.GroupServer)
	o.record(unknown, MessageDebugTimings{skdmNotPrepared: true}, time.Millisecond, true)
	if len(o.groups) != skdmGroupLimit || o.GroupStats(first).ValidDevices != 1 {
		t.Fatal("cancelled queue wait evicted active evidence")
	}
	if _, ok := o.groups[unknown]; ok {
		t.Fatal("cancelled group admitted")
	}
	if o.stats.Failed != 1 {
		t.Fatal("lost global failure metric")
	}
}

func TestSKDMDecisionIncrementalRetryForcesFull(t *testing.T) {
	var o SKDMObserver
	o.SetPolicy(func() string { return "activo" })
	chat := types.NewJID("group", types.GroupServer)
	d := types.JID{User: "42", Server: types.HiddenUserServer, Device: 1}
	full := skdmFenceSample(&o, chat, "full", 1, d)
	o.record(chat, full, time.Millisecond, false)
	o.observeReceipt(&events.Receipt{MessageSource: types.MessageSource{Chat: chat, Sender: d, IsGroup: true}, Type: types.ReceiptTypeRead, MessageIDs: []string{"full"}})
	inc := skdmFenceSample(&o, chat, "inc", 2, d)
	inc.skdmOmitted = o.selectOmissions(chat, &inc)
	if !o.canSkip(chat, &inc) {
		t.Fatal("no evidence")
	}
	inc.SKDSkipped, inc.PeerEncrypted = 1, 0
	o.record(chat, inc, time.Millisecond, false)
	o.observeReceiptFailure(&events.Receipt{MessageSource: types.MessageSource{Chat: chat, Sender: d, IsGroup: true}, Type: types.ReceiptTypeRetry, MessageIDs: []string{"inc"}})
	if o.groups[chat].baseline.evidence != nil || o.GroupStats(chat).Recovering != 1 || o.GroupStats(chat).IncrementalRetries != 1 {
		t.Fatal("incremental retry did not force full recovery")
	}
	o.observeReceipt(&events.Receipt{MessageSource: types.MessageSource{Chat: chat, Sender: d, IsGroup: true}, Type: types.ReceiptTypeRead, MessageIDs: []string{"inc"}})
	next := skdmFenceSample(&o, chat, "repair", 3, d)
	if len(o.selectOmissions(chat, &next)) != 0 {
		t.Fatal("stale receipt reinstated omitted device")
	}
	o.record(chat, next, time.Millisecond, false)
	if o.GroupStats(chat).Recovering != 0 || o.GroupStats(chat).ValidDevices != 0 {
		t.Fatal("full repair must not grant evidence by ACK alone")
	}
}
