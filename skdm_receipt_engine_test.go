package whatsmeow

import (
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"testing"
	"time"
)

func TestSKDMGroupedExactChild(t *testing.T) {
	for _, tc := range []struct {
		device        uint16
		parent, child string
		want          bool
	}{
		{2, "read", "read", true}, {2, "", "played", true}, {0, "read", "read", false}, {2, "read", "", false}, {2, "read", "delivery", false}, {2, "played", "read", false}, {2, "retry", "read", false},
	} {
		if got := groupedReceiptExact(tc.device, tc.parent, tc.child); got != tc.want {
			t.Fatalf("%+v: %v", tc, got)
		}
	}
}

func TestSKDMGroupedExactEvidence(t *testing.T) {
	var o SKDMObserver
	o.SetPolicy(func() string { return "activo" })
	chat := types.NewJID("a", types.GroupServer)
	peer := types.JID{User: "100", Server: types.HiddenUserServer, Device: 2}
	other := types.JID{User: "100", Server: types.HiddenUserServer, Device: 3}
	now := time.Now()
	o.record(chat, MessageDebugTimings{SKDMode: "activo", skdmStarted: now, SocketWrittenAt: now, skdmACK: now, skdmDevices: []types.JID{peer, other}, skdmCount: 2, PeerEncrypted: 2, skdmEligible: true, skdmID: "first", skdmEpoch: o.epoch, skdmAdmissions: o.admissions}, 1, false)
	r := events.Receipt{MessageSource: types.MessageSource{Chat: chat, IsGroup: true, Sender: peer}, Type: types.ReceiptTypeRead, MessageIDs: []string{"first"}}
	o.receiptResultScoped(&r, true, false, false)
	o.receiptResultScoped(&r, true, true, true)
	r.MessageIDs = []string{"unknown"}
	o.receiptResultScoped(&r, true, false, true)
	if s := o.GroupStats(chat); s.ValidDevices != 0 || s.GroupedExact != 2 || s.GroupedAccepted != 0 {
		t.Fatal(s)
	}
	r.MessageIDs = []string{"first"}
	o.receiptResultScoped(&r, true, false, true)
	if s := o.GroupStats(chat); s.ValidDevices != 1 || s.GroupedAccepted != 1 {
		t.Fatal(s)
	}
	if o.groups[chat].baseline.evidence.devices[other] {
		t.Fatal("sibling acquired evidence")
	}
	o.incident(chat, skdmWelcome)
	o.receiptResultScoped(&r, true, false, true)
	if s := o.GroupStats(chat); s.ValidDevices != 0 || s.GroupedAccepted != 1 {
		t.Fatal(s)
	}
}

func TestSKDMTopologyCountersAdd(t *testing.T) {
	var a, b SKDMStats
	b.TopologyBlocks[4] = 1
	b.TopologyBlocks[8] = 2
	b.GroupedExact = 3
	b.GroupedAccepted = 1
	a.Add(b)
	a.Add(b)
	if a.TopologyBlocks[4] != 2 || a.TopologyBlocks[8] != 4 || a.GroupedExact != 6 || a.GroupedAccepted != 2 {
		t.Fatal(a)
	}
}
