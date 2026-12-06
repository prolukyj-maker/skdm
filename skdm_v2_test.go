package whatsmeow

import (
	"context"
	"fmt"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"go.mau.fi/whatsmeow/util/idkcache"
	"sync"
	"testing"
	"time"
)

func TestSKDMObservation(t *testing.T) {
	j := types.NewJID("1", types.GroupServer)
	for _, mode := range []string{"activo", "shadow"} {
		var o, other SKDMObserver
		o.SetPolicy(func() string { return mode })
		sample := MessageDebugTimings{PeerDevices: 2, PeerEncrypted: 2, skdmTopology: "a"}
		send := func() { sample.skdmIteration++; o.record(j, sample, time.Millisecond, false) }
		send()
		send()
		sample.skdmGeneration[0]++
		send()
		sample.skdmTopology = "b"
		send()
		s, n, _ := o.Snapshot(j)
		if s.Repeated != 2 || s.Complete != 4 || n != 4 || s.Percentile(95) != 1024*time.Microsecond {
			t.Fatal(s, n)
		}
		for _, r := range []int{skdmSelective, skdmMembership, skdmRetry, skdmDevice, skdmIdentity, skdmDisconnect} {
			o.incident(j, r)
			send()
		}
		sample.PeerErrors = 1
		send()
		o.record(j, sample, time.Second, true)
		s, _, rec := o.Snapshot(j)
		if !rec || s.Repeated != 2 || s.Partial != 1 || s.Failed != 1 {
			t.Fatal(s)
		}
		if s, _, _ := other.Snapshot(j); s.Attempts != 0 {
			t.Fatal("shared observer")
		}
		o.Reset()
		if s, _, rec := o.Snapshot(j); !rec || s.Attempts != 0 {
			t.Fatal("reset cleared recovery")
		}
	}
}
func TestSKDMBounds(t *testing.T) {
	var o SKDMObserver
	for i := range skdmGroupLimit + 20 {
		o.record(types.NewJID(fmt.Sprint(i), types.GroupServer), MessageDebugTimings{}, 1, false)
	}
	if len(o.groups) != skdmGroupLimit {
		t.Fatal(len(o.groups))
	}
	for k, g := range o.groups {
		g.seen = time.Now().Add(-skdmTTL)
		o.groups[k] = g
	}
	if s, _, _ := o.Snapshot(types.EmptyJID); s.Groups != 0 {
		t.Fatal("expired")
	}
}
func TestSKDMSelectiveLock(t *testing.T) {
	var c Client
	j := types.NewJID("1", types.GroupServer)
	c.SKDM.SetPolicy(func() string { return "activo" })
	release, err := c.BeginSelectiveSend(t.Context(), j)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Millisecond)
	defer cancel()
	if err = c.messageSendLock.acquire(ctx, j.String(), false); err == nil {
		t.Fatal("overlap")
	}
	release()
	if _, _, rec := c.SKDM.Snapshot(j); !rec {
		t.Fatal("missing invalidation")
	}
}
func TestSKDMConcurrent(t *testing.T) {
	var c Client
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Go(func() {
			j := types.NewJID(fmt.Sprint(i), types.GroupServer)
			for range 30 {
				c.SKDM.SetPolicy(func() string { return "off" })
				c.SKDM.record(j, MessageDebugTimings{}, 1, false)
				c.SKDM.Reset()
				c.SKDM.Snapshot(j)
			}
		})
	}
	wg.Wait()
}
func BenchmarkSKDMObserver(b *testing.B) {
	for _, mode := range []string{"off", "shadow", "activo"} {
		b.Run(mode, func(b *testing.B) {
			var o SKDMObserver
			o.SetPolicy(func() string { return mode })
			j := types.NewJID("1", types.GroupServer)
			b.ReportAllocs()
			for b.Loop() {
				if o.Mode() != "off" {
					o.record(j, MessageDebugTimings{PeerDevices: 2000}, time.Millisecond, false)
				}
			}
		})
	}
}

func TestSKDMSelectiveRecoveryMetrics(t *testing.T) {
	var o SKDMObserver
	o.SetPolicy(func() string { return "shadow" })
	chat := types.NewJID("group", types.GroupServer)
	o.incident(chat, skdmWelcome)
	start := time.Now()
	sample := MessageDebugTimings{skdmStarted: start, SocketWrittenAt: start.Add(time.Millisecond), skdmEligible: true, skdmCount: 1, PeerEncrypted: 1}
	sample.PeerSessionSQL.Measured = true
	sample.PeerSessionSQL.PayloadBytes = 512
	o.record(chat, sample, time.Second, true)
	s, _, _ := o.Snapshot(chat)
	if s.SocketSamples != 1 || s.AckSamples != 0 || s.AfterWelcome != 0 || s.SQLPayloadBytes != 0 {
		t.Fatal(s)
	}
	sample.skdmStarted = time.Now()
	sample.SocketWrittenAt = sample.skdmStarted.Add(time.Millisecond)
	sample.skdmACK = sample.skdmStarted.Add(time.Second)
	sample.PeerSessionSQL.Commits = 1
	o.record(chat, sample, time.Second, false)
	o.record(chat, sample, time.Second, false)
	s, _, _ = o.Snapshot(chat)
	if s.ToACK != 2*time.Second || s.ToSocket != 3*time.Millisecond || s.AfterWelcome != 1 || s.SQLPayloadBytes != 1024 || s.SQLSamples != 2 {
		t.Fatal(s)
	}
}

func TestSKDMShadowNeedsConsecutiveObservations(t *testing.T) {
	chat := types.NewJID("group", types.GroupServer)
	var o SKDMObserver
	sample := MessageDebugTimings{PeerEncrypted: 2, skdmTopology: "stable"}
	for _, i := range []uint32{1, 4, 5} {
		sample.skdmIteration = i
		o.record(chat, sample, time.Millisecond, false)
	}
	s, _, _ := o.Snapshot(chat)
	if s.Repeated != 2 {
		t.Fatal("unexpected candidates across observation gap", s.Repeated)
	}
	// Reopening the same account starts a new observer even with the same
	// generation, topology and the immediately following Signal iteration.
	var reopened SKDMObserver
	sample.skdmIteration++
	reopened.record(chat, sample, time.Millisecond, false)
	s, _, _ = reopened.Snapshot(chat)
	if s.Repeated != 0 || s.Complete != 1 {
		t.Fatal(s)
	}
}

func TestSKDMEvictionInvalidatesInflight(t *testing.T) {
	var o SKDMObserver
	chat := types.NewJID("test", types.GroupServer)
	scope := t.Name()
	o.RegisterCache(scope)
	defer o.CloseCache()
	o.SetPolicy(func() string { return "activo" })
	device := types.JID{User: "42", Server: types.HiddenUserServer, Device: 1}
	sample := MessageDebugTimings{skdmChat: chat, skdmEligible: true, skdmCount: 1, PeerEncrypted: 1, SocketWrittenAt: time.Now(), skdmACK: time.Now(), skdmID: "full-1", skdmDevices: []types.JID{device}}
	o.record(chat, sample, 1, false)
	sample.skdmIteration++
	if len(o.selectOmissions(chat, &sample)) != 0 {
		t.Fatal("ACK alone")
	}
	o.observeReceipt(&events.Receipt{MessageSource: types.MessageSource{Chat: chat, Sender: device, IsGroup: true}, Type: types.ReceiptTypeRead, MessageIDs: []string{"full-1"}})
	sample.skdmOmitted = o.selectOmissions(chat, &sample)
	if !o.canSkip(chat, &sample) {
		t.Fatal("no baseline")
	}
	g := o.groups[chat]
	recent := g.baseline.full
	g.baseline.full = time.Now().Add(-skdFullInterval)
	o.groups[chat] = g
	if o.canSkip(chat, &sample) {
		t.Fatal("expired full distribution")
	}
	g.baseline.full = recent
	o.groups[chat] = g
	idkcache.Global.RequestClean(scope)
	idkcache.Global.Step(time.Now())
	if o.canSkip(chat, &sample) || idkcache.Global.Stats(scope).Bytes != 0 {
		t.Fatal("stale after purge")
	}
	o.record(chat, sample, 1, false)
	sample.skdmIteration++
	if o.canSkip(chat, &sample) {
		t.Fatal("late ACK reinstated evicted evidence")
	}
}

func TestSKDMScopedEvidenceAndRecovery(t *testing.T) {
	var o SKDMObserver
	o.SetPolicy(func() string { return "activo" })
	chat := types.NewJID("a", types.GroupServer)
	other := types.NewJID("b", types.GroupServer)
	pn := types.JID{User: "100", Server: types.DefaultUserServer, Device: 2}
	lid := types.JID{User: "200", Server: types.HiddenUserServer, Device: 2}
	peer := types.JID{User: "300", Server: types.HiddenUserServer, Device: 3}
	full := func(j types.JID, id string, devices []types.JID, signals map[string]types.JID) {
		tt := time.Now()
		o.record(j, MessageDebugTimings{SKDMode: "activo", skdmStarted: tt, SocketWrittenAt: tt, skdmACK: tt, skdmDevices: devices, skdmCount: len(devices), PeerEncrypted: len(devices), skdmEligible: true, skdmID: id, skdmEpoch: o.epoch, skdmAdmissions: o.admissions, skdmSignals: signals}, 1, false)
	}
	full(chat, "a", []types.JID{pn}, map[string]types.JID{lid.SignalAddress().String(): pn})
	full(other, "b", []types.JID{peer}, nil)
	r := events.Receipt{MessageSource: types.MessageSource{Chat: chat, IsGroup: true, Sender: lid}, Type: types.ReceiptTypeRead, MessageIDs: []string{"a"}}
	o.receiptResult(&r, true, false)
	r.Sender = lid.ToNonAD()
	o.observeReceipt(&r)
	r.Sender = lid
	r.Type = types.ReceiptTypeDelivered
	o.observeReceipt(&r)
	if g := o.GroupStats(chat); g.ValidDevices != 0 || g.Receipts[receiptGrouped] != 1 || g.Receipts[receiptAmbiguous] != 1 || g.Receipts[receiptWrongType] != 1 {
		t.Fatal(g)
	}
	r.Type = types.ReceiptTypeRead
	o.observeReceipt(&r)
	if o.GroupStats(chat).ValidDevices != 1 {
		t.Fatal("exact LID lost")
	}
	r.Chat, r.Sender, r.MessageIDs = other, peer, []string{"b"}
	o.observeReceipt(&r)
	o.deviceChange(pn, lid, true, true)
	if o.GroupStats(chat).ValidDevices != 0 || o.GroupStats(other).ValidDevices != 1 {
		t.Fatal("notification affected wrong devices")
	}
	o.deviceChange(pn, lid, true, true)
	if o.GroupStats(chat).Avoided != 1 {
		t.Fatal("duplicate revoked twice")
	}
	o.incident(chat, skdmWelcome)
	if o.GroupStats(chat).Recovering != 1 {
		t.Fatal("missing recovery")
	}
	full(chat, "repair", []types.JID{pn}, nil)
	s := o.GroupStats(chat)
	if s.Recovering != 0 || s.Recovered != 1 || s.ValidDevices != 0 || s.AfterWelcome != 1 {
		t.Fatal(s)
	}
}
