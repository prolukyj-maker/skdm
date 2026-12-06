package whatsmeow

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"runtime"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"go.mau.fi/libsignal/ecc"
	"go.mau.fi/libsignal/keys/identity"
	"go.mau.fi/libsignal/keys/prekey"
	"go.mau.fi/libsignal/session"
	"go.mau.fi/libsignal/util/optional"
	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/proto/waAdv"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"go.mau.fi/whatsmeow/util/keys"
)

// Only the session backend is simulated. Signal loads distinct serialized
// records, encrypts on the production worker path and flushes after the join.
type skdmTestStore struct {
	store.NoopStore
	records    map[string][]byte
	identities map[string][32]byte
	groupKey   []byte
}

func (s *skdmTestStore) GetSession(_ context.Context, k string) ([]byte, error) {
	return s.records[k], nil
}
func (s *skdmTestStore) PutSession(_ context.Context, k string, v []byte) error {
	s.records[k] = v
	return nil
}
func (s *skdmTestStore) GetManySessions(_ context.Context, keys []string) (map[string][]byte, error) {
	out := make(map[string][]byte, len(keys))
	for _, k := range keys {
		out[k] = s.records[k]
	}
	return out, nil
}
func (s *skdmTestStore) PutManySessions(_ context.Context, m map[string][]byte) error {
	for k, v := range m {
		s.records[k] = v
	}
	return nil
}
func (s *skdmTestStore) IsTrustedIdentity(context.Context, string, [32]byte) (bool, error) {
	return true, nil
}

func (s *skdmTestStore) GetManyIdentities(context.Context, []string) (map[string][32]byte, error) {
	return s.identities, nil
}
func (s *skdmTestStore) PutIdentity(_ context.Context, addr string, key [32]byte) error {
	s.identities[addr] = key
	return nil
}
func (s *skdmTestStore) GetSenderKey(context.Context, string, string) ([]byte, error) {
	return s.groupKey, nil
}
func (s *skdmTestStore) PutSenderKey(_ context.Context, _, _ string, key []byte) error {
	s.groupKey = key
	return nil
}

func skdmTestGroup(t testing.TB, n int) (*Client, []types.JID) {
	t.Helper()
	s := &skdmTestStore{records: map[string][]byte{}, identities: map[string][32]byte{}}
	own := types.NewJID("sender", types.HiddenUserServer)
	d := &store.Device{IdentityKey: keys.NewKeyPair(), ID: &own, LID: own, Account: &waAdv.ADVSignedDeviceIdentity{}}
	d.SetAllStores(s)
	d.LIDs = s
	cli := NewClient(d, nil)
	var members []types.JID
	for i := range n {
		j := types.JID{User: strconv.Itoa(100 + i/2), Server: types.HiddenUserServer, Device: uint16(i % 2)}
		user := j.ToNonAD()
		if j.Device == 0 {
			members = append(members, user)
		}
		v := cli.userDevicesCache[user]
		v.devices = append(v.devices, j)
		cli.userDevicesCache[user] = v
		key := keys.NewKeyPair()
		signed := key.CreateSignedPreKey(1)
		bundle := prekey.NewBundle(uint32(i+1), uint32(j.Device), optional.NewEmptyUint32(), 1, nil, ecc.NewDjbECPublicKey(*signed.Pub), *signed.Signature, identity.NewKey(ecc.NewDjbECPublicKey(*key.Pub)))
		if err := session.NewBuilderFromSignal(d, j.SignalAddress(), pbSerializer).ProcessBundle(t.Context(), bundle); err != nil {
			t.Fatal(err)
		}
	}
	return cli, members
}

func TestSKDMFullWireRecipients(t *testing.T) {
	cli, members := skdmTestGroup(t, 70)
	chat := types.NewJID("123", types.GroupServer)
	t.Setenv("IDKBOT_PEER_CIPHER_WORKERS", "2")
	previous := map[types.JID][]byte{}
	for _, mode := range []string{"off", "shadow", "activo", "off"} {
		cli.SKDM.SetPolicy(func() string { return mode })
		timing := MessageDebugTimings{SKDMode: cli.SKDM.Mode()}
		node, dev, err := cli.prepareMessageNode(t.Context(), chat, "test", &waE2E.Message{}, members, []byte("test distribution"), nil, &timing, nodeExtraParams{})
		if err != nil {
			t.Fatal(err)
		}
		participants := node.GetChildByTag("participants")
		nodes := participants.GetChildren()
		if len(dev) != 70 || len(nodes) != 70 || timing.SKDSkipped != 0 || timing.PeerEncrypted != 70 {
			t.Fatalf("%s: devices=%d, nodes=%d, encrypted=%d", mode, len(dev), len(nodes), timing.PeerEncrypted)
		}
		for i, v := range nodes {
			if v.Attrs["jid"] != dev[i] {
				t.Fatalf("recipient %d", i)
			}
			enc := v.GetChildByTag("enc").Content.([]byte)
			if len(enc) == 0 || bytes.Equal(previous[dev[i]], enc) {
				t.Fatal("reused ciphertext")
			}
			previous[dev[i]] = enc
		}
	}
}

func BenchmarkSKDMGroupPreparation(b *testing.B) {
	for _, n := range []int{20, 50, 100, 250, 500, 1000, 2000} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			cli, members := skdmTestGroup(b, n)
			chat := types.NewJID("1", types.GroupServer)
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				var t MessageDebugTimings
				_, _, err := cli.prepareMessageNode(b.Context(), chat, "test", &waE2E.Message{}, members, []byte("test payload"), nil, &t, nodeExtraParams{})
				if err != nil || t.PeerEncrypted != n {
					b.Fatal(err, t.PeerEncrypted)
				}
			}
		})
	}
}

func TestSKDMPhashMismatch(t *testing.T) {
	a, b := types.NewJID("a", types.HiddenUserServer), types.NewJID("b", types.HiddenUserServer)
	cli := Client{userDevicesCache: map[types.JID]deviceCache{a: {devices: []types.JID{a}}, b: {devices: []types.JID{b}}}}
	cli.userDevicesQueries.pending = map[types.JID]bool{a: false, b: false}
	cli.invalidateParticipantDevices([]types.JID{a})
	if _, ok := cli.userDevicesCache[a]; ok || len(cli.userDevicesCache[b].devices) != 1 || !cli.userDevicesQueries.pending[a] || cli.userDevicesQueries.pending[b] {
		t.Fatal("cache invalidation")
	}
}

func BenchmarkSKDMConcurrentClients(b *testing.B) {
	const count = 4
	type instance struct {
		cli     *Client
		members []types.JID
	}
	var clients [count]instance
	for i := range clients {
		clients[i].cli, clients[i].members = skdmTestGroup(b, 500)
	}
	chat := types.NewJID("123", types.GroupServer)
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		var wg sync.WaitGroup
		for _, c := range clients {
			wg.Go(func() {
				var timing MessageDebugTimings
				_, _, err := c.cli.prepareMessageNode(b.Context(), chat, "test", &waE2E.Message{}, c.members, []byte("test distribution"), nil, &timing, nodeExtraParams{})
				if err != nil || timing.PeerEncrypted != 500 {
					b.Error("distribution", err)
				}
			})
		}
		wg.Wait()
	}
	b.ReportMetric(count, "sends/op")
}

func TestSKDMOffDuringQueuedSend(t *testing.T) {
	cli, members := skdmTestGroup(t, 2)
	chat := types.NewJID("group", types.GroupServer)
	cli.groupCache[chat] = &groupMetaCache{Members: members}
	cli.SKDM.SetPolicy(func() string { return "activo" })
	release, err := cli.BeginSelectiveSend(t.Context(), chat)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { _, err := cli.SendMessage(ctx, chat, &waE2E.Message{Conversation: new("test")}); done <- err }()
	deadline := time.Now().Add(time.Second * 5)
	for {
		cli.messageSendLock.mu.Lock()
		queued := len(cli.messageSendLock.queue) > 0
		cli.messageSendLock.mu.Unlock()
		if queued {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("message never queued")
		}
		runtime.Gosched()
	}
	cli.SKDM.SetPolicy(func() string { return "off" })
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if s, _, _ := cli.SKDM.Snapshot(chat); s.Complete != 0 || s.Encrypted != 0 || s.Failed != 1 {
		t.Fatal(s)
	}
}

func TestSKDMQueuedGroupRefresh(t *testing.T) {
	cli, members := skdmTestGroup(t, 2)
	chat := types.NewJID("group", types.GroupServer)
	cli.groupCache[chat] = &groupMetaCache{Members: members}
	release, err := cli.BeginSelectiveSend(t.Context(), chat)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := cli.SendMessage(t.Context(), chat, &waE2E.Message{Conversation: new("test")}, SendRequestExtra{CheckPermissions: true})
		done <- err
	}()
	deadline := time.Now().Add(5 * time.Second)
	for {
		cli.messageSendLock.mu.Lock()
		queued := len(cli.messageSendLock.queue) > 0
		cli.messageSendLock.mu.Unlock()
		if queued {
			break
		}
		if time.Now().After(deadline) {
			release()
			t.Fatal("message never queued")
		}
		runtime.Gosched()
	}
	cli.groupCacheLock.Lock()
	cli.groupCache[chat] = &groupMetaCache{ReadOnly: true}
	cli.groupCacheLock.Unlock()
	release()
	if err := <-done; !errors.Is(err, ErrNoPermissionInGroup) {
		t.Fatalf("stale group metadata: %v", err)
	}
}

func TestSKDMMetadataWaitDoesNotHoldSendTurn(t *testing.T) {
	cli, members := skdmTestGroup(t, 2)
	chat := types.NewJID("group", types.GroupServer)
	cli.groupCache[chat] = &groupMetaCache{Members: members}
	release, err := cli.groupCacheGates.acquire(t.Context(), chat)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { _, err := cli.SendMessage(ctx, chat, &waE2E.Message{Conversation: new("test")}); done <- err }()
	deadline := time.Now().Add(5 * time.Second)
	for {
		cli.groupCacheGates.mu.RLock()
		g := cli.groupCacheGates.active[chat]
		waiting := g != nil && g.refs > 1
		cli.groupCacheGates.mu.RUnlock()
		if waiting {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("metadata wait not reached")
		}
		runtime.Gosched()
	}
	otherCtx, stop := context.WithTimeout(t.Context(), time.Second)
	defer stop()
	if err := cli.messageSendLock.acquire(otherCtx, "other group", false); err != nil {
		t.Fatalf("metadata wait blocked unrelated send: %v", err)
	}
	cli.messageSendLock.release()
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestSKDMColdDeviceDetection(t *testing.T) {
	cli, members := skdmTestGroup(t, 4)
	if cli.hasColdGroupDevices(members) {
		t.Fatal("warm device cache classified as cold")
	}
	cli.invalidateParticipantDevices(members[:1])
	if !cli.hasColdGroupDevices(members) {
		t.Fatal("invalidated device cache classified as warm")
	}
	if cli.hasColdGroupDevices(nil) {
		t.Fatal("empty membership classified as cold")
	}
}

func TestSKDMColdDeviceWaitDoesNotHoldSendTurn(t *testing.T) {
	cli, members := skdmTestGroup(t, 2)
	chat := types.NewJID("group", types.GroupServer)
	cli.groupCache[chat] = &groupMetaCache{Members: members}
	cli.invalidateParticipantDevices(members)
	cli.userDevicesQueries.once.Do(func() { cli.userDevicesQueries.gate = make(chan struct{}, 1) })
	cli.userDevicesQueries.gate <- struct{}{}
	defer func() { <-cli.userDevicesQueries.gate }()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { _, err := cli.SendMessage(ctx, chat, &waE2E.Message{Conversation: new("test")}); done <- err }()
	// A blocked device-cache lookup must not reserve the client send turn.
	// Hold the cache gate long enough to catch the old path, then repeatedly
	// acquire/release the send turn from another chat.
	for i := 0; i < 20; i++ {
		time.Sleep(time.Millisecond)
		otherCtx, stop := context.WithTimeout(t.Context(), 100*time.Millisecond)
		err := cli.messageSendLock.acquire(otherCtx, "other group", false)
		stop()
		if err != nil {
			t.Fatalf("cold device lookup blocked send turn: %v", err)
		}
		cli.messageSendLock.release()
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

// The capture replaces only the socket and server response. Group and
// pairwise encryption, publication and participant node assembly are real.
func skdmTestRead(cli *Client, chat, device types.JID, id string) {
	cli.SKDM.observeReceipt(&events.Receipt{MessageSource: types.MessageSource{Chat: chat, Sender: device, IsGroup: true}, Type: types.ReceiptTypeRead, MessageIDs: []string{id}})
}

func TestSKDMIncrementalWire(t *testing.T) {
	cli, members := skdmTestGroup(t, 4)
	chat := types.NewJID("group", types.GroupServer)
	cli.groupCache[chat] = &groupMetaCache{Members: members}
	mode := "activo"
	cli.SKDM.SetPolicy(func() string { return mode })
	var intervene func()
	var lostACK bool
	seq := 0
	send := func(want int) string {
		t.Helper()
		seq++
		id := fmt.Sprint("msg-", seq)
		sample := MessageDebugTimings{SKDMode: mode, skdmEpoch: cli.SKDM.epoch, skdmAdmissions: cli.SKDM.admissions, skdmStarted: time.Now()}
		write := func(ctx context.Context, node waBinary.Node, check func() error) ([]byte, error) {
			if check != nil {
				if intervene != nil {
					intervene()
					intervene = nil
				}
				if err := check(); err != nil {
					return nil, err
				}
			}
			participants, listed := node.GetOptionalChildByTag("participants")
			enc := node.GetChildByTag("enc")
			if listed != (want > 0) || (listed && len(participants.GetChildren()) != want) || enc.Attrs["type"] != "skmsg" {
				t.Fatalf("participants %d, want %d, timings %+v", len(participants.GetChildren()), want, sample)
			}
			for _, p := range participants.GetChildren() {
				d := p.Attrs["jid"].(types.JID)
				if want == 2 && d.Device != 0 {
					t.Fatal("omitted wrong recipient", d)
				}
			}
			return nil, nil
		}
		_, _, err := cli.sendGroup(t.Context(), cli.getOwnLID(), chat, members, id, &waE2E.Message{Conversation: new("test")}, &sample, nodeExtraParams{}, write)
		if err != nil {
			t.Fatal(err)
		}
		if !lostACK {
			sample.skdmACK = time.Now()
		}
		cli.SKDM.record(chat, sample, time.Millisecond, lostACK)
		if sample.PeerEncrypted != want {
			t.Fatalf("encrypted %d want %d", sample.PeerEncrypted, want)
		}
		return id
	}
	confirm := func(id string) {
		for _, member := range members {
			for _, d := range cli.userDevicesCache[member].devices {
				skdmTestRead(cli, chat, d, id)
			}
		}
	}
	send(4)
	// ACK alone must never enable omissions.
	id := send(4)
	confirm(id)
	send(2)
	// A notification about another account may arrive after selecting omissions.
	unrelatedPN := types.NewJID("9991", types.DefaultUserServer)
	unrelatedLID := types.NewJID("9992", types.HiddenUserServer)
	intervene = func() { cli.SKDM.deviceChange(unrelatedPN, unrelatedLID, false, true) }
	send(2)
	// Reordering an unchanged roster and retrying one companion must preserve
	// the other companion's evidence. Delayed older reads cannot undo the retry.
	slices.Reverse(members)
	send(2)
	companion := cli.userDevicesCache[members[0]].devices[1]
	retry := &events.Receipt{MessageSource: types.MessageSource{Chat: chat, Sender: companion, IsGroup: true}, Type: types.ReceiptTypeRetry, MessageIDs: []string{id}}
	cli.SKDM.observeReceiptFailure(retry)
	skdmTestRead(cli, chat, companion, id)
	repaired := send(3)
	skdmTestRead(cli, chat, companion, repaired)
	send(2)
	if got := cli.SKDM.GroupStats(chat); got.SelectivelyInvalidated != 1 || got.ValidDevices != 2 {
		t.Fatal(got)
	}
	original := cli.userDevicesCache[members[0]]
	reduced := original
	reduced.devices = original.devices[:1]
	cli.userDevicesCache[members[0]] = reduced
	send(3)
	cli.userDevicesCache[members[0]] = original
	confirm(send(4))
	cli.SKDM.incident(chat, skdmWelcome)
	confirm(send(4))
	intervene = func() { mode = "off" }
	send(4)
	mode = "activo"
	confirm(send(4))
	for _, reason := range []int{skdmRetry, skdmMembership, skdmDevice, skdmIdentity, skdmDisconnect} {
		send(2)
		if reason >= skdmDevice {
			cli.SKDM.incident(types.EmptyJID, reason)
		} else {
			cli.SKDM.incident(chat, reason)
		}
		confirm(send(4))
	}
	lostACK = true
	send(2)
	lostACK = false
	confirm(send(4))
	for range skdFullEvery - 1 {
		send(2)
	}
	send(4)
	cli.Store.Sessions.(*skdmTestStore).groupKey = nil
	send(4)
	s := cli.SKDM.GroupStats(chat)
	if s.Skipped == 0 || s.SavedPayload == 0 || s.AfterWelcome != 1 || s.Reasons[skdmRetry] != 2 {
		t.Fatal(s)
	}
}

type skdmFailedCommit struct {
	store.SenderKeyStore
	writes int
}

func (*skdmFailedCommit) StageSecret(store.MsgSecretStore, store.MessageSecretInsert) bool {
	return false
}
func (b *skdmFailedCommit) Flush(_ context.Context, sessions map[string][]byte) error {
	b.writes = len(sessions)
	return errors.New("synthetic commit failure")
}

func TestSKDMIncrementalCommitBeforeSocket(t *testing.T) {
	cli, members := skdmTestGroup(t, 2)
	cli.SKDM.SetPolicy(func() string { return "activo" })
	chat := types.NewJID("test", types.GroupServer)
	sample := MessageDebugTimings{SKDMode: "activo"}
	write := func(context.Context, waBinary.Node, func() error) ([]byte, error) { return nil, nil }
	message := &waE2E.Message{Conversation: new("normal")}
	_, _, err := cli.sendGroup(t.Context(), cli.getOwnLID(), chat, members, "first", message, &sample, nodeExtraParams{}, write)
	if err != nil {
		t.Fatal(err)
	}
	sample.skdmACK = time.Now()
	cli.SKDM.record(chat, sample, 1, false)
	skdmTestRead(cli, chat, cli.userDevicesCache[members[0]].devices[1], "first")
	sample = MessageDebugTimings{SKDMode: "activo"}
	batch := &skdmFailedCommit{SenderKeyStore: cli.Store.SenderKeys, writes: -1}
	_, _, err = cli.sendGroup(t.Context(), cli.getOwnLID(), chat, members, "next", message, &sample, nodeExtraParams{groupBatch: batch}, func(context.Context, waBinary.Node, func() error) ([]byte, error) {
		t.Fatal("socket before commit")
		return nil, nil
	})
	if err == nil || batch.writes != 1 || sample.SKDSkipped != 1 {
		t.Fatal(err, batch.writes, sample.SKDSkipped)
	}
	cli.SKDM.record(chat, sample, 1, true)
	if g := cli.SKDM.groups[chat]; !g.baseline.full.IsZero() {
		t.Fatal("retained failed baseline")
	}
}

func BenchmarkSKDMIncrementalGroup(b *testing.B) {
	for _, mode := range []string{"off", "activo"} {
		b.Run(mode, func(b *testing.B) {
			cli, members := skdmTestGroup(b, 500)
			chat := types.NewJID("test", types.GroupServer)
			cli.SKDM.SetPolicy(func() string { return mode })
			message := &waE2E.Message{Conversation: new("normal")}
			written := 0
			write := func(_ context.Context, node waBinary.Node, check func() error) ([]byte, error) {
				if check != nil {
					if err := check(); err != nil {
						return nil, err
					}
				}
				data, err := waBinary.Marshal(node)
				written += len(data)
				return data, err
			}
			encrypted := 0
			for i := -1; i < b.N; i++ {
				if i == 0 {
					b.ResetTimer()
					written = 0
					encrypted = 0
				}
				sample := MessageDebugTimings{SKDMode: mode}
				_, _, err := cli.sendGroup(b.Context(), cli.getOwnLID(), chat, members, fmt.Sprint("bench-", i), message, &sample, nodeExtraParams{}, write)
				if err != nil {
					b.Fatal(err)
				}
				encrypted += sample.PeerEncrypted
				if mode != "off" {
					sample.skdmACK = time.Now()
					cli.SKDM.record(chat, sample, 1, false)
					if sample.SKDSkipped == 0 {
						for _, member := range members {
							for _, d := range cli.userDevicesCache[member].devices {
								skdmTestRead(cli, chat, d, sample.skdmID)
							}
						}
					}
				}
			}
			b.ReportMetric(float64(encrypted)/float64(b.N), "encryptions/op")
			b.ReportMetric(float64(written)/float64(b.N), "stanza-B/op")
		})
	}
}

func TestSKDMServerAckHypothesis(t *testing.T) {
	for _, tc := range []struct {
		tag   string
		attrs waBinary.Attrs
		want  bool
	}{
		{"ack", waBinary.Attrs{"class": "message", "id": "1"}, true},
		{"ack", waBinary.Attrs{"class": "message", "id": "1", "phash": "group"}, true},
		{"ack", waBinary.Attrs{"class": "message", "id": "1", "phash": "other"}, false},
		{"ack", waBinary.Attrs{"class": "message", "id": "1", "error": "500"}, false},
		{"ack", waBinary.Attrs{"class": "message", "id": "1", "error": "bad"}, false},
		{"ack", waBinary.Attrs{"class": "message", "id": "2"}, false},
		{"receipt", waBinary.Attrs{"class": "message", "id": "1"}, false},
	} {
		if eligibleSKDMAck(&waBinary.Node{Tag: tc.tag, Attrs: tc.attrs}, "1", "group") != tc.want {
			t.Fatal(tc)
		}
	}
}
