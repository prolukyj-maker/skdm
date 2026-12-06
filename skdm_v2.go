// SKDM V2 requires a positive exact-device receipt in addition to an ACK.
// The receive path has no authenticated proof of continued key possession.
package whatsmeow

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"math/bits"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"go.mau.fi/whatsmeow/util/idkcache"
)

var errSKDMBaselineChanged = errors.New("SKDM baseline invalidated before socket write")

const skdmTTL = 15 * time.Minute
const skdmGroupLimit = 128

type SKDMStats struct {
	DiscardedEncryptions, DiscardedPlans, HashMismatches, SessionRows, StanzaBytes uint64
	Incremental, Skipped, SavedPayload, Recovered                                  uint64
	Repeated, AfterWelcome, SQLPayloadBytes, SQLSamples                            uint64
	SocketSamples, AckSamples                                                      uint64
	ToSocket, ToACK                                                                time.Duration
	Attempts, Complete, Failed, Partial, Devices, Encrypted, CipherErrors, Commits uint64
	Latency                                                                        [48]uint64 // upper limits in powers of two microseconds
	Reasons                                                                        [8]uint64
	Stages                                                                         [12]time.Duration
	Receipts                                                                       [9]uint64
	CandidatesRejected                                                             [6]uint64
	TopologyBlocks                                                                 [12]uint64
	GroupedExact, GroupedAccepted                                                  uint64
	ScopedAdmissionsSaved                                                          uint64
	RecoveryReasons                                                                [8]uint64
	ValidDevices, Avoided, SelectivelyInvalidated, FullyInvalidated                uint64
	OutgoingRetries, RepeatRetries, IncrementalRetries                             uint64
	LateAccepted, DuplicateRetries, EarlierRetries                                 uint64
	Groups, Recovering, Stuck                                                      int
}

const (
	skdmRetry = iota
	skdmSelective
	skdmMembership
	skdmDevice
	skdmIdentity
	skdmDisconnect
	skdmFailure
	skdmWelcome
)

type skdmGroup struct {
	recoveryAttempts                        uint64
	firstSend                               time.Time
	retryCursor                             int
	retries                                 [32][32]byte
	stats                                   SKDMStats
	baseline                                skdmBaseline
	seen, incident, lastFull, invalidatedAt time.Time
	welcomePending                          time.Time
	reason                                  int
	attempts                                uint64
	topology                                string
	generation                              [32]byte
	iteration                               uint32
}

// One ticket per actively prepared chat, not per queued message. A ticket
// is invalidated on eviction or an incident affecting that chat.
type skdmSendFence struct {
	invalid, membershipChanged bool
	unscopedAdmissions         uint64
}

type SKDMObserver struct {
	inFlight           map[types.JID]*skdmSendFence
	admissions         uint64 // legacy callers without a per-chat ticket
	unscopedAdmissions uint64 // device/identity incidents not provably scoped to a single chat
	policy             atomic.Pointer[func(types.JID) (string, uint64)]
	epoch              uint64
	account            *idkcache.Account
	mu                 sync.Mutex
	stats              SKDMStats
	groups             map[types.JID]skdmGroup
	instanceIncident   time.Time
	instanceReason     int
	incSeen            map[string]struct{} // IDs de envíos incrementales recientes (diagnóstico)
	incRing            [2048]string
	incCursor          int
}

func (o *SKDMObserver) SetPolicy(f func() string) {
	if f == nil {
		o.policy.Store(nil)
		return
	}
	o.SetGroupPolicy(func(types.JID) (string, uint64) { return f(), 0 })
}
func (o *SKDMObserver) SetGroupPolicy(f func(types.JID) (string, uint64)) { o.policy.Store(&f) }
func (o *SKDMObserver) mode(j types.JID) (string, uint64) {
	if f := o.policy.Load(); f != nil {
		return (*f)(j)
	}
	return "off", 0
}
func (o *SKDMObserver) Mode() string { mode, _ := o.mode(types.EmptyJID); return mode }

// Preparation begins only after the send turn has been acquired. Queue time
// remains in telemetry, but an event before the fresh roster lookup must not
// invalidate an otherwise new full distribution.
func (o *SKDMObserver) prepare(j types.JID, t *MessageDebugTimings) {
	o.mu.Lock()
	defer o.mu.Unlock()
	now := time.Now()
	if g, ok := o.groups[j]; ok && now.Sub(g.seen) >= skdmTTL {
		o.drop(j)
	}
	if o.inFlight == nil {
		o.inFlight = make(map[types.JID]*skdmSendFence)
	}
	if old := o.inFlight[j]; old != nil {
		old.invalid = true
	}
	t.skdmFence = &skdmSendFence{unscopedAdmissions: o.unscopedAdmissions}
	o.inFlight[j] = t.skdmFence
	t.skdmNotPrepared = false
	t.skdmPreparedAt = now
	t.skdmEpoch = o.epoch
	t.skdmAdmissions = o.admissions
}

func (t *MessageDebugTimings) skdmStateAt() time.Time {
	if !t.skdmPreparedAt.IsZero() {
		return t.skdmPreparedAt
	}
	return t.skdmStarted
}

// The global epoch remains the conservative fallback for callers that do
// not enter the production send turn (e.g. low-level tests). Production
// tickets are scoped: eviction of another group cannot invalidate this send.
func (o *SKDMObserver) stateCurrentLocked(j types.JID, t *MessageDebugTimings) bool {
	if t.skdmNotPrepared {
		return false
	}
	if t.skdmFence == nil {
		return t.skdmEpoch == o.epoch
	}
	return !t.skdmFence.invalid && o.inFlight[j] == t.skdmFence
}

func (o *SKDMObserver) invalidateFenceLocked(j types.JID) {
	if j.IsEmpty() {
		for _, f := range o.inFlight {
			f.invalid = true
		}
	} else if f := o.inFlight[j]; f != nil {
		f.invalid = true
	}
}

func (o *SKDMObserver) membershipChanged(t *MessageDebugTimings) bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	return t.skdmFence != nil && t.skdmFence.membershipChanged
}

func (o *SKDMObserver) group(j types.JID, now time.Time) skdmGroup {
	if o.groups == nil {
		o.groups = make(map[types.JID]skdmGroup)
	}
	g, ok := o.groups[j]
	if ok && now.Sub(g.seen) >= skdmTTL {
		o.invalidateFenceLocked(j)
		o.epoch++
		g = skdmGroup{}
	}
	if !ok && len(o.groups) >= skdmGroupLimit {
		var oldest types.JID
		var at time.Time
		for k, v := range o.groups {
			if at.IsZero() || v.seen.Before(at) {
				oldest = k
				at = v.seen
			}
		}
		o.drop(oldest)
	}
	g.seen = now
	return g
}

func (o *SKDMObserver) incident(j types.JID, reason int) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if reason == skdmMembership && !j.IsEmpty() {
		if f := o.inFlight[j]; f != nil {
			f.membershipChanged = true
		}
	}
	o.invalidateLocked(j)
	mode, _ := o.mode(j)
	if mode == "off" && (!j.IsEmpty() || len(o.groups) == 0) {
		return
	}
	now := time.Now()
	o.stats.Reasons[reason]++
	if j.IsEmpty() {
		o.instanceIncident = now
		o.instanceReason = reason
		return
	}
	g := o.group(j, now)
	if reason == skdmWelcome {
		g.welcomePending = now
	}
	g.invalidatedAt = now
	g.incident = now
	g.reason = reason
	g.stats.Reasons[reason]++
	g.topology = ""
	o.save(j, g)
}

func (o *SKDMObserver) record(j types.JID, t MessageDebugTimings, elapsed time.Duration, failed bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	defer func() {
		if t.skdmFence != nil && o.inFlight[j] == t.skdmFence {
			delete(o.inFlight, j)
		}
	}()
	now := time.Now()
	g, tracked := o.groups[j]
	// A cancelled queue wait has never touched the group ratchet. Do not
	// admit a new group or evict another group just to count that attempt.
	if !t.skdmNotPrepared {
		g = o.group(j, now)
	}
	g.attempts++
	if g.firstSend.IsZero() {
		g.firstSend = t.skdmStarted
	}
	var delta SKDMStats
	s := &delta
	if t.skdmMismatch {
		s.HashMismatches++
	}
	s.CandidatesRejected = t.skdmRejected
	s.TopologyBlocks = t.skdmTopologyBlocks
	if t.SKDMode == "activo" && t.PeerDevices > 0 && t.skdmRejected == ([6]uint64{}) && t.SKDSkipped == 0 {
		s.CandidatesRejected[4] = uint64(t.PeerDevices)
	}
	s.Attempts++
	s.Devices += uint64(t.PeerDevices)
	s.Encrypted += uint64(t.PeerEncrypted)
	s.DiscardedEncryptions += uint64(t.skdmDiscardedEncrypted)
	s.DiscardedPlans += uint64(t.skdmDiscardedPlans)
	s.CipherErrors += uint64(t.PeerErrors)
	s.Commits += uint64(t.PeerSessionSQL.Commits)
	if t.PeerSessionSQL.Measured && t.PeerSessionSQL.Commits > 0 {
		s.SQLSamples++
		s.SessionRows += uint64(t.PeerSessionSQL.SessionRows)
		s.SQLPayloadBytes += uint64(t.PeerSessionSQL.PayloadBytes)
	}
	if !t.SocketWrittenAt.IsZero() && !t.skdmStarted.IsZero() {
		s.SocketSamples++
		s.ToSocket += t.SocketWrittenAt.Sub(t.skdmStarted)
	}
	if !t.skdmACK.IsZero() && !t.skdmStarted.IsZero() {
		s.AckSamples++
		s.ToACK += t.skdmACK.Sub(t.skdmStarted)
	}
	if !t.SocketWrittenAt.IsZero() {
		s.StanzaBytes = uint64(t.skdmStanzaBytes)
		s.Skipped = uint64(t.SKDSkipped)
		s.SavedPayload = uint64(t.SKDSkipped) * uint64(t.skdmPayload)
	}
	switch {
	case failed:
		s.Failed++
	case t.PeerErrors > 0 || t.skdmMismatch || t.skdmBadACK:
		s.Partial++
	case t.SKDSkipped > 0:
		s.Incremental++
	default:
		s.Complete++
		if g.incident.After(g.lastFull) || o.instanceIncident.After(g.lastFull) {
			s.Recovered++
		}
		if !t.skdmStateAt().Before(g.invalidatedAt) && !t.skdmACK.IsZero() && t.skdmEligible && o.stateCurrentLocked(j, &t) && t.PeerMissingSessions == 0 && t.PeerEncrypted == t.skdmCount && t.skdmCount > 0 && t.SocketWrittenAt.After(g.incident) && t.SocketWrittenAt.After(o.instanceIncident) {
			g.lastFull = t.SocketWrittenAt
		} else {
			s.Recovered = 0
		}
		// Only a verified, complete distribution can finish welcome recovery.
		if !g.welcomePending.IsZero() && g.lastFull.Equal(t.SocketWrittenAt) && g.lastFull.After(g.welcomePending) {
			s.AfterWelcome++
			g.welcomePending = time.Time{}
		}
	}
	if !t.skdmNotPrepared && (failed || t.PeerErrors > 0 || t.skdmBadACK && !t.skdmMismatch) {
		g.invalidatedAt = now
		g.incident = now
		g.reason = skdmFailure
		s.Reasons[skdmFailure]++
	}
	if !t.skdmNotPrepared && !failed && !t.skdmMismatch && !t.skdmBadACK && t.PeerErrors == 0 && t.PeerMissingSessions == 0 && t.skdmTopology != "" && t.skdmTopology == g.topology && t.skdmGeneration == g.generation && t.skdmIteration > 0 && t.skdmIteration-1 == g.iteration && !g.incident.After(g.lastFull) && !o.instanceIncident.After(g.lastFull) {
		s.Repeated += uint64(t.PeerEncrypted + t.SKDSkipped)
	}
	if !t.skdmNotPrepared {
		if g.incident.After(g.lastFull) || o.instanceIncident.After(g.lastFull) {
			g.recoveryAttempts++
		} else {
			g.recoveryAttempts = 0
		}
	}
	if !t.skdmNotPrepared {
		oldEvidence := g.baseline.evidence
		o.finishEvidence(j, &g, t, failed)
		if oldEvidence != nil && oldEvidence != g.baseline.evidence {
			s.FullyInvalidated++
		}
		g.topology = t.skdmTopology
		g.generation = t.skdmGeneration
		g.iteration = t.skdmIteration
	}
	durations := [...]time.Duration{t.GetParticipants, t.GetDevices, t.PeerLIDMapping, t.PeerSessionLoad, t.GroupEncrypt, t.PeerCipher, t.PeerSessionSave, t.Marshal, t.NodePreparation, t.Queue, t.Resp, t.PeerPreKeys}
	for i, d := range durations {
		s.Stages[i] += d
	}
	s.Latency[min(len(s.Latency)-1, bits.Len64(uint64(max(0, (elapsed-1)/time.Microsecond))))]++
	o.stats.Add(delta)
	g.stats.Add(delta)
	if tracked || !t.skdmNotPrepared {
		o.save(j, g)
		if !t.skdmNotPrepared && t.skdmFence != nil && t.skdmAdmissions != o.admissions &&
			t.skdmFence.unscopedAdmissions == o.unscopedAdmissions && t.SKDSkipped == 0 &&
			!g.baseline.full.IsZero() && g.baseline.full.Equal(t.SocketWrittenAt) && o.groups[j].baseline.evidence != nil {
			retained := o.groups[j]
			retained.stats.ScopedAdmissionsSaved++
			o.stats.ScopedAdmissionsSaved++
			o.groups[j] = retained
		}
	}
}

// Snapshot also prunes inactive diagnostic entries. Eviction never enables omission.
func (o *SKDMObserver) Snapshot(j types.JID) (s SKDMStats, attempts uint64, recovery bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	now := time.Now()
	s = o.stats
	instance := now.Sub(o.instanceIncident) < skdmTTL
	recovery = instance
	for k, g := range o.groups {
		if now.Sub(g.seen) >= skdmTTL {
			o.drop(k)
			continue
		}
		s.Groups++
		recovering := o.instanceIncident.After(g.lastFull) || g.incident.After(g.lastFull)
		if recovering {
			s.Recovering++
			if g.recoveryAttempts >= 2 {
				s.Stuck++
			}
			reason := g.reason
			if o.instanceIncident.After(g.incident) {
				reason = o.instanceReason
			}
			s.RecoveryReasons[reason]++
		}
		s.ValidDevices += o.validDevices(k, g, now)
		if k == j {
			attempts = g.attempts
			recovery = recovering
		}
	}
	return
}
func (o *SKDMObserver) Reset() {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.stats = SKDMStats{}
	for j, g := range o.groups {
		g.attempts = 0
		g.stats = SKDMStats{}
		o.groups[j] = g
	}
}

func (s SKDMStats) Percentile(p uint64) time.Duration {
	if s.Attempts == 0 {
		return 0
	}
	rank := (s.Attempts*p + 99) / 100
	for i, n := range s.Latency {
		if rank <= n {
			return time.Microsecond << i
		}
		rank -= n
	}
	return 0
}

// BeginSelectiveSend serializes temporary distributions with normal sends on
// the same client. Call release after the socket write, including on failure.
func (cli *Client) BeginSelectiveSend(ctx context.Context, chat types.JID) (func(), error) {
	return cli.beginSelectiveSend(ctx, chat, skdmSelective)
}

// BeginWelcomeSend records use of a temporary key by an individual welcome.
func (cli *Client) BeginWelcomeSend(ctx context.Context, chat types.JID) (func(), error) {
	return cli.beginSelectiveSend(ctx, chat, skdmWelcome)
}

func (cli *Client) beginSelectiveSend(ctx context.Context, chat types.JID, reason int) (func(), error) {
	if err := cli.messageSendLock.acquire(ctx, chat.ToNonAD().String(), false); err != nil {
		return nil, err
	}
	cli.SKDM.incident(chat, reason)
	return cli.messageSendLock.release, nil
}

// GroupHistory exposes only timestamps and the reason for diagnostic recovery.
func (o *SKDMObserver) GroupHistory(j types.JID) (full, incident time.Time, reason string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	g := o.groups[j]
	if time.Since(g.seen) >= skdmTTL {
		g = skdmGroup{}
	}
	at, r := g.incident, g.reason
	if o.instanceIncident.After(at) {
		at, r = o.instanceIncident, o.instanceReason
	}
	labels := [...]string{"reintento", "envío selectivo", "membresía o phash", "dispositivos", "identidad", "desconexión", "fallo del envío", "bienvenida individual"}
	return g.lastFull, at, labels[r]
}

// The baseline binds the full topology and the set of exact-device receipts.
// The short wire phash is never used as a device identity.
type skdmBaseline struct {
	signalDevices        map[string]types.JID
	topology, generation [32]byte
	iteration, first     uint32
	full                 time.Time
	revision             uint64
	evidence             *skdmReceiptEvidence[types.JID]
}

// baselineMatchesLocked checks the same full generation, topology, policy and
// consecutive ratchet iteration. It is called with o.mu held.
func (o *SKDMObserver) baselineMatchesLocked(j types.JID, t *MessageDebugTimings) bool {
	b := o.groups[j].baseline
	mode, revision := o.mode(j)
	return mode == "activo" && revision == t.skdmRevision && b.revision == revision &&
		!t.skdmStateAt().Before(o.groups[j].invalidatedAt) && o.stateCurrentLocked(j, t) && b.evidence != nil && !b.full.IsZero() && time.Since(b.full) < skdmWindow() &&
		b.generation == t.skdmGeneration && b.topology == t.skdmDigest &&
		t.skdmIteration > b.iteration && t.skdmIteration-1 == b.iteration &&
		t.skdmIteration-b.first < skdFullEvery
}

func (o *SKDMObserver) selectOmissions(j types.JID, t *MessageDebugTimings) map[types.JID]bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	if !o.baselineMatchesLocked(j, t) {
		g := o.groups[j]
		idx := 1
		if g.baseline.evidence == nil {
			idx = 0
		}
		t.skdmRejected[idx] += uint64(len(t.skdmDevices))
		return nil
	}
	evidence := o.groups[j].baseline.evidence
	var omit map[types.JID]bool
	for _, d := range t.skdmDevices {
		if (d.Device != 0 || skdmAckEvidence()) && evidence.devices[d] {
			if omit == nil {
				omit = make(map[types.JID]bool)
			}
			omit[d] = true
		} else if d.Device == 0 {
			t.skdmRejected[2]++
		} else {
			t.skdmRejected[3]++
		}
	}
	return omit
}

func (o *SKDMObserver) canSkip(j types.JID, t *MessageDebugTimings) bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	if len(t.skdmOmitted) == 0 || !o.baselineMatchesLocked(j, t) {
		return false
	}
	for d := range t.skdmOmitted {
		if (d.Device == 0 && !skdmAckEvidence()) || !o.groups[j].baseline.evidence.devices[d] {
			return false
		}
	}
	return true
}

// Invalidate on receipt arrival, before the asynchronous retry worker can be
// delayed by SQLite or other store work. The worker retains recovery metrics.
func (o *SKDMObserver) observeReceiptFailure(r *events.Receipt) {
	if r == nil || r.Chat.Server != types.GroupServer {
		return
	}
	if r.Type == types.ReceiptTypeRetry {
		o.retryIncident(r, true)
	} else if r.Type == types.ReceiptTypeServerError {
		o.incident(r.Chat, skdmFailure)
	}
}

const (
	receiptAccepted = iota
	receiptAmbiguous
	receiptGrouped
	receiptWrongType
	receiptWrongSender
	receiptNoBaseline
	receiptExpired
	receiptUnknownDevice
	receiptUnknownID
)

func (o *SKDMObserver) validDevices(j types.JID, g skdmGroup, now time.Time) (n uint64) {
	b := g.baseline
	mode, revision := o.mode(j)
	if b.evidence != nil && mode == "activo" && revision == b.revision && now.Sub(b.full) < skdmWindow() {
		for _, v := range b.evidence.devices {
			if v {
				n++
			}
		}
	}
	return
}

func (o *SKDMObserver) observeReceipt(r *events.Receipt) { o.receiptResult(r, false, false) }

// Resolve only a device-scoped receipt. A Signal address mapped in the
// acknowledged batch binds an LID receipt to its PN wire destination.
func (b skdmBaseline) receiptDevice(r *events.Receipt) (types.JID, bool) {
	d := r.Sender
	if b.evidence == nil || d.Device == 0 || (d.Server != types.DefaultUserServer && d.Server != types.HiddenUserServer) {
		return types.EmptyJID, false
	}
	if _, ok := b.evidence.devices[d]; ok {
		return d, true
	}
	if wire, ok := b.signalDevices[d.SignalAddress().String()]; ok && wire.Device == d.Device {
		return wire, true
	}
	return types.EmptyJID, false
}

func (o *SKDMObserver) receiptResult(r *events.Receipt, grouped, foreign bool) {
	o.receiptResultScoped(r, grouped, foreign, false)
}

// Only explicit positive child types with a nonzero device qualify for the
// experimental grouped path. An inherited parent type is not evidence.
func (o *SKDMObserver) receiptResultScoped(r *events.Receipt, grouped, foreign, exactChild bool) {
	if r == nil || r.Chat.Server != types.GroupServer {
		return
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	mode, revision := o.mode(r.Chat)
	if mode == "off" {
		return
	}
	g, tracked := o.groups[r.Chat]
	b := g.baseline
	var reason int
	switch {
	case grouped && !exactChild:
		reason = receiptGrouped
	case !r.IsGroup || r.IsFromMe || foreign:
		reason = receiptWrongSender
	case r.Type != types.ReceiptTypeRead && r.Type != types.ReceiptTypePlayed:
		reason = receiptWrongType
	case r.Sender.Device == 0:
		reason = receiptAmbiguous
	case mode != "activo" || b.revision != revision || b.evidence == nil:
		reason = receiptNoBaseline
	case time.Since(b.full) >= skdmWindow():
		reason = receiptExpired
	default:
		d, found := b.receiptDevice(r)
		if !found {
			reason = receiptUnknownDevice
			break
		}
		reason = b.evidence.read(d, r.MessageIDs)
		if reason == receiptAccepted && !slices.Contains(r.MessageIDs, b.evidence.ids[b.evidence.count-1]) {
			o.stats.LateAccepted++
			g.stats.LateAccepted++
		}
	}
	if grouped && exactChild {
		o.stats.GroupedExact++
		if tracked {
			g.stats.GroupedExact++
		}
		if reason == receiptAccepted {
			o.stats.GroupedAccepted++
			if tracked {
				g.stats.GroupedAccepted++
			}
		}
	}
	o.stats.Receipts[reason]++
	if tracked {
		g.stats.Receipts[reason]++
		o.groups[r.Chat] = g
	}
}

func (o *SKDMObserver) retryIncident(r *events.Receipt, count bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	mode, _ := o.mode(r.Chat)
	if mode == "off" {
		return
	}
	if _, ok := o.groups[r.Chat]; !ok {
		o.admissions++
	}
	g := o.group(r.Chat, time.Now())
	e := g.baseline.evidence
	incrementalRetry := false
	if e != nil {
		for i, id := range e.ids[:e.count] {
			if e.incremental[i] && slices.Contains(r.MessageIDs, id) {
				incrementalRetry = true
				break
			}
		}
	}
	if count {
		o.stats.Reasons[skdmRetry]++
		g.stats.Reasons[skdmRetry]++
		if incrementalRetry || o.seenIncrementalLocked(r.MessageIDs) {
			o.stats.IncrementalRetries++
			g.stats.IncrementalRetries++
		}
	}
	g.invalidatedAt = time.Now()
	// A retry tied to a known incremental ID is a warning, not proof of
	// causation. Require a new full distribution before any further omission.
	if e != nil && !incrementalRetry && r.Sender.Device != 0 && !r.IsFromMe {
		if device, ok := g.baseline.receiptDevice(r); ok {
			if count && e.floor[device] == e.count && !e.devices[device] {
				o.stats.Avoided++
				g.stats.Avoided++
			} else if count {
				o.stats.SelectivelyInvalidated++
				g.stats.SelectivelyInvalidated++
			}
			e.revoke(device)
			o.save(r.Chat, g)
			return
		}
	}
	if count || e != nil {
		if e != nil {
			o.stats.FullyInvalidated++
			g.stats.FullyInvalidated++
		}
		g.incident = time.Now()
		g.reason = skdmRetry
	}
	g.baseline = skdmBaseline{}
	o.save(r.Chat, g)
}

func (o *SKDMObserver) finishEvidence(j types.JID, g *skdmGroup, t MessageDebugTimings, failed bool) {
	mode, revision := o.mode(j)
	if t.skdmStateAt().Before(g.invalidatedAt) || failed || t.skdmBadACK || t.PeerErrors != 0 || t.skdmMismatch || !o.stateCurrentLocked(j, &t) || revision != t.skdmRevision || mode != "activo" || t.skdmACK.IsZero() || t.SocketWrittenAt.IsZero() || !t.skdmEligible || t.skdmCount == 0 || t.PeerMissingSessions != 0 || len(t.skdmDevices) != t.skdmCount {
		g.baseline = skdmBaseline{}
		return
	}
	if t.SKDSkipped == 0 && t.PeerEncrypted == t.skdmCount {
		// Retain eligible send IDs only within the same cryptographic window.
		// A periodic full distribution starts a new window and forgets old evidence.
		if !o.baselineMatchesLocked(j, &t) {
			// A new baseline must not cross an unscoped device/identity
			// mutation. An incident in another, explicitly identified chat
			// is already fenced by its own ticket, not this one.
			admissionChanged := t.skdmAdmissions != o.admissions
			if t.skdmFence != nil {
				admissionChanged = t.skdmFence.unscopedAdmissions != o.unscopedAdmissions
			}
			if admissionChanged {
				g.baseline = skdmBaseline{}
				return
			}
			g.baseline = skdmBaseline{signalDevices: t.skdmSignals, topology: t.skdmDigest, generation: t.skdmGeneration, first: t.skdmIteration, full: t.SocketWrittenAt, revision: revision, evidence: skdmTrustACK(newSKDMReceiptEvidence(t.skdmDevices))}
		}
		if !g.baseline.evidence.addSendID(t.skdmID) {
			g.baseline = skdmBaseline{}
			return
		}
		g.baseline.iteration = t.skdmIteration
	} else if t.SKDSkipped > 0 && len(t.skdmOmitted) == t.SKDSkipped && t.PeerEncrypted+t.SKDSkipped == t.skdmCount && o.baselineMatchesLocked(j, &t) {
		for d := range t.skdmOmitted {
			if !g.baseline.evidence.devices[d] {
				g.baseline = skdmBaseline{}
				return
			}
		}
		if !g.baseline.evidence.addSendID(t.skdmID) {
			g.baseline = skdmBaseline{}
			return
		}
		g.baseline.evidence.incremental[g.baseline.evidence.count-1] = true
		o.rememberIncrementalLocked(t.skdmID)
		g.baseline.iteration = t.skdmIteration
	} else {
		g.baseline = skdmBaseline{}
	}
}

const skdmGroupCost = 5120 // fixed stats and group overhead
func skdmCost(g skdmGroup) int64 {
	cost := int64(skdmGroupCost)
	if g.baseline.evidence != nil {
		cost += int64(len(g.baseline.evidence.devices))*384 + skdmEvidenceMaxIDs*160 + 1024
	}
	return cost
}
func (o *SKDMObserver) save(j types.JID, g skdmGroup) {
	if prev, ok := o.groups[j]; ok {
		if !o.account.Resize(skdmCost(prev), skdmCost(g)) {
			g.baseline = skdmBaseline{}
			o.account.Resize(skdmCost(prev), skdmCost(g))
		}
	} else if !o.account.Admit(skdmCost(g)) {
		g.baseline = skdmBaseline{}
		if !o.account.Admit(skdmCost(g)) {
			return
		}
	}
	o.groups[j] = g
}
func (o *SKDMObserver) drop(j types.JID) {
	o.invalidateFenceLocked(j)
	if g, ok := o.groups[j]; ok {
		o.account.Remove(skdmCost(g), true)
		delete(o.groups, j)
	}
	o.epoch++
}
func (o *SKDMObserver) RegisterCache(scope string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.account = idkcache.Global.Register(scope, func(now time.Time, mode idkcache.Mode) bool {
		if !o.mu.TryLock() {
			return false
		}
		defer o.mu.Unlock()
		for j, g := range o.groups {
			if mode != idkcache.Expired || now.Sub(g.seen) >= skdmTTL {
				o.drop(j)
				break
			}
		}
		return len(o.groups) == 0
	})
}
func (o *SKDMObserver) CloseCache() {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.invalidateFenceLocked(types.EmptyJID)
	o.inFlight = nil
	o.epoch++
	o.groups = nil
	o.account.Close()
}
func (o *SKDMObserver) GroupStats(j types.JID) SKDMStats {
	o.mu.Lock()
	defer o.mu.Unlock()
	g := o.groups[j]
	if time.Since(g.seen) >= skdmTTL {
		return SKDMStats{}
	}
	s := g.stats
	s.Groups = 1
	s.ValidDevices = o.validDevices(j, g, time.Now())
	if g.incident.After(g.lastFull) || o.instanceIncident.After(g.lastFull) {
		s.Recovering = 1
		if g.recoveryAttempts >= 2 {
			s.Stuck = 1
		}
		reason := g.reason
		if o.instanceIncident.After(g.incident) {
			reason = o.instanceReason
		}
		s.RecoveryReasons[reason]++
	}
	return s
}

func (s *SKDMStats) Add(v SKDMStats) {
	for i, n := range v.Receipts {
		s.Receipts[i] += n
	}
	for i, n := range v.RecoveryReasons {
		s.RecoveryReasons[i] += n
	}
	for i, n := range v.CandidatesRejected {
		s.CandidatesRejected[i] += n
	}
	for i, n := range v.TopologyBlocks {
		s.TopologyBlocks[i] += n
	}
	s.GroupedExact += v.GroupedExact
	s.GroupedAccepted += v.GroupedAccepted
	s.ScopedAdmissionsSaved += v.ScopedAdmissionsSaved
	s.ValidDevices += v.ValidDevices
	s.FullyInvalidated += v.FullyInvalidated
	s.SelectivelyInvalidated += v.SelectivelyInvalidated
	s.Avoided += v.Avoided
	s.RepeatRetries += v.RepeatRetries
	s.LateAccepted += v.LateAccepted
	s.DuplicateRetries += v.DuplicateRetries
	s.EarlierRetries += v.EarlierRetries
	s.OutgoingRetries += v.OutgoingRetries
	s.IncrementalRetries += v.IncrementalRetries
	s.DiscardedEncryptions += v.DiscardedEncryptions
	s.DiscardedPlans += v.DiscardedPlans
	s.SessionRows += v.SessionRows
	s.StanzaBytes += v.StanzaBytes
	s.HashMismatches += v.HashMismatches
	s.Attempts += v.Attempts
	s.Complete += v.Complete
	s.Failed += v.Failed
	s.Partial += v.Partial
	s.Repeated += v.Repeated
	s.Devices += v.Devices
	s.Encrypted += v.Encrypted
	s.CipherErrors += v.CipherErrors
	s.Commits += v.Commits
	s.SQLPayloadBytes += v.SQLPayloadBytes
	s.SQLSamples += v.SQLSamples
	s.AfterWelcome += v.AfterWelcome
	s.SocketSamples += v.SocketSamples
	s.AckSamples += v.AckSamples
	s.ToSocket += v.ToSocket
	s.ToACK += v.ToACK
	s.Groups += v.Groups
	s.Recovering += v.Recovering
	s.Stuck += v.Stuck
	for i, n := range v.Latency {
		s.Latency[i] += n
	}
	for i, n := range v.Reasons {
		s.Reasons[i] += n
	}
	for i, n := range v.Stages {
		s.Stages[i] += n
	}
	s.Skipped += v.Skipped
	s.Incremental += v.Incremental
	s.SavedPayload += v.SavedPayload
	s.Recovered += v.Recovered
}

func (o *SKDMObserver) invalidateEvidence(j types.JID) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.invalidateLocked(j)
}
func (o *SKDMObserver) invalidateLocked(j types.JID) {
	o.invalidateFenceLocked(j)
	if j.IsEmpty() {
		o.epoch++
		for key, group := range o.groups {
			if group.baseline.evidence != nil {
				o.stats.FullyInvalidated++
				group.stats.FullyInvalidated++
			}
			group.baseline = skdmBaseline{}
			o.save(key, group)
		}
	} else if g, ok := o.groups[j]; ok {
		g.invalidatedAt = time.Now()
		if g.baseline.evidence != nil {
			o.stats.FullyInvalidated++
			g.stats.FullyInvalidated++
		}
		g.baseline = skdmBaseline{}
		o.save(j, g)
	} else {
		// A first full distribution may already be waiting for ACK before its group is admitted.
		o.admissions++
	}
}

// A matching server response is a delivery hypothesis only. An omitted phash
// is permitted; a malformed or explicitly different hash is never accepted.
func eligibleSKDMAck(node *waBinary.Node, id, localHash string) bool {
	if node == nil || node.Tag != "ack" || localHash == "" {
		return false
	}
	a := node.AttrGetter()
	if a.String("class") != "message" || a.String("id") != id || a.OptionalInt("error") != 0 {
		return false
	}
	if _, present := node.Attrs["phash"]; present && a.String("phash") != localHash {
		return false
	}
	return a.OK()
}

func (o *SKDMObserver) countRetry(j types.JID, outgoing bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	mode, _ := o.mode(j)
	if mode == "off" {
		return
	}
	g, ok := o.groups[j]
	if outgoing {
		o.stats.OutgoingRetries++
		g.stats.OutgoingRetries++
	} else {
		o.stats.RepeatRetries++
		g.stats.RepeatRetries++
	}
	if ok {
		o.groups[j] = g
	}
}

func (o *SKDMObserver) redundant(j types.JID) {
	o.mu.Lock()
	defer o.mu.Unlock()
	mode, _ := o.mode(j)
	if mode == "off" {
		return
	}
	o.stats.Avoided++
	if g, ok := o.groups[j]; ok {
		g.stats.Avoided++
		o.groups[j] = g
	}
}

// Both namespaces are required to prove that a tracked group is unrelated.
// Fence admissions spanning the cache update even for groups without a baseline.
func (o *SKDMObserver) deviceChange(pn, lid types.JID, exact bool, count bool) {
	if pn.Server != types.DefaultUserServer || lid.Server != types.HiddenUserServer || pn.User == "" || lid.User == "" {
		if count {
			o.incident(types.EmptyJID, skdmDevice)
		} else {
			o.invalidateEvidence(types.EmptyJID)
		}
		return
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	o.admissions++
	o.unscopedAdmissions++
	if count {
		o.stats.Reasons[skdmDevice]++
	}
	for j, g := range o.groups {
		e := g.baseline.evidence
		if e == nil {
			continue
		}
		if exact {
			for _, d := range []types.JID{pn, lid} {
				if _, ok := e.devices[d]; ok {
					redundant := e.floor[d] == e.count && !e.devices[d]
					e.revoke(d)
					g.invalidatedAt = time.Now()
					if count {
						g.stats.Reasons[skdmDevice]++
						if redundant {
							o.stats.Avoided++
							g.stats.Avoided++
						} else {
							g.stats.SelectivelyInvalidated++
							o.stats.SelectivelyInvalidated++
						}
					}
					o.groups[j] = g
				}
			}
			// A newly linked device is absent from the old list. Fence an in-flight
			// selection for its user even when there was no evidence to revoke.
		}
		for d := range e.devices {
			if d.ToNonAD() != pn.ToNonAD() && d.ToNonAD() != lid.ToNonAD() {
				continue
			}
			if exact {
				g.invalidatedAt = time.Now()
				o.groups[j] = g
			} else {
				o.invalidateLocked(j)
				g = o.groups[j]
				g.reason = skdmDevice
				g.incident = time.Now()
				if count {
					g.stats.Reasons[skdmDevice]++
				}
				o.save(j, g)
			}
			break
		}
	}
}

// clearUntrustedIdentity deletes exactly one Signal address. Its wire JID can
// belong to the other namespace, so use the address actually used to encrypt.
func (o *SKDMObserver) signalChange(address string, count bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.admissions++
	o.unscopedAdmissions++
	if count {
		o.stats.Reasons[skdmIdentity]++
	}
	for j, g := range o.groups {
		d, ok := g.baseline.signalDevices[address]
		if !ok || g.baseline.evidence == nil {
			continue
		}
		g.baseline.evidence.revoke(d)
		g.invalidatedAt = time.Now()
		if count {
			g.stats.Reasons[skdmIdentity]++
			g.stats.SelectivelyInvalidated++
			o.stats.SelectivelyInvalidated++
		}
		o.groups[j] = g
	}
}

// Classify parsed requests independently of retry processing, which can fail
// before reaching the resend counter. The bounded history is diagnostic only.
func (o *SKDMObserver) classifyRetry(r *events.Receipt, id string, n int, at time.Time) {
	o.mu.Lock()
	defer o.mu.Unlock()
	g, ok := o.groups[r.Chat]
	if !ok {
		return
	}
	h := sha256.Sum256([]byte(fmt.Sprintf("%q/%d/%d/%q/%d/%d", r.Sender.String(), r.Sender.RawAgent, r.Sender.Integrator, id, n, at.Unix())))
	if slices.Contains(g.retries[:], h) {
		o.stats.DuplicateRetries++
		g.stats.DuplicateRetries++
	} else {
		g.retries[g.retryCursor] = h
		g.retryCursor = (g.retryCursor + 1) % len(g.retries)
	}
	if !g.firstSend.IsZero() && at.Unix() < g.firstSend.Unix() {
		o.stats.EarlierRetries++
		g.stats.EarlierRetries++
	}
	o.groups[r.Chat] = g
}

func sameSKDMDevices(a, b []types.JID) bool {
	if slices.Equal(a, b) {
		return true
	}
	if len(a) != len(b) {
		return false
	}
	counts := make(map[types.JID]int, len(a))
	for _, d := range a {
		counts[d]++
	}
	for _, d := range b {
		if counts[d] == 0 {
			return false
		}
		counts[d]--
	}
	return true
}

// En modo ACK, todo dispositivo de una distribución completa con ACK cuenta como confirmado.
func skdmTrustACK(e *skdmReceiptEvidence[types.JID]) *skdmReceiptEvidence[types.JID] {
	if e != nil && skdmAckEvidence() {
		for d := range e.devices {
			e.devices[d] = true
		}
	}
	return e
}

func (o *SKDMObserver) rememberIncrementalLocked(id string) {
	if o.incSeen == nil {
		o.incSeen = make(map[string]struct{}, len(o.incRing))
	}
	if old := o.incRing[o.incCursor]; old != "" {
		delete(o.incSeen, old)
	}
	o.incRing[o.incCursor] = id
	o.incSeen[id] = struct{}{}
	o.incCursor = (o.incCursor + 1) % len(o.incRing)
}

func (o *SKDMObserver) seenIncrementalLocked(ids []string) bool {
	for _, id := range ids {
		if _, ok := o.incSeen[id]; ok {
			return true
		}
	}
	return false
}
