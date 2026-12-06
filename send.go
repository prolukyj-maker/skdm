// Copyright (c) 2022 Tulir Asokan
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package whatsmeow

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/libsignal/groups"
	"go.mau.fi/libsignal/keys/prekey"
	"go.mau.fi/libsignal/protocol"
	"go.mau.fi/libsignal/session"
	"go.mau.fi/libsignal/signalerror"
	"go.mau.fi/util/random"
	"google.golang.org/protobuf/proto"

	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/proto/waAICommon"
	"go.mau.fi/whatsmeow/proto/waCommon"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
)

const WebMessageIDPrefix = "3EB0"

// GenerateMessageID generates a random string that can be used as a message ID on WhatsApp.
//
//	msgID := cli.GenerateMessageID()
//	cli.SendMessage(context.Background(), targetJID, &waE2E.Message{...}, whatsmeow.SendRequestExtra{ID: msgID})
func (cli *Client) GenerateMessageID() types.MessageID {
	if cli != nil && cli.MessengerConfig != nil {
		return types.MessageID(strconv.FormatInt(GenerateFacebookMessageID(), 10))
	}
	data := make([]byte, 8, 8+20+16)
	binary.BigEndian.PutUint64(data, uint64(time.Now().Unix()))
	ownID := cli.getOwnID()
	if !ownID.IsEmpty() {
		data = append(data, []byte(ownID.User)...)
		data = append(data, []byte("@c.us")...)
	}
	data = append(data, random.Bytes(16)...)
	hash := sha256.Sum256(data)
	return WebMessageIDPrefix + strings.ToUpper(hex.EncodeToString(hash[:9]))
}

func GenerateFacebookMessageID() int64 {
	const randomMask = (1 << 22) - 1
	return (time.Now().UnixMilli() << 22) | (int64(binary.BigEndian.Uint32(random.Bytes(4))) & randomMask)
}

// GenerateMessageID generates a random string that can be used as a message ID on WhatsApp.
//
//	msgID := whatsmeow.GenerateMessageID()
//	cli.SendMessage(context.Background(), targetJID, &waE2E.Message{...}, whatsmeow.SendRequestExtra{ID: msgID})
//
// Deprecated: WhatsApp web has switched to using a hash of the current timestamp, user id and random bytes. Use Client.GenerateMessageID instead.
func GenerateMessageID() types.MessageID {
	return WebMessageIDPrefix + strings.ToUpper(hex.EncodeToString(random.Bytes(8)))
}

type MessageDebugTimings struct {
	// SocketWrittenAt is the local end of the first successful socket write.
	// It does not establish server acceptance or recipient delivery.
	SocketWrittenAt time.Time
	LIDFetch        time.Duration
	Queue           time.Duration
	RecentMessage   time.Duration // registro para reintentos
	MessageSecret   time.Duration // persistencia del secreto saliente
	PrivacyToken    time.Duration // preparación del token antes del socket (DM)
	PostSocket      time.Duration // trabajo de DM después del socket y antes de esperar ACK

	Marshal         time.Duration
	GetParticipants time.Duration
	GetDevices      time.Duration
	DeviceLookup    DeviceLookupStats
	GroupEncrypt    time.Duration
	PeerEncrypt     time.Duration
	// Desglose de la distribución individual; no incluye claves ni identidades.
	PeerLIDMapping                             time.Duration
	PeerSessionLoad                            time.Duration
	PeerPreKeys                                time.Duration
	PeerCipher                                 time.Duration
	PeerSessionSave                            time.Duration
	PeerSessionSQL                             store.SessionWriteMetrics
	skdmBadACK                                 bool
	skdmStanzaBytes                            int
	skdmDiscardedEncrypted, skdmDiscardedPlans int
	skdmRejected                               [6]uint64
	skdmTopologyBlocks                         [12]uint64
	skdmAdmissions                             uint64
	skdmSignals                                map[string]types.JID
	skdmEpoch, skdmRevision                    uint64
	skdmChat                                   types.JID
	skdmDigest, skdmMembers                    [32]byte
	skdmCount, skdmPayload                     int
	skdmDevices                                []types.JID
	skdmOmitted                                map[types.JID]bool
	skdmID                                     types.MessageID
	skdmNoEvidence                             bool
	skdmEligible                               bool
	skdmStarted, skdmACK                       time.Time
	skdmPreparedAt                             time.Time
	skdmFence                                  *skdmSendFence
	skdmNotPrepared                            bool
	skdmMismatch                               bool
	skdmTopology                               string
	skdmGeneration                             [32]byte
	skdmIteration                              uint32
	NodePreparation                            time.Duration
	PeerErrors                                 int
	PeerDevices                                int
	PeerEncrypted                              int
	PeerMissingSessions                        int
	PeerParallelDevices                        int
	PeerCipherWorkers                          int
	SKDCandidates                              int
	SKDSkipped                                 int
	SKDMode                                    string

	Send  time.Duration
	Resp  time.Duration
	Retry time.Duration
}

func (mdt MessageDebugTimings) MarshalZerologObject(evt *zerolog.Event) {
	if mdt.LIDFetch != 0 {
		evt.Dur("lid_fetch", mdt.LIDFetch)
	}
	evt.Dur("queue", mdt.Queue)
	evt.Dur("marshal", mdt.Marshal)
	if mdt.GetParticipants != 0 {
		evt.Dur("get_participants", mdt.GetParticipants)
	}
	evt.Dur("get_devices", mdt.GetDevices)
	if d := mdt.DeviceLookup; d.Hits+d.Misses > 0 || d.LockWait > 0 {
		evt.Int("device_cache_hits", d.Hits).Int("device_cache_misses", d.Misses).Int("device_fetches", d.Fetches).Int("device_requested", d.Requested).Dur("device_lock_wait", d.LockWait).Dur("device_gate_wait", d.GateWait).Dur("device_mapping_wait", d.MappingWait).Dur("device_network", d.Network)
	}
	if mdt.GroupEncrypt != 0 {
		evt.Dur("group_encrypt", mdt.GroupEncrypt)
	}
	evt.Dur("peer_encrypt", mdt.PeerEncrypt)
	if mdt.PeerDevices > 0 {
		evt.Int("peer_devices", mdt.PeerDevices).Int("peer_encrypted", mdt.PeerEncrypted).Int("peer_missing_sessions", mdt.PeerMissingSessions)
		evt.Int("peer_parallel_devices", mdt.PeerParallelDevices).Int("peer_cipher_workers", mdt.PeerCipherWorkers)
		evt.Dur("peer_lid_mapping", mdt.PeerLIDMapping).Dur("peer_session_load", mdt.PeerSessionLoad).Dur("peer_prekeys", mdt.PeerPreKeys).Dur("peer_cipher", mdt.PeerCipher).Dur("peer_session_save", mdt.PeerSessionSave)
	}
	if mdt.SKDMode != "" {
		evt.Str("skd_mode", mdt.SKDMode).Int("skd_candidates", mdt.SKDCandidates).Int("skd_skipped", mdt.SKDSkipped)
	}
	evt.Dur("send", mdt.Send)
	evt.Dur("resp", mdt.Resp)
	if mdt.Retry != 0 {
		evt.Dur("retry", mdt.Retry)
	}
}

type SendResponse struct {
	// Local time when the successful server acknowledgement was observed.
	AckReceivedAt time.Time

	// The message timestamp returned by the server
	Timestamp time.Time

	// The ID of the sent message
	ID types.MessageID

	// The server-specified ID of the sent message. Only present for newsletter messages.
	ServerID types.MessageServerID

	// Message handling duration, used for debugging
	DebugTimings MessageDebugTimings

	// The identity the message was sent with (LID or PN)
	// This is currently not reliable in all cases.
	Sender types.JID

	// The chat JID the message was actually sent to.
	Chat types.JID
}

// SendRequestExtra contains the optional parameters for SendMessage.
//
// By default, optional parameters don't have to be provided at all, e.g.
//
//	cli.SendMessage(ctx, to, message)
//
// When providing optional parameters, add a single instance of this struct as the last parameter:
//
//	cli.SendMessage(ctx, to, message, whatsmeow.SendRequestExtra{...})
//
// Trying to add multiple extra parameters will return an error.
type SendRequestExtra struct {
	// The message ID to use when sending. If this is not provided, a random message ID will be generated
	ID types.MessageID
	// JID of the bot to be invoked (optional)
	InlineBotJID types.JID
	// Should the message be sent as a peer message (protocol messages to your own devices, e.g. app state key requests)
	Peer bool
	// A timeout for the send request. Unlike timeouts using the context parameter, this only applies
	// to the actual response waiting and not preparing/encrypting the message.
	// Defaults to 75 seconds. The timeout can be disabled by using a negative value.
	Timeout time.Duration
	// When sending media to newsletters, the Handle field returned by the file upload.
	MediaHandle string

	Meta *types.MsgMetaInfo
	// use this only if you know what you are doing
	AdditionalNodes *[]waBinary.Node

	CheckPermissions bool
}

// SendMessage sends the given message.
//
// This method will wait for the server to acknowledge the message before returning.
// The return value is the timestamp of the message from the server.
//
// Optional parameters like the message ID can be specified with the SendRequestExtra struct.
// Only one extra parameter is allowed, put all necessary parameters in the same struct.
//
// The message itself can contain anything you want (within the protobuf schema).
// e.g. for a simple text message, use the Conversation field:
//
//	cli.SendMessage(context.Background(), targetJID, &waE2E.Message{
//		Conversation: proto.String("Hello, World!"),
//	})
//
// Things like replies, mentioning users and the "forwarded" flag are stored in ContextInfo,
// which can be put in ExtendedTextMessage and any of the media message types.
//
// For uploading and sending media/attachments, see the Upload method.
//
// For other message types, you'll have to figure it out yourself. Looking at the protobuf schema
// in binary/proto/def.proto may be useful to find out all the allowed fields. Printing the RawMessage
// field in incoming message events to figure out what it contains is also a good way to learn how to
// send the same kind of message.
func (cli *Client) SendMessage(ctx context.Context, to types.JID, message *waE2E.Message, extra ...SendRequestExtra) (resp SendResponse, err error) {
	if cli == nil {
		err = ErrClientIsNil
		return
	}
	var finishSKDM func()
	if to.Server == types.GroupServer {
		resp.DebugTimings.SKDMode, resp.DebugTimings.skdmRevision = cli.SKDM.mode(to)
		if resp.DebugTimings.SKDMode != "off" {
			started := time.Now()
			cli.SKDM.mu.Lock()
			resp.DebugTimings.skdmEpoch = cli.SKDM.epoch
			resp.DebugTimings.skdmAdmissions = cli.SKDM.admissions
			cli.SKDM.mu.Unlock()
			resp.DebugTimings.skdmStarted = started
			resp.DebugTimings.skdmNotPrepared = true
			finishSKDM = sync.OnceFunc(func() {
				cli.SKDM.record(to, resp.DebugTimings, time.Since(started), err != nil)
				// No per-device evidence should escape into application telemetry.
				resp.DebugTimings.skdmSignals = nil
				resp.DebugTimings.skdmDevices = nil
				resp.DebugTimings.skdmOmitted = nil
				resp.DebugTimings.skdmID = ""
				resp.DebugTimings.skdmFence = nil
			})
			defer finishSKDM()
		}
	}
	var req SendRequestExtra
	if len(extra) > 1 {
		err = errors.New("only one extra parameter may be provided to SendMessage")
		return
	} else if len(extra) == 1 {
		req = extra[0]
	}
	if to.Device > 0 && !req.Peer {
		err = ErrRecipientADJID
		return
	}
	ownID := cli.getOwnID()
	if ownID.IsEmpty() {
		err = ErrNotLoggedIn
		return
	}

	if req.Timeout == 0 {
		req.Timeout = defaultRequestTimeout
	}
	autoID := len(req.ID) == 0
	// Caller-provided IDs may be reused. Never bind experimental evidence to them.
	resp.DebugTimings.skdmNoEvidence = !autoID
	if autoID {
		req.ID = cli.GenerateMessageID()
	}
	if to.Server == types.NewsletterServer {
		// TODO somehow deduplicate this with the code in sendNewsletter?
		if message.EditedMessage != nil {
			req.ID = types.MessageID(message.GetEditedMessage().GetMessage().GetProtocolMessage().GetKey().GetID())
		} else if message.ProtocolMessage != nil && message.ProtocolMessage.GetType() == waE2E.ProtocolMessage_REVOKE {
			req.ID = types.MessageID(message.GetProtocolMessage().GetKey().GetID())
		}
	}
	resp.ID = req.ID

	isInlineBotMode := false

	if !req.InlineBotJID.IsEmpty() {
		if !req.InlineBotJID.IsBot() {
			err = ErrInvalidInlineBotID
			return
		}
		isInlineBotMode = true
	}

	isBotMode := isInlineBotMode || to.IsBot()
	needsMessageSecret := isBotMode || cli.shouldIncludeReportingToken(message)
	var extraParams nodeExtraParams

	if needsMessageSecret {
		if message.MessageContextInfo == nil {
			message.MessageContextInfo = &waE2E.MessageContextInfo{}
		}
		if message.MessageContextInfo.MessageSecret == nil {
			message.MessageContextInfo.MessageSecret = random.Bytes(32)
		}
	}

	if isBotMode {
		if message.MessageContextInfo.BotMetadata == nil {
			personaID := "867051314767696$760019659443059"
			if to == types.MuseJID {
				personaID = "1807055946647697$1"
			}
			message.MessageContextInfo.BotMetadata = &waAICommon.BotMetadata{
				PersonaID: new(personaID),
			}
		}

		if isInlineBotMode {
			// inline mode specific code
			messageSecret := message.GetMessageContextInfo().GetMessageSecret()
			message = &waE2E.Message{
				BotInvokeMessage: &waE2E.FutureProofMessage{
					Message: &waE2E.Message{
						ExtendedTextMessage: message.ExtendedTextMessage,
						MessageContextInfo: &waE2E.MessageContextInfo{
							BotMetadata: message.MessageContextInfo.BotMetadata,
						},
					},
				},
				MessageContextInfo: message.MessageContextInfo,
			}

			botMessage := &waE2E.Message{
				BotInvokeMessage: message.BotInvokeMessage,
				MessageContextInfo: &waE2E.MessageContextInfo{
					BotMetadata:      message.MessageContextInfo.BotMetadata,
					BotMessageSecret: applyBotMessageHKDF(messageSecret),
				},
			}

			messagePlaintext, _, marshalErr := marshalMessage(req.InlineBotJID, botMessage)
			if marshalErr != nil {
				err = marshalErr
				return
			}

			var participantNodes []waBinary.Node
			participantNodes, _, err = cli.encryptMessageForDevices(ctx, []types.JID{req.InlineBotJID}, resp.ID, messagePlaintext, nil, waBinary.Attrs{})
			if err != nil {
				return
			}
			extraParams.botNode = &waBinary.Node{
				Tag:     "bot",
				Attrs:   nil,
				Content: participantNodes,
			}
		}
	}

	var groupParticipants []types.JID
	var cachedData *groupMetaCache
	if to.Server == types.BroadcastServer {
		start := time.Now()
		groupParticipants, err = cli.getBroadcastListParticipants(ctx, to)
		if err != nil {
			err = fmt.Errorf("failed to get broadcast list members: %w", err)
			return
		}
		resp.DebugTimings.GetParticipants = time.Since(start)
	} else if to.Server == types.HiddenUserServer {
		ownID = cli.getOwnLID()
		start := time.Now()
		extraParams.peerRecipientPN, err = cli.Store.LIDs.GetPNForLID(ctx, to)
		resp.DebugTimings.LIDFetch = time.Since(start)
		if err != nil {
			cli.Log.Warnf("Failed to get peer recipient PN for %s: %v", to, err)
		}
	} else if to.Server == types.BotServer {
		ownID = cli.getOwnLID()
	} else if to.Server == types.DefaultUserServer && !req.Peer {
		start := time.Now()
		var toLID types.JID
		toLID, err = cli.Store.LIDs.GetLIDForPN(ctx, to)
		if err != nil {
			err = fmt.Errorf("failed to get LID for PN %s: %w", to, err)
			return
		} else if toLID.IsEmpty() {
			var info map[types.JID]types.UserInfo
			cli.Log.Debugf("LID for %s not found, fetching user info", to)
			info, err = cli.GetUserInfo(ctx, []types.JID{to})
			if err != nil {
				err = fmt.Errorf("failed to get user info for %s to fill LID cache: %w", to, err)
				return
			} else if toLID = info[to].LID; toLID.IsEmpty() {
				err = fmt.Errorf("%w: no LID found for %s from server", ErrRecipientNotOnWhatsApp, to)
				return
			}
		}
		resp.DebugTimings.LIDFetch = time.Since(start)
		cli.Log.Debugf("Replacing SendMessage destination with LID %s -> %s", to, toLID)
		extraParams.peerRecipientPN = to
		to = toLID
		ownID = cli.getOwnLID()
	}
	if req.Meta != nil {
		extraParams.metaNode = &waBinary.Node{
			Tag:   "meta",
			Attrs: waBinary.Attrs{},
		}
		if req.Meta.DeprecatedLIDSession != nil {
			extraParams.metaNode.Attrs["deprecated_lid_session"] = *req.Meta.DeprecatedLIDSession
		}
		if req.Meta.ThreadMessageID != "" {
			extraParams.metaNode.Attrs["thread_msg_id"] = req.Meta.ThreadMessageID
			extraParams.metaNode.Attrs["thread_msg_sender_jid"] = req.Meta.ThreadMessageSenderJID
		}
	}

	if req.AdditionalNodes != nil {
		extraParams.additionalNodes = req.AdditionalNodes
	}

	resp.Sender = ownID
	resp.Chat = to

	// Warm metadata before reserving the client-wide encryption/send turn.
	// Never use this snapshot for encryption: the group may change while queued.
	// getCachedGroupData coalesces cold lookups for the same group.
	if to.Server == types.GroupServer {
		start := time.Now()
		warmData, warmErr := cli.getCachedGroupData(ctx, to)
		resp.DebugTimings.GetParticipants = time.Since(start)
		if warmErr != nil {
			err = fmt.Errorf("failed to get group members: %w", warmErr)
			return
		}
		// USync can be slow. Warm only on a cold device list, outside the
		// encryption turn. Never reuse the returned list for the actual send.
		// Respect permission checks before speculative device queries.
		start = time.Now()
		if !req.CheckPermissions && cli.hasColdGroupDevices(warmData.Members, &resp.DebugTimings.DeviceLookup) {
			_, warmErr = cli.getUserDevicesMeasured(ctx, warmData.Members, &resp.DebugTimings.DeviceLookup)
			if ctx.Err() != nil {
				resp.DebugTimings.GetDevices = time.Since(start)
				err = ctx.Err()
				return
			}
			// A failed warm-up is not authoritative: membership may have
			// changed. Let the regular lookup decide with its new snapshot.
			if warmErr != nil {
				cli.Log.Debugf("Device warm-up failed: %v", warmErr)
			}
		}
		resp.DebugTimings.GetDevices = time.Since(start)
	}

	start := time.Now()
	// Sending multiple messages at a time can cause weird issues and makes it harder to retry safely
	// This is also required for the session prefetching that makes group sends faster
	// (everything will explode if you send a message to the same user twice in parallel)
	class := sendNormal
	if message.GetProtocolMessage() != nil && message.GetProtocolMessage().GetType() == waE2E.ProtocolMessage_REVOKE {
		class = sendUrgent
	} else if message.GetReactionMessage() != nil || isBackgroundSend(ctx) {
		class = sendReaction
	}
	earlyRelease := releaseTurnAtSocket()
	chatAckKey := to.ToNonAD().String()
	err = cli.messageSendLock.acquireEligible(ctx, chatAckKey, class, earlyRelease)
	resp.DebugTimings.Queue = time.Since(start)
	if err != nil {
		return
	}
	// El turno se suelta una sola vez: justo después de escribir en el socket
	// (si releaseTurnAtSocket) o, en cualquier otro caso, al salir de la función.
	var releaseTurnOnce sync.Once
	releaseTurn := func() { releaseTurnOnce.Do(cli.messageSendLock.release) }
	defer releaseTurn()
	if finishSKDM != nil {
		defer finishSKDM()
	}

	// Read group membership after queueing so a welcome or leave processed
	// while this message waited is reflected in its recipient list.
	if to.Server == types.GroupServer {
		if finishSKDM != nil {
			cli.SKDM.prepare(to, &resp.DebugTimings)
		}
		start := time.Now()
		cachedData, err = cli.getCachedGroupData(ctx, to)
		if err != nil {
			err = fmt.Errorf("failed to get group members: %w", err)
			return
		}
		groupParticipants = cachedData.Members
		// TODO this is fairly hacky, is there a proper way to determine which identity the message is sent with?
		if cachedData.AddressingMode == types.AddressingModeLID {
			ownID = cli.getOwnLID()
			extraParams.addressingMode = types.AddressingModeLID
		} else if cachedData.CommunityAnnouncementGroup && req.Meta != nil {
			ownID = cli.getOwnLID()
			// Why is this set to PN?
			extraParams.addressingMode = types.AddressingModePN
		}
		resp.DebugTimings.GetParticipants += time.Since(start)
		resp.Sender = ownID
	}

	// Peer message retries aren't implemented yet
	if !req.Peer {
		start := time.Now()
		err = cli.addRecentMessage(ctx, to, req.ID, message, nil)
		resp.DebugTimings.RecentMessage = time.Since(start)
		if err != nil {
			return
		}
	}

	if to.Server == types.GroupServer || to.Server == types.BroadcastServer {
		if backend, ok := cli.Store.SenderKeys.(store.GroupSendBatchStore); ok {
			extraParams.groupBatch = backend.NewGroupSendBatch(ctx, cli.Store.Sessions, to.String(), cli.getOwnLID().SignalAddress().String())
		}
	}
	secret := message.GetMessageContextInfo().GetMessageSecret()
	var stagedSecret bool
	if secret != nil && extraParams.groupBatch != nil {
		stagedSecret = extraParams.groupBatch.StageSecret(cli.Store.MsgSecrets, store.MessageSecretInsert{Chat: to, Sender: ownID, ID: req.ID, Secret: secret})
	}
	if secret != nil && !stagedSecret {
		start := time.Now()
		err = cli.Store.MsgSecrets.PutMessageSecret(ctx, to, ownID, req.ID, secret)
		resp.DebugTimings.MessageSecret = time.Since(start)
		if err != nil {
			return resp, fmt.Errorf("failed to persist outgoing message secret: %w", err)
		}
		cli.Log.Debugf("Stored message secret key for outgoing message %s", req.ID)
	}

	if req.CheckPermissions && !cachedData.CanSend(ownID, message) {
		return resp, ErrNoPermissionInGroup
	}

	respChan := cli.waitResponse(req.ID)
	var phash string
	var data []byte
	switch to.Server {
	case types.GroupServer, types.BroadcastServer:
		phash, data, err = cli.sendGroup(ctx, ownID, to, groupParticipants, req.ID, message, &resp.DebugTimings, extraParams, cli.sendCheckedMessageNode)
	case types.DefaultUserServer, types.BotServer, types.HiddenUserServer:
		if req.Peer {
			data, err = cli.sendPeerMessage(ctx, to, req.ID, message, &resp.DebugTimings)
		} else {
			phash, data, err = cli.sendDM(ctx, ownID, to, req.ID, message, &resp.DebugTimings, extraParams)
		}
	case types.NewsletterServer:
		data, err = cli.sendNewsletter(ctx, to, req.ID, message, req.MediaHandle, &resp.DebugTimings)
	default:
		err = fmt.Errorf("%w %s", ErrUnknownServer, to.Server)
	}
	start = time.Now()
	if err != nil {
		cli.cancelResponse(req.ID, respChan)
		return
	}
	if earlyRelease {
		// Cifrado y COMMIT ya terminaron y la trama está escrita: el siguiente
		// envío (de otro chat) puede prepararse mientras llega el ACK. Los
		// reintentos reenvían los mismos bytes y no tocan sesiones.
		var endChatAck func()
		releaseTurnOnce.Do(func() { endChatAck = cli.messageSendLock.releaseAwaitACK(chatAckKey) })
		defer endChatAck()
		// Publish the ACK/baseline before admitting another send to this chat.
		if finishSKDM != nil {
			defer finishSKDM()
		}
	}
	var respNode *waBinary.Node
	var timeoutChan <-chan time.Time
	if req.Timeout > 0 {
		timeoutChan = time.After(req.Timeout)
	} else {
		timeoutChan = make(<-chan time.Time)
	}
	select {
	case respNode = <-respChan:
	case <-timeoutChan:
		cli.cancelResponse(req.ID, respChan)
		err = ErrMessageTimedOut
		return
	case <-ctx.Done():
		cli.cancelResponse(req.ID, respChan)
		err = ctx.Err()
		return
	}
	responseAt := time.Now()
	resp.DebugTimings.Resp = responseAt.Sub(start)
	if isDisconnectNode(respNode) {
		resp.DebugTimings.skdmEligible = false
		// Delivery is ambiguous. An incremental frame cannot be replayed on a
		// new connection because its SKDM baseline belonged to the old socket.
		if resp.DebugTimings.SKDSkipped > 0 {
			return resp, ErrNotConnected
		}
		start = time.Now()
		respNode, err = cli.retryFrame(ctx, "message send", req.ID, data, respNode, req.Timeout)
		if errors.Is(err, ErrIQTimedOut) {
			err = ErrMessageTimedOut
		}
		responseAt = time.Now()
		resp.DebugTimings.Retry = responseAt.Sub(start)
		if err != nil {
			return
		}
	}
	ag := respNode.AttrGetter()
	resp.ServerID = types.MessageServerID(ag.OptionalInt("server_id"))
	resp.Timestamp = ag.UnixTime("t")
	if errorCode := ag.Int("error"); errorCode != 0 {
		err = fmt.Errorf("%w %d", ErrServerReturnedError, errorCode)
	} else {
		resp.AckReceivedAt = responseAt
		resp.DebugTimings.skdmACK = responseAt
		if !eligibleSKDMAck(respNode, req.ID, phash) {
			resp.DebugTimings.skdmBadACK = true
			resp.DebugTimings.skdmEligible = false
		}
	}
	expectedPHash := ag.OptionalString("phash")
	if len(expectedPHash) > 0 && phash != expectedPHash {
		cli.Log.Warnf("Server returned different participant list hash (%s != %s) when sending to %s. Some devices may not have received the message.", phash, expectedPHash, to)
		switch to.Server {
		case types.GroupServer:
			resp.DebugTimings.skdmMismatch = true
			cli.SKDM.incident(to, skdmMembership)
			cli.invalidateParticipantDevices(groupParticipants)
			cli.invalidateGroupCache(to)
			cli.recalentarGrupo(to)
		case types.BroadcastServer:
			// TODO do something
		case types.DefaultUserServer, types.HiddenUserServer, types.BotServer, types.HostedServer, types.HostedLIDServer:
			cli.userDevicesCacheLock.Lock()
			cli.userDevicesQueries.invalidar(to)
			delete(cli.userDevicesCache, to)
			cli.userDevicesCacheLock.Unlock()
		}
	}
	return
}

func (cli *Client) SendPeerMessage(ctx context.Context, message *waE2E.Message) (SendResponse, error) {
	ownID := cli.getOwnID().ToNonAD()
	if ownID.IsEmpty() {
		return SendResponse{}, ErrNotLoggedIn
	}
	return cli.SendMessage(ctx, ownID, message, SendRequestExtra{Peer: true})
}

// RevokeMessage deletes the given message from everyone in the chat.
//
// This method will wait for the server to acknowledge the revocation message before returning.
// The return value is the timestamp of the message from the server.
//
// Deprecated: This method is deprecated in favor of BuildRevoke
func (cli *Client) RevokeMessage(ctx context.Context, chat types.JID, id types.MessageID) (SendResponse, error) {
	return cli.SendMessage(ctx, chat, cli.BuildRevoke(chat, types.EmptyJID, id))
}

// BuildMessageKey builds a MessageKey object, which is used to refer to previous messages
// for things such as replies, revocations and reactions.
func (cli *Client) BuildMessageKey(chat, sender types.JID, id types.MessageID) *waCommon.MessageKey {
	key := &waCommon.MessageKey{
		FromMe:    new(true),
		ID:        new(id),
		RemoteJID: new(chat.String()),
	}
	if !sender.IsEmpty() && sender.User != cli.getOwnID().User && sender.User != cli.getOwnLID().User {
		key.FromMe = new(false)
		if chat.Server != types.DefaultUserServer && chat.Server != types.HiddenUserServer && chat.Server != types.MessengerServer {
			key.Participant = new(sender.ToNonAD().String())
		}
	}
	return key
}

// BuildRevoke builds a message revocation message using the given variables.
// The built message can be sent normally using Client.SendMessage.
//
// To revoke your own messages, pass your JID or an empty JID as the second parameter (sender).
//
//	resp, err := cli.SendMessage(context.Background(), chat, cli.BuildRevoke(chat, types.EmptyJID, originalMessageID)
//
// To revoke someone else's messages when you are group admin, pass the message sender's JID as the second parameter.
//
//	resp, err := cli.SendMessage(context.Background(), chat, cli.BuildRevoke(chat, senderJID, originalMessageID)
func (cli *Client) BuildRevoke(chat, sender types.JID, id types.MessageID) *waE2E.Message {
	return &waE2E.Message{
		ProtocolMessage: &waE2E.ProtocolMessage{
			Type: waE2E.ProtocolMessage_REVOKE.Enum(),
			Key:  cli.BuildMessageKey(chat, sender, id),
		},
	}
}

// BuildReaction builds a message reaction message using the given variables.
// The built message can be sent normally using Client.SendMessage.
//
//	resp, err := cli.SendMessage(context.Background(), chat, cli.BuildReaction(chat, senderJID, targetMessageID, "🐈️")
//
// Note that for newsletter messages, you need to use NewsletterSendReaction instead of BuildReaction + SendMessage.
func (cli *Client) BuildReaction(chat, sender types.JID, id types.MessageID, reaction string) *waE2E.Message {
	return &waE2E.Message{
		ReactionMessage: &waE2E.ReactionMessage{
			Key:               cli.BuildMessageKey(chat, sender, id),
			Text:              new(reaction),
			SenderTimestampMS: new(time.Now().UnixMilli()),
		},
	}
}

// BuildUnavailableMessageRequest builds a message to request the user's primary device to send
// the copy of a message that this client was unable to decrypt.
//
// The built message can be sent using Client.SendPeerMessage.
// The full response will come as a ProtocolMessage with type `PEER_DATA_OPERATION_REQUEST_RESPONSE_MESSAGE`.
// The response events will also be dispatched as normal *events.Message's with UnavailableRequestID set to the request message ID.
func (cli *Client) BuildUnavailableMessageRequest(chat, sender types.JID, id string) *waE2E.Message {
	return &waE2E.Message{
		ProtocolMessage: &waE2E.ProtocolMessage{
			Type: waE2E.ProtocolMessage_PEER_DATA_OPERATION_REQUEST_MESSAGE.Enum(),
			PeerDataOperationRequestMessage: &waE2E.PeerDataOperationRequestMessage{
				PeerDataOperationRequestType: waE2E.PeerDataOperationRequestType_PLACEHOLDER_MESSAGE_RESEND.Enum(),
				PlaceholderMessageResendRequest: []*waE2E.PeerDataOperationRequestMessage_PlaceholderMessageResendRequest{{
					MessageKey: cli.BuildMessageKey(chat, sender, id),
				}},
			},
		},
	}
}

// BuildHistorySyncRequest builds a message to request additional history from the user's primary device.
//
// The built message can be sent using Client.SendPeerMessage.
// The response will come as an *events.HistorySync with type `ON_DEMAND`.
//
// The response will contain to `count` messages immediately before the given message.
// The recommended number of messages to request at a time is 50.
func (cli *Client) BuildHistorySyncRequest(lastKnownMessageInfo *types.MessageInfo, count int) *waE2E.Message {
	return &waE2E.Message{
		ProtocolMessage: &waE2E.ProtocolMessage{
			Type: waE2E.ProtocolMessage_PEER_DATA_OPERATION_REQUEST_MESSAGE.Enum(),
			PeerDataOperationRequestMessage: &waE2E.PeerDataOperationRequestMessage{
				PeerDataOperationRequestType: waE2E.PeerDataOperationRequestType_HISTORY_SYNC_ON_DEMAND.Enum(),
				HistorySyncOnDemandRequest: &waE2E.PeerDataOperationRequestMessage_HistorySyncOnDemandRequest{
					ChatJID:          new(lastKnownMessageInfo.Chat.String()),
					OldestMsgID:      new(lastKnownMessageInfo.ID),
					OldestMsgFromMe:  new(lastKnownMessageInfo.IsFromMe),
					OnDemandMsgCount: new(int32(count)),
					// Despite the field name saying "MS", this is actually supposed to contain seconds
					OldestMsgTimestampMS: new(lastKnownMessageInfo.Timestamp.Unix()),
				},
			},
		},
	}
}

// EditWindow specifies how long a message can be edited for after it was sent.
const EditWindow = 20 * time.Minute

// BuildEdit builds a message edit message using the given variables.
// The built message can be sent normally using Client.SendMessage.
//
//	resp, err := cli.SendMessage(context.Background(), chat, cli.BuildEdit(chat, originalMessageID, &waE2E.Message{
//		Conversation: proto.String("edited message"),
//	})
func (cli *Client) BuildEdit(chat types.JID, id types.MessageID, newContent *waE2E.Message) *waE2E.Message {
	return &waE2E.Message{
		EditedMessage: &waE2E.FutureProofMessage{
			Message: &waE2E.Message{
				ProtocolMessage: &waE2E.ProtocolMessage{
					Key: &waCommon.MessageKey{
						FromMe:    new(true),
						ID:        new(id),
						RemoteJID: new(chat.String()),
					},
					Type:          waE2E.ProtocolMessage_MESSAGE_EDIT.Enum(),
					EditedMessage: newContent,
					TimestampMS:   new(time.Now().UnixMilli()),
				},
			},
		},
	}
}

const (
	DisappearingTimerOff     = time.Duration(0)
	DisappearingTimer24Hours = 24 * time.Hour
	DisappearingTimer7Days   = 7 * 24 * time.Hour
	DisappearingTimer90Days  = 90 * 24 * time.Hour
)

// ParseDisappearingTimerString parses common human-readable disappearing message timer strings into Duration values.
// If the string doesn't look like one of the allowed values (0, 24h, 7d, 90d), the second return value is false.
func ParseDisappearingTimerString(val string) (time.Duration, bool) {
	switch strings.ReplaceAll(strings.ToLower(val), " ", "") {
	case "0d", "0h", "0s", "0", "off":
		return DisappearingTimerOff, true
	case "1day", "day", "1d", "1", "24h", "24", "86400s", "86400":
		return DisappearingTimer24Hours, true
	case "1week", "week", "7d", "7", "168h", "168", "604800s", "604800":
		return DisappearingTimer7Days, true
	case "3months", "3m", "3mo", "90d", "90", "2160h", "2160", "7776000s", "7776000":
		return DisappearingTimer90Days, true
	default:
		return 0, false
	}
}

// SetDisappearingTimer sets the disappearing timer in a chat. Both private chats and groups are supported, but they're
// set with different methods.
//
// Note that while this function allows passing non-standard durations, official WhatsApp apps will ignore those,
// and in groups the server will just reject the change. You can use the DisappearingTimer<Duration> constants for convenience.
//
// In groups, the server will echo the change as a notification, so it'll show up as a *events.GroupInfo update.
func (cli *Client) SetDisappearingTimer(ctx context.Context, chat types.JID, timer time.Duration, settingTS time.Time) (err error) {
	switch chat.Server {
	case types.DefaultUserServer, types.HiddenUserServer:
		if settingTS.IsZero() {
			settingTS = time.Now()
		}
		_, err = cli.SendMessage(ctx, chat, &waE2E.Message{
			ProtocolMessage: &waE2E.ProtocolMessage{
				Type:                      waE2E.ProtocolMessage_EPHEMERAL_SETTING.Enum(),
				EphemeralExpiration:       new(uint32(timer.Seconds())),
				EphemeralSettingTimestamp: new(settingTS.Unix()),
			},
		})
	case types.GroupServer:
		if timer == 0 {
			_, err = cli.sendGroupIQ(ctx, iqSet, chat, waBinary.Node{Tag: "not_ephemeral"})
		} else {
			_, err = cli.sendGroupIQ(ctx, iqSet, chat, waBinary.Node{
				Tag: "ephemeral",
				Attrs: waBinary.Attrs{
					"expiration": strconv.Itoa(int(timer.Seconds())),
				},
			})
			if errors.Is(err, ErrIQBadRequest) {
				err = wrapIQError(ErrInvalidDisappearingTimer, err)
			}
		}
	default:
		err = fmt.Errorf("can't set disappearing time in a %s chat", chat.Server)
	}
	return
}

// Length-prefix variable fields so a delimiter inside a JID cannot alias
// another tuple. Reuse the buffer across participants in the same digest.
func appendSKDMJID(buf []byte, d types.JID) []byte {
	buf = binary.AppendUvarint(buf, uint64(len(d.User)))
	buf = append(buf, d.User...)
	buf = binary.AppendUvarint(buf, uint64(len(d.Server)))
	buf = append(buf, d.Server...)
	buf = append(buf, d.RawAgent)
	buf = binary.BigEndian.AppendUint16(buf, d.Device)
	return binary.BigEndian.AppendUint16(buf, d.Integrator)
}

func skdmSortedIndexes(devices []types.JID) []int {
	order := make([]int, len(devices))
	for i := range order {
		order[i] = i
	}
	slices.SortFunc(order, func(i, j int) int {
		a, b := devices[i], devices[j]
		return cmp.Or(cmp.Compare(a.User, b.User), cmp.Compare(a.Server, b.Server), cmp.Compare(a.Device, b.Device), cmp.Compare(a.RawAgent, b.RawAgent), cmp.Compare(a.Integrator, b.Integrator))
	})
	return order
}

func participantListHashV2(participants []types.JID) string {
	participantsStrings := make([]string, len(participants))
	for i, part := range participants {
		participantsStrings[i] = part.ADString()
	}

	sort.Strings(participantsStrings)
	hash := sha256.Sum256([]byte(strings.Join(participantsStrings, "")))
	return fmt.Sprintf("2:%s", base64.RawStdEncoding.EncodeToString(hash[:6]))
}

func (cli *Client) sendNewsletter(
	ctx context.Context,
	to types.JID,
	id types.MessageID,
	message *waE2E.Message,
	mediaID string,
	timings *MessageDebugTimings,
) ([]byte, error) {
	attrs := waBinary.Attrs{
		"to":   to,
		"id":   id,
		"type": getTypeFromMessage(message),
	}
	if mediaID != "" {
		attrs["media_id"] = mediaID
	}
	if message.EditedMessage != nil {
		attrs["edit"] = string(types.EditAttributeAdminEdit)
		message = message.GetEditedMessage().GetMessage().GetProtocolMessage().GetEditedMessage()
	} else if message.ProtocolMessage != nil && message.ProtocolMessage.GetType() == waE2E.ProtocolMessage_REVOKE {
		attrs["edit"] = string(types.EditAttributeAdminRevoke)
		message = nil
	}
	start := time.Now()
	plaintext, _, err := marshalMessage(to, message)
	timings.Marshal = time.Since(start)
	if err != nil {
		return nil, err
	}
	plaintextNode := waBinary.Node{
		Tag:     "plaintext",
		Content: plaintext,
		Attrs:   waBinary.Attrs{},
	}
	if message != nil {
		if mediaType := getMediaTypeFromMessage(message); mediaType != "" {
			plaintextNode.Attrs["mediatype"] = mediaType
		}
	}
	node := waBinary.Node{
		Tag:     "message",
		Attrs:   attrs,
		Content: []waBinary.Node{plaintextNode},
	}
	start = time.Now()
	data, err := cli.sendMessageNodeAndGetData(ctx, node)
	socketEnd := time.Now()
	timings.Send = socketEnd.Sub(start)
	if err == nil {
		timings.skdmStanzaBytes = len(data)
		timings.SocketWrittenAt = socketEnd
	}
	if err != nil {
		return nil, fmt.Errorf("failed to send message node: %w", err)
	}
	return data, nil
}

type nodeExtraParams struct {
	groupBatch      store.GroupSendBatch
	botNode         *waBinary.Node
	metaNode        *waBinary.Node
	additionalNodes *[]waBinary.Node
	addressingMode  types.AddressingMode
	peerRecipientPN types.JID
}

func (cli *Client) sendGroup(
	ctx context.Context,
	ownID,
	to types.JID,
	participants []types.JID,
	id types.MessageID,
	message *waE2E.Message,
	timings *MessageDebugTimings,
	extraParams nodeExtraParams,
	writeNode func(context.Context, waBinary.Node, func() error) ([]byte, error),
) (string, []byte, error) {
	start := time.Now()
	plaintext, _, err := marshalMessage(to, message)
	timings.Marshal = time.Since(start)
	if err != nil {
		return "", nil, err
	}

	start = time.Now()
	senderKeyName := protocol.NewSenderKeyName(to.String(), cli.getOwnLID().SignalAddress())
	groupStore := cli.Store
	if extraParams.groupBatch != nil {
		groupStore = &store.Device{SenderKeys: extraParams.groupBatch}
	}
	builder := groups.NewGroupSessionBuilder(groupStore, pbSerializer)
	signalSKDMessage, err := builder.Create(ctx, senderKeyName)
	if err != nil {
		return "", nil, fmt.Errorf("failed to create sender key distribution message to send %s to %s: %w", id, to, err)
	}
	serializedSKD := signalSKDMessage.Serialize()
	skdMessage := &waE2E.Message{
		SenderKeyDistributionMessage: &waE2E.SenderKeyDistributionMessage{
			GroupID:                             new(to.String()),
			AxolotlSenderKeyDistributionMessage: serializedSKD,
		},
	}
	skdPlaintext, err := proto.Marshal(skdMessage)
	if err != nil {
		return "", nil, fmt.Errorf("failed to marshal sender key distribution message to send %s to %s: %w", id, to, err)
	}

	cipher := groups.NewGroupCipher(builder, senderKeyName, groupStore)
	encrypted, err := cipher.Encrypt(ctx, padMessage(plaintext))
	if err != nil {
		return "", nil, fmt.Errorf("failed to encrypt group message to send %s to %s: %w", id, to, err)
	}
	ciphertext := encrypted.SignedSerialize()
	timings.GroupEncrypt = time.Since(start)

	if timings.SKDMode == "activo" || timings.SKDMode == "shadow" {
		timings.skdmGeneration, timings.skdmEligible = skdGeneration(signalSKDMessage.ID(), signalSKDMessage.SignatureKey().Serialize(), senderKeyName.Sender().String())
		if !timings.skdmEligible {
			timings.skdmTopologyBlocks[0]++
		}
		if cli.getOwnLID().IsEmpty() {
			timings.skdmTopologyBlocks[1]++
		}
		if timings.skdmNoEvidence {
			timings.skdmTopologyBlocks[2]++
		}
		timings.skdmEligible = timings.skdmEligible && !cli.getOwnLID().IsEmpty() && !timings.skdmNoEvidence
		timings.skdmIteration = signalSKDMessage.Iteration()
		h := sha256.New()
		var buf []byte
		for _, index := range skdmSortedIndexes(participants) {
			member := participants[index]
			buf = appendSKDMJID(buf[:0], member)
			h.Write(buf)
		}
		copy(timings.skdmMembers[:], h.Sum(nil))
		timings.skdmChat = to
		timings.skdmID = id
		timings.skdmPayload = len(skdPlaintext)
	}
	for {
		node, allDevices, err := cli.prepareMessageNode(
			ctx, to, id, message, participants, skdPlaintext, nil, timings, extraParams,
		)
		if err != nil {
			return "", nil, err
		}

		if timings.SKDMode == "activo" && timings.PeerErrors != 0 {
			return "", nil, fmt.Errorf("incomplete SKDM distribution: %d device encryption errors", timings.PeerErrors)
		}
		start = time.Now()
		phash := participantListHashV2(allDevices)
		if timings.SKDMode == "activo" || timings.SKDMode == "shadow" {
			timings.skdmTopology = phash
		}
		node.Attrs["phash"] = phash
		skMsg := waBinary.Node{
			Tag:     "enc",
			Content: ciphertext,
			Attrs:   waBinary.Attrs{"v": "2", "type": "skmsg"},
		}
		if mediaType := getMediaTypeFromMessage(message); mediaType != "" {
			skMsg.Attrs["mediatype"] = mediaType
		}
		node.Content = append(node.GetChildren(), skMsg)
		if cli.shouldIncludeReportingToken(message) && message.GetMessageContextInfo().GetMessageSecret() != nil {
			node.Content = append(node.GetChildren(), cli.getMessageReportingToken(plaintext, message, ownID, to, id))
		}

		timings.NodePreparation += time.Since(start)
		start = time.Now()
		var check func() error
		if timings.SKDSkipped > 0 {
			if timings.PeerEncrypted == 0 {
				quitarParticipantesVacios(node)
			}
			check = func() error {
				if !cli.SKDM.canSkip(to, timings) {
					return errSKDMBaselineChanged
				}
				return nil
			}
		}
		data, err := writeNode(ctx, *node, check)
		if errors.Is(err, errSKDMBaselineChanged) {
			// No socket write occurred. The group ratchet and secret are already
			// durable. Persist the full pairwise distribution in its own batch.
			extraParams.groupBatch = nil
			timings.skdmDiscardedPlans++
			timings.skdmDiscardedEncrypted += timings.PeerEncrypted
			timings.PeerEncrypted = 0
			timings.skdmEligible = false
			timings.skdmRejected[5] += uint64(timings.SKDSkipped)
			timings.SKDSkipped = 0
			timings.SKDCandidates = 0
			timings.skdmOmitted = nil
			timings.skdmDevices = nil
			// Never reuse this prepared ciphertext on a membership transition.
			if cli.SKDM.membershipChanged(timings) {
				return "", nil, errSKDMBaselineChanged
			}
			metadata, refreshErr := cli.getCachedGroupData(ctx, to)
			if refreshErr != nil {
				return "", nil, refreshErr
			}
			if !sameSKDMDevices(participants, metadata.Members) {
				return "", nil, errSKDMBaselineChanged
			}
			participants = metadata.Members
			continue
		}
		socketEnd := time.Now()
		timings.Send = socketEnd.Sub(start)
		if err == nil {
			timings.SocketWrittenAt = socketEnd
		}
		if err != nil {
			return "", nil, fmt.Errorf("failed to send message node: %w", err)
		}
		return phash, data, nil
	}
}

func (cli *Client) sendPeerMessage(
	ctx context.Context,
	to types.JID,
	id types.MessageID,
	message *waE2E.Message,
	timings *MessageDebugTimings,
) ([]byte, error) {
	node, err := cli.preparePeerMessageNode(ctx, to, id, message, timings)
	if err != nil {
		return nil, err
	}
	start := time.Now()
	data, err := cli.sendMessageNodeAndGetData(ctx, *node)
	socketEnd := time.Now()
	timings.Send = socketEnd.Sub(start)
	if err == nil {
		timings.SocketWrittenAt = socketEnd
	}
	if err != nil {
		return nil, fmt.Errorf("failed to send message node: %w", err)
	}
	return data, nil
}

func (cli *Client) sendDM(
	ctx context.Context,
	ownID,
	to types.JID,
	id types.MessageID,
	message *waE2E.Message,
	timings *MessageDebugTimings,
	extraParams nodeExtraParams,
) (string, []byte, error) {
	start := time.Now()
	messagePlaintext, deviceSentMessagePlaintext, err := marshalMessage(to, message)
	timings.Marshal = time.Since(start)
	if err != nil {
		return "", nil, err
	}

	recipientPlaintext := messagePlaintext
	if to == types.MuseJID {
		recipientPlaintext, err = cli.encryptWASAMessage(ctx, to, id, message)
		if err != nil {
			return "", nil, err
		}
	}
	node, allDevices, err := cli.prepareMessageNode(
		ctx, to, id, message, []types.JID{to, ownID.ToNonAD()},
		recipientPlaintext, deviceSentMessagePlaintext, timings, extraParams,
	)
	if err != nil {
		return "", nil, err
	}
	phash := participantListHashV2(allDevices)

	if cli.shouldIncludeReportingToken(message) && message.GetMessageContextInfo().GetMessageSecret() != nil {
		node.Content = append(node.GetChildren(), cli.getMessageReportingToken(messagePlaintext, message, ownID, to, id))
	}

	start = time.Now()
	tcTokenBytes, tcErr := cli.ensureTCToken(ctx, to)
	if tcErr != nil {
		cli.Log.Warnf("Failed to get privacy token for %s: %v", to, tcErr)
	}
	if len(tcTokenBytes) > 0 {
		node.Content = append(node.GetChildren(), waBinary.Node{
			Tag:     "tctoken",
			Content: tcTokenBytes,
		})
	} else if csToken := cli.generateCsToken(ctx, to); len(csToken) > 0 {
		node.Content = append(node.GetChildren(), waBinary.Node{
			Tag:     "cstoken",
			Content: csToken,
		})
	}

	timings.PrivacyToken = time.Since(start)
	start = time.Now()
	data, err := cli.sendMessageNodeAndGetData(ctx, *node)
	socketEnd := time.Now()
	timings.Send = socketEnd.Sub(start)
	if err == nil {
		timings.SocketWrittenAt = socketEnd
	}
	if err != nil {
		return "", nil, fmt.Errorf("failed to send message node: %w", err)
	}

	start = time.Now()
	storageJID := cli.resolveTCTokenStorageLID(ctx, to)
	if shouldSendTCTokenInChatAction(to) && shouldSendNewTCToken(cli.getTCTokenSenderTS(storageJID)) {
		go cli.issuePrivacyTokenAndSave(storageJID, time.Now())
	}
	timings.PostSocket = time.Since(start)

	return phash, data, nil
}

func getTypeFromMessage(msg *waE2E.Message) string {
	msg = events.UnwrapMessage(msg)
	switch {
	case msg.ReactionMessage != nil, msg.EncReactionMessage != nil:
		return "reaction"
	case msg.EventMessage != nil, msg.GetSecretEncryptedMessage().GetSecretEncType() == waE2E.SecretEncryptedMessage_EVENT_EDIT:
		return "event"
	case msg.PollCreationMessage != nil, msg.PollUpdateMessage != nil:
		return "poll"
	case getMediaTypeFromMessage(msg) != "":
		return "media"
	case msg.Conversation != nil, msg.ExtendedTextMessage != nil, msg.ProtocolMessage != nil:
		return "text"
	default:
		return "text"
	}
}

func getMediaTypeFromMessage(msg *waE2E.Message) string {
	msg = events.UnwrapMessage(msg)
	switch {
	case msg.GetProtocolMessage().GetChatThemeSetting() != nil:
		return "chat_theme"
	case msg.ExtendedTextMessage != nil && msg.ExtendedTextMessage.Title != nil:
		return "url"
	case msg.ImageMessage != nil:
		return "image"
	case msg.StickerMessage != nil:
		return "sticker"
	case msg.DocumentMessage != nil:
		return "document"
	case msg.AudioMessage != nil:
		if msg.AudioMessage.GetPTT() {
			return "ptt"
		} else {
			return "audio"
		}
	case msg.VideoMessage != nil:
		if msg.VideoMessage.GetGifPlayback() {
			return "gif"
		} else {
			return "video"
		}
	case msg.ContactMessage != nil:
		return "vcard"
	case msg.ContactsArrayMessage != nil:
		return "contact_array"
	case msg.ListMessage != nil:
		return "list"
	case msg.ListResponseMessage != nil:
		return "list_response"
	case msg.ButtonsResponseMessage != nil:
		return "buttons_response"
	case msg.OrderMessage != nil:
		return "order"
	case msg.ProductMessage != nil:
		return "product"
	case msg.InteractiveResponseMessage != nil:
		return "native_flow_response"
	default:
		return ""
	}
}

func getButtonTypeFromMessage(msg *waE2E.Message) string {
	msg = events.UnwrapMessage(msg)
	switch {
	case msg.ButtonsMessage != nil:
		return "buttons"
	case msg.ListMessage != nil:
		return "list"
	default:
		return ""
	}
}

func getButtonAttributes(msg *waE2E.Message) waBinary.Attrs {
	msg = events.UnwrapMessage(msg)
	switch {
	case msg.TemplateMessage != nil:
		return waBinary.Attrs{}
	case msg.ListMessage != nil:
		return waBinary.Attrs{
			"v":    "2",
			"type": strings.ToLower(waE2E.ListMessage_ListType_name[int32(msg.ListMessage.GetListType())]),
		}
	default:
		return waBinary.Attrs{}
	}
}

const RemoveReactionText = ""

func getEditAttribute(msg *waE2E.Message) types.EditAttribute {
	switch {
	case msg.EditedMessage != nil && msg.EditedMessage.Message != nil:
		return getEditAttribute(msg.EditedMessage.Message)
	case msg.ProtocolMessage != nil && msg.ProtocolMessage.GetKey() != nil:
		switch msg.ProtocolMessage.GetType() {
		case waE2E.ProtocolMessage_REVOKE:
			if msg.ProtocolMessage.GetKey().GetFromMe() {
				return types.EditAttributeSenderRevoke
			} else {
				return types.EditAttributeAdminRevoke
			}
		case waE2E.ProtocolMessage_MESSAGE_EDIT:
			if msg.ProtocolMessage.EditedMessage != nil {
				return types.EditAttributeMessageEdit
			}
		}
	case msg.ReactionMessage != nil && msg.ReactionMessage.GetText() == RemoveReactionText:
		return types.EditAttributeSenderRevoke
	case msg.KeepInChatMessage != nil && msg.KeepInChatMessage.GetKey().GetFromMe() && msg.KeepInChatMessage.GetKeepType() == waE2E.KeepType_UNDO_KEEP_FOR_ALL:
		return types.EditAttributeSenderRevoke
	case msg.PinInChatMessage != nil:
		return types.EditAttributePinInChat
	case msg.GetSecretEncryptedMessage().GetSecretEncType() == waE2E.SecretEncryptedMessage_EVENT_EDIT:
		return types.EditAttributeMessageEdit
	}
	return types.EditAttributeEmpty
}

func (cli *Client) preparePeerMessageNode(
	ctx context.Context,
	to types.JID,
	id types.MessageID,
	message *waE2E.Message,
	timings *MessageDebugTimings,
) (*waBinary.Node, error) {
	attrs := waBinary.Attrs{
		"id":       id,
		"type":     "text",
		"category": "peer",
		"to":       to,
	}
	if message.GetProtocolMessage().GetType() == waE2E.ProtocolMessage_APP_STATE_SYNC_KEY_REQUEST {
		attrs["push_priority"] = "high"
	} else if message.GetProtocolMessage().GetPeerDataOperationRequestMessage().GetPeerDataOperationRequestType() == waE2E.PeerDataOperationRequestType_HISTORY_SYNC_ON_DEMAND {
		attrs["push_priority"] = "high_force"
		attrs["privacy_sensitive"] = "1"
	}
	start := time.Now()
	plaintext, err := proto.Marshal(message)
	timings.Marshal = time.Since(start)
	if err != nil {
		err = fmt.Errorf("failed to marshal message: %w", err)
		return nil, err
	}
	encryptionIdentity := to
	if to.Server == types.DefaultUserServer {
		encryptionIdentity, err = cli.Store.LIDs.GetLIDForPN(ctx, to)
		if err != nil {
			return nil, fmt.Errorf("failed to get LID for PN %s: %w", to, err)
		}
	}
	start = time.Now()
	encrypted, isPreKey, err := cli.encryptMessageForDevice(ctx, plaintext, encryptionIdentity, nil, nil, nil)
	timings.PeerEncrypt = time.Since(start)
	if err != nil {
		return nil, fmt.Errorf("failed to encrypt peer message for %s: %v", to, err)
	}
	content := []waBinary.Node{{
		Tag: "meta",
		Attrs: waBinary.Attrs{
			"appdata": "default",
		},
	}, *encrypted}
	if isPreKey && cli.MessengerConfig == nil {
		content = append(content, cli.makeDeviceIdentityNode())
	}
	return &waBinary.Node{
		Tag:     "message",
		Attrs:   attrs,
		Content: content,
	}, nil
}

func (cli *Client) getMessageContent(
	baseNode waBinary.Node,
	message *waE2E.Message,
	msgAttrs waBinary.Attrs,
	includeIdentity bool,
	extraParams nodeExtraParams,
) []waBinary.Node {
	content := []waBinary.Node{baseNode}
	if includeIdentity {
		content = append(content, cli.makeDeviceIdentityNode())
	}
	switch msgAttrs["type"] {
	case "poll":
		pollType := "creation"
		if message.PollUpdateMessage != nil {
			pollType = "vote"
		}
		content = append(content, waBinary.Node{
			Tag: "meta",
			Attrs: waBinary.Attrs{
				"polltype": pollType,
			},
		})
	case "event":
		eventType := "creation"
		if message.GetSecretEncryptedMessage().GetSecretEncType() == waE2E.SecretEncryptedMessage_EVENT_EDIT {
			eventType = "edit"
		}
		content = append(content, waBinary.Node{
			Tag: "meta",
			Attrs: waBinary.Attrs{
				"event_type": eventType,
			},
		})
	}

	if extraParams.botNode != nil {
		content = append(content, *extraParams.botNode)
	}
	if extraParams.metaNode != nil {
		content = append(content, *extraParams.metaNode)
	}
	if extraParams.additionalNodes != nil {
		content = append(content, *extraParams.additionalNodes...)
	}

	if buttonType := getButtonTypeFromMessage(message); buttonType != "" {
		content = append(content, waBinary.Node{
			Tag: "biz",
			Content: []waBinary.Node{{
				Tag:   buttonType,
				Attrs: getButtonAttributes(message),
			}},
		})
	}
	return content
}

func (cli *Client) prepareMessageNode(
	ctx context.Context,
	to types.JID,
	id types.MessageID,
	message *waE2E.Message,
	participants []types.JID,
	plaintext, dsmPlaintext []byte,
	timings *MessageDebugTimings,
	extraParams nodeExtraParams,
) (*waBinary.Node, []types.JID, error) {
	start := time.Now()
	allDevices, err := cli.getUserDevicesMeasured(ctx, participants, &timings.DeviceLookup)
	timings.GetDevices += time.Since(start)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to get device list: %w", err)
	}

	if to.Server == types.GroupServer {
		allDevices = slices.DeleteFunc(allDevices, func(jid types.JID) bool {
			return jid.Server == types.HostedServer || jid.Server == types.HostedLIDServer
		})
	}

	if timings.skdmEligible {
		listed := make(map[types.JID]struct{}, len(participants))
		for _, device := range allDevices {
			listed[device.ToNonAD()] = struct{}{}
		}
		for _, member := range participants {
			if _, ok := listed[member.ToNonAD()]; !ok {
				timings.skdmTopologyBlocks[3]++
				timings.skdmEligible = false
				break
			}
		}
	}
	msgType := getTypeFromMessage(message)
	encAttrs := waBinary.Attrs{}
	// Only include encMediaType for 1:1 messages (groups don't have a device-sent message plaintext)
	if encMediaType := getMediaTypeFromMessage(message); dsmPlaintext != nil && encMediaType != "" {
		encAttrs["mediatype"] = encMediaType
	}
	attrs := waBinary.Attrs{
		"id":   id,
		"type": msgType,
		"to":   to,
	}
	if !extraParams.peerRecipientPN.IsEmpty() {
		attrs["peer_recipient_pn"] = extraParams.peerRecipientPN
	}
	// TODO this is a very hacky hack for announcement group messages, why is it pn anyway?
	if extraParams.addressingMode != "" {
		attrs["addressing_mode"] = string(extraParams.addressingMode)
	}
	if editAttr := getEditAttribute(message); editAttr != "" {
		attrs["edit"] = string(editAttr)
		encAttrs["decrypt-fail"] = string(events.DecryptFailHide)
	}
	if msgType == "reaction" || message.GetPollUpdateMessage() != nil {
		encAttrs["decrypt-fail"] = string(events.DecryptFailHide)
	}

	start = time.Now()
	participantNodes, includeIdentity, err := cli.encryptMessageForDevicesMeasured(
		ctx, allDevices, id, plaintext, dsmPlaintext, encAttrs, timings, to.Server == types.GroupServer, extraParams.groupBatch,
	)
	if err != nil {
		return nil, nil, err
	}

	timings.PeerEncrypt = time.Since(start)
	timings.PeerDevices = len(allDevices)
	start = time.Now()
	participantNode := waBinary.Node{
		Tag:     "participants",
		Content: participantNodes,
	}
	node := &waBinary.Node{
		Tag:     "message",
		Attrs:   attrs,
		Content: cli.getMessageContent(participantNode, message, attrs, includeIdentity, extraParams),
	}
	timings.NodePreparation += time.Since(start)
	return node, allDevices, nil
}

func marshalMessage(to types.JID, message *waE2E.Message) (plaintext, dsmPlaintext []byte, err error) {
	if message == nil && to.Server == types.NewsletterServer {
		return
	}
	plaintext, err = proto.Marshal(message)
	if err != nil {
		err = fmt.Errorf("failed to marshal message: %w", err)
		return
	}

	if to.Server != types.GroupServer && to.Server != types.NewsletterServer {
		dsmPlaintext, err = proto.Marshal(&waE2E.Message{
			DeviceSentMessage: &waE2E.DeviceSentMessage{
				DestinationJID: new(to.String()),
				Message:        message,
			},
			MessageContextInfo: message.MessageContextInfo,
		})
		if err != nil {
			err = fmt.Errorf("failed to marshal message (for own devices): %w", err)
			return
		}
	}

	return
}

func (cli *Client) makeDeviceIdentityNode() waBinary.Node {
	deviceIdentity, err := proto.Marshal(cli.Store.Account)
	if err != nil {
		panic(fmt.Errorf("failed to marshal device identity: %w", err))
	}
	return waBinary.Node{
		Tag:     "device-identity",
		Content: deviceIdentity,
	}
}

func (cli *Client) encryptMessageForDevices(
	ctx context.Context,
	allDevices []types.JID,
	id string,
	msgPlaintext, dsmPlaintext []byte,
	encAttrs waBinary.Attrs,
) ([]waBinary.Node, bool, error) {
	return cli.encryptMessageForDevicesMeasured(ctx, allDevices, id, msgPlaintext, dsmPlaintext, encAttrs, nil, false, nil)
}

func (cli *Client) encryptMessageForDevicesMeasured(
	ctx context.Context,
	allDevices []types.JID,
	id string,
	msgPlaintext, dsmPlaintext []byte,
	encAttrs waBinary.Attrs,
	timings *MessageDebugTimings,
	group bool,
	batch store.GroupSendBatch,
) ([]waBinary.Node, bool, error) {
	if timings == nil {
		timings = &MessageDebugTimings{}
	}
	start := time.Now()
	ownJID := cli.getOwnID()
	ownLID := cli.getOwnLID()
	includeIdentity := false
	participantNodes := make([]waBinary.Node, 0, len(allDevices))

	var pnDevices []types.JID
	for _, jid := range allDevices {
		if jid.Server == types.DefaultUserServer {
			pnDevices = append(pnDevices, jid)
		}
	}
	lidMappings, err := cli.Store.LIDs.GetManyLIDsForPNs(ctx, pnDevices)
	if err != nil {
		return nil, false, fmt.Errorf("failed to fetch LID mappings: %w", err)
	}

	workers := peerEncryptionWorkers(group, len(allDevices))
	var addresses []string
	if workers > 1 {
		addresses = make([]string, len(allDevices))
	}
	encryptionIdentities := allDevices
	if len(lidMappings) > 0 {
		encryptionIdentities = slices.Clone(allDevices)
	}
	sessionAddressToJID := make(map[string]types.JID, len(allDevices))
	sessionAddresses := make([]string, 0, len(allDevices))
	var migrations []store.LIDMapping
	batchMigrator, canBatchMigrate := cli.Store.Sessions.(store.BatchSessionMigrator)
	for i, jid := range allDevices {
		if jid == ownJID || jid == ownLID {
			continue
		}
		encryptionIdentity := jid
		if jid.Server == types.DefaultUserServer {
			// TODO query LID from server for missing entries
			if lidForPN, ok := lidMappings[jid]; ok && !lidForPN.IsEmpty() {
				if group && canBatchMigrate {
					migrations = append(migrations, store.LIDMapping{PN: jid, LID: lidForPN})
				} else if err := cli.Store.Sessions.MigratePNToLID(ctx, jid, lidForPN); err != nil {
					return nil, false, fmt.Errorf("failed to migrate outgoing session: %w", err)
				}
				encryptionIdentity = lidForPN
				encryptionIdentities[i] = lidForPN
			}
		}
		addr := encryptionIdentity.SignalAddress().String()
		if workers > 1 {
			addresses[i] = addr
		}
		// Una misma sesión puede aparecer con identidades PN/LID equivalentes.
		// Solo deduplicamos la lectura: el cifrado y los destinatarios no cambian.
		if _, exists := sessionAddressToJID[addr]; !exists {
			sessionAddresses = append(sessionAddresses, addr)
		}
		sessionAddressToJID[addr] = jid
	}

	if len(migrations) > 0 {
		if err := batchMigrator.MigrateManyPNToLID(ctx, migrations); err != nil {
			return nil, false, fmt.Errorf("failed to migrate outgoing sessions: %w", err)
		}
	}

	timings.PeerLIDMapping += time.Since(start)
	timings.PeerDevices = len(allDevices)
	start = time.Now()
	var sessionRunner store.SessionRecordRunner
	if workers > 1 && len(sessionAddresses) >= 64 {
		sessionRunner = func(ctx context.Context, count int, work func(int)) error {
			return runSessionRecordWork(ctx, count, workers, work)
		}
	}
	existingSessions, ctx, err := cli.Store.WithCachedSessionsRunner(ctx, sessionAddresses, sessionRunner)
	timings.PeerSessionLoad += time.Since(start)
	if err != nil {
		return nil, false, fmt.Errorf("failed to prefetch sessions: %w", err)
	}
	var retryDevices []types.JID
	for addr, exists := range existingSessions {
		if !exists {
			retryDevices = append(retryDevices, sessionAddressToJID[addr])
		}
	}
	if group && timings.skdmEligible && len(allDevices) > 0 {
		// Bind the complete wire list to the exact Signal identities used for
		// encryption, independently of the order in which caches return the devices.
		h := sha256.New()
		h.Write(timings.skdmMembers[:])
		count := 0
		var buf []byte
		for _, i := range skdmSortedIndexes(allDevices) {
			jid := allDevices[i]
			if jid == ownJID || jid == ownLID {
				continue
			}
			count++
			timings.skdmDevices = append(timings.skdmDevices, jid)
			address := encryptionIdentities[i].SignalAddress().String()
			identity, base, status := store.CachedSessionIdentityStatus(ctx, address)
			if status != store.SessionEvidenceOK {
				timings.skdmTopologyBlocks[3+int(status)]++
				timings.skdmEligible = false
				break
			}
			buf = appendSKDMJID(buf[:0], jid)
			buf = binary.AppendUvarint(buf, uint64(len(address)))
			buf = append(buf, address...)
			h.Write(buf)
			h.Write(identity[:])
			h.Write(base)
		}
		copy(timings.skdmDigest[:], h.Sum(nil))
		timings.skdmCount = count
		timings.skdmSignals = sessionAddressToJID
		// Only classify the final roster checks if identity verification completed.
		if timings.skdmEligible {
			if count != len(sessionAddresses) || count != len(sessionAddressToJID) {
				timings.skdmTopologyBlocks[9]++
			}
			if len(existingSessions) != count || len(retryDevices) != 0 {
				timings.skdmTopologyBlocks[10]++
			}
			if count == 0 || count > skdmEvidenceMaxDevices {
				timings.skdmTopologyBlocks[11]++
			}
		}
		timings.skdmEligible = timings.skdmEligible && count == len(sessionAddresses) && count == len(sessionAddressToJID)
		ready := timings.skdmEligible && count > 0 && len(existingSessions) == count && len(retryDevices) == 0 && count <= skdmEvidenceMaxDevices
		if ready && timings.SKDMode == "activo" {
			timings.skdmOmitted = cli.SKDM.selectOmissions(timings.skdmChat, timings)
			timings.SKDCandidates = len(timings.skdmOmitted)
			timings.SKDSkipped = len(timings.skdmOmitted)
			// Preserve the complete wire list and original indexes. Only exact
			// devices with positive receipts are omitted from pairwise encryption.
			for i, d := range allDevices {
				if timings.skdmOmitted[d] && len(addresses) != 0 {
					addresses[i] = ""
				}
			}
		}
	}
	timings.PeerMissingSessions = len(retryDevices)
	start = time.Now()
	bundles := cli.fetchPreKeysNoError(ctx, retryDevices)
	timings.PeerPreKeys += time.Since(start)
	start = time.Now()

	timings.PeerCipherWorkers = 1
	if workers <= 1 {
		for i, jid := range allDevices {
			plaintext := msgPlaintext
			if jid == ownJID || jid == ownLID || timings.skdmOmitted[jid] {
				continue
			}
			if (jid.User == ownJID.User || jid.User == ownLID.User) && dsmPlaintext != nil {
				plaintext = dsmPlaintext
			}
			encrypted, isPreKey, err := cli.encryptMessageForDeviceAndWrap(
				ctx, plaintext, jid, encryptionIdentities[i], bundles[jid], encAttrs, existingSessions,
			)
			if err != nil {
				// TODO return these errors if it's a fatal one (like context cancellation or database)
				timings.PeerErrors++
				cli.Log.Warnf("Failed to encrypt %s for %s: %v", id, jid, err)
				if ctx.Err() != nil {
					return nil, false, err
				}
				continue
			}

			participantNodes = append(participantNodes, *encrypted)
			if isPreKey {
				includeIdentity = true
			}
		}
	} else {
		type peerResult struct {
			node   *waBinary.Node
			preKey bool
			err    error
		}

		established := make([]bool, len(allDevices))
		results := make([]peerResult, len(allDevices))
		for i, jid := range allDevices {
			if jid == ownJID || jid == ownLID || timings.skdmOmitted[jid] {
				continue
			}
			addr := addresses[i]
			established[i] = existingSessions[addr] && bundles[jid] == nil
		}
		eligible := peerParallelEligibility(addresses, established)
		timings.PeerParallelDevices, timings.PeerCipherWorkers, err = runPeerEncryptionWithBudget(ctx, eligible, workers, acquireGlobalPeerWorkers, func(i int) error {
			if addresses[i] == "" {
				return nil
			}
			jid := allDevices[i]
			plaintext := msgPlaintext
			if (jid.User == ownJID.User || jid.User == ownLID.User) && dsmPlaintext != nil {
				plaintext = dsmPlaintext
			}
			result := &results[i]
			result.node, result.preKey, result.err = cli.encryptMessageForDeviceAndWrap(ctx, plaintext, jid, encryptionIdentities[i], bundles[jid], encAttrs, existingSessions)
			if result.err != nil && ctx.Err() != nil {
				return result.err
			}
			return nil
		})
		// Los logs y los nodos conservan el orden original. Las sesiones se guardan
		// solo después de finalizar todos los trabajadores, como en el flujo serial.
		for i, result := range results {
			if result.err != nil {
				timings.PeerErrors++
				cli.Log.Warnf("Failed to encrypt %s for %s: %v", id, allDevices[i], result.err)
			} else if result.node != nil {
				participantNodes = append(participantNodes, *result.node)
				includeIdentity = includeIdentity || result.preKey
			}
		}
		if err != nil {
			return nil, false, err
		}
	}
	timings.PeerCipher += time.Since(start)
	timings.PeerEncrypted = len(participantNodes)
	start = time.Now()
	var sqlMetrics store.SessionWriteMetrics
	err = cli.Store.PutOutgoingSessionsRunner(store.WithSessionWriteMetrics(ctx, &sqlMetrics), batch, sessionRunner)
	timings.PeerSessionSQL.Add(sqlMetrics)
	timings.PeerSessionSave += time.Since(start)
	if err != nil {
		return nil, false, fmt.Errorf("failed to save cached sessions: %w", err)
	}
	return participantNodes, includeIdentity, nil
}

func (cli *Client) encryptMessageForDeviceAndWrap(
	ctx context.Context,
	plaintext []byte,
	wireIdentity,
	encryptionIdentity types.JID,
	bundle *prekey.Bundle,
	encAttrs waBinary.Attrs,
	existingSessions map[string]bool,
) (*waBinary.Node, bool, error) {
	node, includeDeviceIdentity, err := cli.encryptMessageForDevice(
		ctx, plaintext, encryptionIdentity, bundle, encAttrs, existingSessions,
	)
	if err != nil {
		return nil, false, err
	}
	return &waBinary.Node{
		Tag:     "to",
		Attrs:   waBinary.Attrs{"jid": wireIdentity},
		Content: []waBinary.Node{*node},
	}, includeDeviceIdentity, nil
}

func (cli *Client) encryptMessageForDevice(
	ctx context.Context,
	plaintext []byte,
	to types.JID,
	bundle *prekey.Bundle,
	extraAttrs waBinary.Attrs,
	existingSessions map[string]bool,
) (*waBinary.Node, bool, error) {
	address := to.SignalAddress()
	builder := session.NewBuilderFromSignal(cli.Store, address, pbSerializer)
	if bundle != nil {
		cli.Log.Debugf("Processing prekey bundle for %s", to)
		err := builder.ProcessBundle(ctx, bundle)
		if cli.AutoTrustIdentity && errors.Is(err, signalerror.ErrUntrustedIdentity) {
			cli.Log.Warnf("Got %v error while trying to process prekey bundle for %s, clearing stored identity and retrying", err, to)
			err = cli.clearUntrustedIdentity(ctx, to)
			if err != nil {
				return nil, false, fmt.Errorf("failed to clear untrusted identity: %w", err)
			}
			err = builder.ProcessBundle(ctx, bundle)
		}
		if err != nil {
			return nil, false, fmt.Errorf("failed to process prekey bundle: %w", err)
		}
	} else {
		sessionExists, checked := existingSessions[address.String()]
		if !checked {
			var err error
			sessionExists, err = cli.Store.ContainsSession(ctx, address)
			if err != nil {
				return nil, false, err
			}
		}
		if !sessionExists {
			return nil, false, fmt.Errorf("%w with %s", ErrNoSession, address.String())
		}
	}
	cipher := session.NewCipher(builder, address)
	ciphertext, err := cipher.Encrypt(ctx, padMessage(plaintext))
	if err != nil {
		return nil, false, fmt.Errorf("cipher encryption failed: %w", err)
	}

	encAttrs := waBinary.Attrs{
		"v":    "2",
		"type": "msg",
	}
	if ciphertext.Type() == protocol.PREKEY_TYPE {
		encAttrs["type"] = "pkmsg"
	}
	maps.Copy(encAttrs, extraAttrs)

	includeDeviceIdentity := encAttrs["type"] == "pkmsg" && cli.MessengerConfig == nil
	return &waBinary.Node{
		Tag:     "enc",
		Attrs:   encAttrs,
		Content: ciphertext.Serialize(),
	}, includeDeviceIdentity, nil
}
