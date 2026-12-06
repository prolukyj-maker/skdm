package whatsmeow

import (
	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
	"testing"
)

// In V2 invalidations keep the full fan-out even in active mode.
func TestSKDMInvalidationIncludesLinkedDevice(t *testing.T) {
	cli, members := skdmTestGroup(t, 2)
	cli.SKDM.SetPolicy(func() string { return "activo" })
	chat := types.NewJID("test", types.GroupServer)
	devices := cli.userDevicesCache[members[0]]
	for _, count := range []int{1, 2, 1} {
		cli.userDevicesCache[members[0]] = deviceCache{devices: devices.devices[:count]}
		cli.SKDM.incident(types.EmptyJID, skdmDevice)
		timing := MessageDebugTimings{SKDMode: cli.SKDM.Mode()}
		node, _, err := cli.prepareMessageNode(t.Context(), chat, "test", &waE2E.Message{}, members, []byte("distribution"), nil, &timing, nodeExtraParams{})
		if err != nil {
			t.Fatal(err)
		}
		participants := node.GetChildByTag("participants")
		got := participants.GetChildren()
		if len(got) != count {
			t.Fatalf("got %d recipients, want %d", len(got), count)
		}
		for i, child := range got {
			if child.Attrs["jid"] != devices.devices[i] {
				t.Fatal("wrong recipient", child.Attrs)
			}
		}
	}
}

func TestQuitarParticipantesVacios(t *testing.T) {
	node := &waBinary.Node{Tag: "message", Content: []waBinary.Node{{Tag: "participants"}, {Tag: "enc", Content: []byte{1}}}}
	quitarParticipantesVacios(node)
	if c := node.GetChildren(); len(c) != 1 || c[0].Tag != "enc" {
		t.Fatalf("debe quitar participants vacío: %+v", c)
	}
	node = &waBinary.Node{Tag: "message", Content: []waBinary.Node{{Tag: "participants", Content: []waBinary.Node{{Tag: "to"}}}, {Tag: "enc", Content: []byte{1}}}}
	quitarParticipantesVacios(node)
	if c := node.GetChildren(); len(c) != 2 || c[0].Tag != "participants" {
		t.Fatalf("no debe tocar participants con destinatarios: %+v", c)
	}
}
