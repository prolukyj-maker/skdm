package whatsmeow

import (
	"go.mau.fi/whatsmeow/types"
	"testing"
)

func TestIsOwnMessageSender(t *testing.T) {
	pn := types.NewJID("100", types.DefaultUserServer)
	lid := types.NewJID("200", types.HiddenUserServer)
	for _, tc := range []struct {
		sender types.JID
		want   bool
	}{
		{pn, true}, {lid, true}, {types.NewJID("100", types.HostedServer), true},
		{types.NewJID("200", types.HostedLIDServer), true},
		{types.NewJID("100", types.HiddenUserServer), false},
		{types.NewJID("200", types.DefaultUserServer), false}, {types.EmptyJID, false},
	} {
		if got := isOwnMessageSender(tc.sender, pn, lid); got != tc.want {
			t.Errorf("sender %v: got %t, want %t", tc.sender, got, tc.want)
		}
	}
}
