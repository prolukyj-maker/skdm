package whatsmeow

import (
	"go.mau.fi/whatsmeow/proto/waE2E"
	"testing"
)

func TestAudioStickerEnvelopeMediaType(t *testing.T) {
	inner := &waE2E.Message{StickerMessage: &waE2E.StickerMessage{Audio: &waE2E.StickerMessage_AudioMessage{AudioMessage: &waE2E.AudioMessage{}}}}
	wrapped := &waE2E.Message{AudioStickerMessage: &waE2E.FutureProofMessage{Message: inner}}
	for _, msg := range []*waE2E.Message{inner, wrapped} {
		if getTypeFromMessage(msg) != "media" || getMediaTypeFromMessage(msg) != "sticker" {
			t.Fatal("tipo incorrecto")
		}
	}
	if getMediaTypeFromMessage(&waE2E.Message{AudioStickerMessage: &waE2E.FutureProofMessage{}}) != "" {
		t.Fatal("contenedor vacío clasificado como medio")
	}
}
