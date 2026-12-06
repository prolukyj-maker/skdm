package whatsmeow

import (
	"sync"
	"sync/atomic"
	"testing"
)

func TestLiveWebsocketPolicy(t *testing.T) {
	cli := &Client{WhatsAppWebsocketURL: "legacy"}
	if cli.DesiredWhatsAppWebsocketURL() != "legacy" {
		t.Fatal("legacy")
	}
	var route atomic.Pointer[string]
	a, b := "ed", ""
	route.Store(&a)
	cli.SetWhatsAppWebsocketPolicy(func() string { return *route.Load() })
	if cli.DesiredWhatsAppWebsocketURL() != "ed" || cli.ConnectedWebsocketURL() != "" {
		t.Fatal("desired vs connected")
	}
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 1000; j++ {
				got := cli.DesiredWhatsAppWebsocketURL()
				if got != "ed" && got != "" {
					t.Error(got)
				}
			}
		}()
	}
	for i := 0; i < 1000; i++ {
		route.Store(&b)
		route.Store(&a)
	}
	wg.Wait()
	route.Store(&b)
	if cli.DesiredWhatsAppWebsocketURL() != "" {
		t.Fatal("explicit default")
	}
	cli.SetWhatsAppWebsocketPolicy(nil)
	if cli.DesiredWhatsAppWebsocketURL() != "legacy" {
		t.Fatal("fallback")
	}
}
