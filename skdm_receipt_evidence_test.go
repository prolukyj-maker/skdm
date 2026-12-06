package whatsmeow

import "testing"

func TestSKDMReceiptEvidenceExact(t *testing.T) {
	e := newSKDMReceiptEvidence([]string{"primary", "companion-1", "companion-2"})
	if !e.addSendID("first") {
		t.Fatal("missing full ID")
	}
	for _, v := range e.devices {
		if v {
			t.Fatal("ACK is not evidence")
		}
	}
	e.read("unknown", []string{"first"})
	e.read("companion-1", []string{"unrelated"})
	if e.devices["companion-1"] || e.devices["unknown"] {
		t.Fatal("mismatched receipt")
	}
	e.read("companion-1", []string{"first"})
	if !e.devices["companion-1"] || e.devices["companion-2"] || e.devices["primary"] {
		t.Fatal("wrong device evidence")
	}
	if e.addSendID("first") {
		t.Fatal("reused ID accepted")
	}
}
func TestSKDMReceiptEvidenceBounded(t *testing.T) {
	if newSKDMReceiptEvidence([]int{1, 1}) != nil {
		t.Fatal("duplicate devices")
	}
	if newSKDMReceiptEvidence(make([]int, skdmEvidenceMaxDevices+1)) != nil {
		t.Fatal("over limit")
	}
	e := newSKDMReceiptEvidence([]int{1, 2})
	for _, id := range []string{"a", "b", "c", "d"} {
		if !e.addSendID(id) {
			t.Fatal(id)
		}
	}
	e.read(1, []string{"a"})
	if !e.devices[1] {
		t.Fatal("delayed receipt lost")
	}
	e.read(1, []string{"b"})
	if !e.devices[1] {
		t.Fatal("recent ID lost")
	}
}
