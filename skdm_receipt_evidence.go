package whatsmeow

// A receipt is a stronger delivery hypothesis than a server ACK, not a proof
// that the receiving client will retain a Sender Key. Only exact device
// identities and positive read/played receipts for an eligible send qualify.
// The primary device (zero) is deliberately excluded: a bare JID may describe
// a user-level receipt rather than a particular device.
const skdmEvidenceMaxDevices = 4096
const skdmEvidenceMaxIDs = skdFullEvery

type skdmReceiptEvidence[D comparable] struct {
	devices     map[D]bool
	ids         [skdmEvidenceMaxIDs]string
	count       int
	incremental [skdmEvidenceMaxIDs]bool
	floor       map[D]int
}

func newSKDMReceiptEvidence[D comparable](devices []D) *skdmReceiptEvidence[D] {
	if len(devices) == 0 || len(devices) > skdmEvidenceMaxDevices {
		return nil
	}
	e := &skdmReceiptEvidence[D]{devices: make(map[D]bool, len(devices))}
	for _, d := range devices {
		if _, exists := e.devices[d]; exists {
			return nil
		}
		e.devices[d] = false
	}
	return e
}

func (e *skdmReceiptEvidence[D]) addSendID(id string) bool {
	if e == nil || id == "" || len(id) > 128 {
		return false
	}
	for _, existing := range e.ids {
		if existing == id {
			return false
		}
	}
	if e.count == len(e.ids) {
		return false
	}
	e.ids[e.count] = id
	e.count++
	return true
}

// A retry fences all older IDs for this one device, including delayed reads.
func (e *skdmReceiptEvidence[D]) revoke(device D) {
	if e.floor == nil {
		e.floor = make(map[D]int)
	}
	e.floor[device] = e.count
	e.devices[device] = false
}

func (e *skdmReceiptEvidence[D]) read(device D, ids []string) int {
	if e == nil {
		return receiptNoBaseline
	}
	if _, ok := e.devices[device]; !ok {
		return receiptUnknownDevice
	}
	for i := e.count - 1; i >= e.floor[device]; i-- {
		for _, id := range ids {
			if e.ids[i] == id {
				e.devices[device] = true
				return receiptAccepted
			}
		}
	}
	return receiptUnknownID
}

// groupedReceiptExact is intentionally strict. A child must explicitly name
// a device and a positive receipt type; conflicting parent types are rejected.
func groupedReceiptExact(device uint16, parent, child string) bool {
	return device != 0 && (child == "read" || child == "played") && (parent == "" || parent == child)
}
