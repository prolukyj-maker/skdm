package types

import (
	"fmt"
	"strconv"
	"testing"
)

func oldAD(j JID) string { return fmt.Sprintf("%s.%d:%d@%s", j.User, j.RawAgent, j.Device, j.Server) }
func TestFullDeviceAddressFormat(t *testing.T) {
	for _, j := range []JID{{}, {User: "a", Device: 65535, RawAgent: 255, Server: HiddenUserServer}, {User: "1234", Server: DefaultUserServer}} {
		if j.ADString() != oldAD(j) {
			t.Fatal(j)
		}
	}
}
func BenchmarkSKDMAddressList(b *testing.B) {
	for _, n := range []int{20, 50, 100, 250, 500, 1000, 2000} {
		dev := make([]JID, n)
		for i := range dev {
			dev[i] = JID{User: strconv.Itoa(100000000 + i), Device: uint16(i % 6), Server: HiddenUserServer}
		}
		for _, tc := range []struct {
			name   string
			format func(JID) string
		}{{"base", oldAD}, {"v2", JID.ADString}} {
			b.Run(fmt.Sprintf("%d/%s", n, tc.name), func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					for _, j := range dev {
						_ = tc.format(j)
					}
				}
			})
		}
	}
}
