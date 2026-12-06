package sqlstore

import "testing"

func TestNumericSignalUser(t *testing.T) {
	for _, tc := range []struct {
		input string
		want  bool
	}{{"123", true}, {"0", true}, {"", false}, {"123_1", false}, {"123%", false}, {"a123", false}, {"123:0", false}} {
		if got := numericSignalUser(tc.input); got != tc.want {
			t.Errorf("numericSignalUser(%q)=%v, want %v", tc.input, got, tc.want)
		}
	}
}
