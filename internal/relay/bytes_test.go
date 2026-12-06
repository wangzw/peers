package relay

import "testing"

// TestFormatBytes checks the byte formatter at the boundaries, the stated
// figures, a value that rounds to a decimal and the largest int64.
func TestFormatBytes(t *testing.T) {
	for _, tc := range []struct {
		n    int64
		want string
	}{
		{0, "0 B"},
		{1023, "1023 B"},
		{1024, "1 KiB"},
		{1536, "1.5 KiB"},
		{1280, "1.3 KiB"},
		{163840, "160 KiB"},
		{245760, "240 KiB"},
		{1048576, "1 MiB"},
		{1288490189, "1.2 GiB"},
		{9223372036854775807, "8 EiB"},
	} {
		if got := FormatBytes(tc.n); got != tc.want {
			t.Errorf("FormatBytes(%d) = %q, want %q", tc.n, got, tc.want)
		}
	}
}
