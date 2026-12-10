package terminal

import (
	"reflect"
	"testing"
)

const backslash = "\\"

func TestEscapeText(t *testing.T) {
	cases := []struct {
		name string
		in   string
		want string
	}{
		{name: "empty", in: "", want: ""},
		{name: "plain text", in: "hello, 世界", want: "hello, 世界"},
		{name: "invalid byte", in: string([]byte{0xff, 'a'}), want: backslash + "xffa"},
		{name: "control below 0x100", in: "\x00\x01\x1b\x7f", want: backslash + "x00" + backslash + "x01" + backslash + "x1b" + backslash + "x7f"},
		{name: "tab newline and carriage return", in: "a\tb\nc\rd", want: "a" + backslash + "x09b" + backslash + "x0ac" + backslash + "x0dd"},
		{
			name: "line and paragraph separators",
			in:   "a" + string(rune(0x2028)) + "b" + string(rune(0x2029)) + "c",
			want: "a" + backslash + "u2028b" + backslash + "u2029c",
		},
		{name: "format character", in: "a" + string(rune(0x200e)) + "b", want: "a" + backslash + "u200eb"},
		{name: "format character above 0xffff", in: "\U000e0001", want: backslash + "U000e0001"},
		{name: "other control rune", in: "\u0085", want: backslash + "x85"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := escapeText(tc.in); got != tc.want {
				t.Fatalf("escapeText(%q) = %q, want %q", tc.in, got, tc.want)
			}
		})
	}
}

func TestEscapeMessageText(t *testing.T) {
	got := escapeMessageText("one\ntwo\r\nthree\x00")
	want := []string{"one", "two" + backslash + "x0d", "three" + backslash + "x00"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("escapeMessageText = %q, want %q", got, want)
	}
	if got := escapeMessageText(""); !reflect.DeepEqual(got, []string{""}) {
		t.Fatalf(`escapeMessageText("") = %q, want one empty line`, got)
	}
}

func TestEscapeTopics(t *testing.T) {
	got := escapeTopics([]string{"a", "b\tc"})
	if want := "a, b" + backslash + "x09c"; got != want {
		t.Fatalf("escapeTopics = %q, want %q", got, want)
	}
	if got := escapeTopics(nil); got != "" {
		t.Fatalf("escapeTopics(nil) = %q, want empty", got)
	}
}
