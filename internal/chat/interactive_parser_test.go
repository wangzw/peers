package chat

import (
	"reflect"
	"strings"
	"testing"
	"unicode/utf8"
)

// TestInteractiveEditorParserStops checks the escape scanner's stop
// conditions: Ctrl-C and Ctrl-D still act inside a stray escape sequence, and
// an SS3 sequence leaves a following ESC or control key to be read again.
func TestInteractiveEditorParserStops(t *testing.T) {
	cases := []struct {
		name    string
		input   string
		wantOps []operation
	}{
		{
			name:    "ctrl-c ends a stray escape sequence",
			input:   "/to bob\r\x1b123\x03next\r",
			wantOps: nil,
		},
		{
			name:    "ctrl-c after an incomplete ss3",
			input:   "/to bob\r\x1bO\x03next\r",
			wantOps: nil,
		},
		{
			name:    "ctrl-d on the empty line ends",
			input:   "/to bob\r\x1b12\x04x\rhi\r",
			wantOps: nil,
		},
		{
			name:    "an escape after an incomplete ss3 starts a paste",
			input:   "/to bob\r\x1bO\x1b[200~a\x03b\x1b[201~\r",
			wantOps: []operation{{Kind: opSend, To: "bob", Text: "a\x03b"}},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for _, at := range everySplit(tc.input) {
				ops, _, err := runEditor(t, []string{tc.input[:at], tc.input[at:]})
				if err != nil {
					t.Fatalf("split at %d: serve returned %v", at, err)
				}
				if !reflect.DeepEqual(ops, tc.wantOps) {
					t.Fatalf("split at %d: operations = %#v, want %#v", at, ops, tc.wantOps)
				}
			}
		})
	}
}

// TestInteractiveEditorValidUTF8 checks that every line the editor sends is
// valid UTF-8, with invalid bytes replaced by U+FFFD inside and outside a
// paste, and that a non-letter third byte after an SS3 prefix is typed text.
func TestInteractiveEditorValidUTF8(t *testing.T) {
	t.Run("a multibyte rune after an incomplete ss3", func(t *testing.T) {
		ops, _, err := runEditor(t, []string{"/to bob\r\x1bO", "中", "\r"})
		if err != nil {
			t.Fatalf("serve returned %v", err)
		}
		want := []operation{{Kind: opSend, To: "bob", Text: "中"}}
		if !reflect.DeepEqual(ops, want) {
			t.Fatalf("operations = %#v, want %#v", ops, want)
		}
	})

	t.Run("a rune run after an escape byte", func(t *testing.T) {
		text := strings.Repeat("你", 21)
		input := "/to bob\r\x1b1" + text + "\r"
		for _, at := range everySplit(input) {
			ops, _, err := runEditor(t, []string{input[:at], input[at:]})
			if err != nil {
				t.Fatalf("split at %d: serve returned %v", at, err)
			}
			want := []operation{{Kind: opSend, To: "bob", Text: text}}
			if !reflect.DeepEqual(ops, want) {
				t.Fatalf("split at %d: operations = %#v, want %#v", at, ops, want)
			}
		}
	})

	t.Run("an invalid byte outside a paste", func(t *testing.T) {
		input := "/to bob\r\xff\r"
		for _, at := range everySplit(input) {
			ops, _, err := runEditor(t, []string{input[:at], input[at:]})
			if err != nil {
				t.Fatalf("split at %d: serve returned %v", at, err)
			}
			want := []operation{{Kind: opSend, To: "bob", Text: "�"}}
			if !reflect.DeepEqual(ops, want) {
				t.Fatalf("split at %d: operations = %#v, want %#v", at, ops, want)
			}
		}
	})

	t.Run("an invalid byte inside a paste", func(t *testing.T) {
		input := "/to bob\r\x1b[200~a\xffb\x1b[201~\r"
		for _, at := range everySplit(input) {
			ops, _, err := runEditor(t, []string{input[:at], input[at:]})
			if err != nil {
				t.Fatalf("split at %d: serve returned %v", at, err)
			}
			want := []operation{{Kind: opSend, To: "bob", Text: "a�b"}}
			if !reflect.DeepEqual(ops, want) {
				t.Fatalf("split at %d: operations = %#v, want %#v", at, ops, want)
			}
		}
	})

	t.Run("a non-letter third byte after ss3 is typed", func(t *testing.T) {
		input := "/to bob\r\x1bO1a\r"
		for _, at := range everySplit(input) {
			ops, _, err := runEditor(t, []string{input[:at], input[at:]})
			if err != nil {
				t.Fatalf("split at %d: serve returned %v", at, err)
			}
			want := []operation{{Kind: opSend, To: "bob", Text: "1a"}}
			if !reflect.DeepEqual(ops, want) {
				t.Fatalf("split at %d: operations = %#v, want %#v", at, ops, want)
			}
		}
	})

	t.Run("every sent line is valid utf-8", func(t *testing.T) {
		inputs := []string{
			"/to bob\r\x1bO\r",
			"/to bob\r\xff\r",
			"/to bob\r\x1b[200~a\xffb\x1b[201~\r",
			"/to bob\r\x1b1" + strings.Repeat("你", 21) + "\r",
		}
		for _, input := range inputs {
			ops, _, err := runEditor(t, []string{input})
			if err != nil {
				t.Fatalf("serve returned %v", err)
			}
			for _, op := range ops {
				if !utf8.ValidString(op.Text) {
					t.Fatalf("input %q sent invalid UTF-8 %q", input, op.Text)
				}
			}
		}
	})
}
