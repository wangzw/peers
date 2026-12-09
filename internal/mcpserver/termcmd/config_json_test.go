package termcmd

import (
	"bytes"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/broker/localpb"
	"google.golang.org/protobuf/types/known/durationpb"
)

func stringValue(s string) *localpb.ConfigValue {
	return &localpb.ConfigValue{Value: &localpb.ConfigValue_StringValue{StringValue: s}}
}

func intValue(n int64) *localpb.ConfigValue {
	return &localpb.ConfigValue{Value: &localpb.ConfigValue_IntValue{IntValue: n}}
}

func durationValue(d time.Duration) *localpb.ConfigValue {
	return &localpb.ConfigValue{Value: &localpb.ConfigValue_DurationValue{DurationValue: durationpb.New(d)}}
}

func stringListValue(values []string) *localpb.ConfigValue {
	return &localpb.ConfigValue{Value: &localpb.ConfigValue_StringListValue{
		StringListValue: &localpb.StringList{Values: values},
	}}
}

func secretValue(set bool) *localpb.ConfigValue {
	return &localpb.ConfigValue{Value: &localpb.ConfigValue_SecretIsSet{SecretIsSet: set}}
}

// TestConfigDocumentGolden writes one entry of every type and checks the whole
// document, including the sort by key, the Go duration form, an empty list as []
// and a secret with set and no value.
func TestConfigDocumentGolden(t *testing.T) {
	entries := []*localpb.ConfigEntry{
		{Key: "z.secret", Value: secretValue(true)},
		{Key: "a.string", Value: stringValue("value")},
		{Key: "b.bool", Value: boolValue(true)},
		{Key: "c.int", Value: intValue(42)},
		{Key: "d.duration", Value: durationValue(10 * time.Minute)},
		{Key: "e.list", Value: stringListValue([]string{"x", "y"})},
		{Key: "f.empty", Value: stringListValue(nil)},
	}

	var got bytes.Buffer
	if err := WriteJSON(&got, configDocumentOf(entries)); err != nil {
		t.Fatalf("WriteJSON: %v", err)
	}
	want := `{"format":1,"entries":[` +
		`{"key":"a.string","type":"string","value":"value"},` +
		`{"key":"b.bool","type":"bool","value":true},` +
		`{"key":"c.int","type":"int","value":42},` +
		`{"key":"d.duration","type":"duration","value":"10m0s"},` +
		`{"key":"e.list","type":"string_list","value":["x","y"]},` +
		`{"key":"f.empty","type":"string_list","value":[]},` +
		`{"key":"z.secret","type":"secret","set":true}` +
		`]}` + "\n"
	if got.String() != want {
		t.Errorf("document = %q, want %q", got.String(), want)
	}
}

// TestConfigDocumentSecretsCarrySetOnly checks that a secret carries whether it
// is set and never a value, whatever its key.
func TestConfigDocumentSecretsCarrySetOnly(t *testing.T) {
	entries := []*localpb.ConfigEntry{
		{Key: "pairing.static_key", Value: secretValue(true)},
		{Key: "relays.r.api_key", Value: secretValue(false)},
	}

	var got bytes.Buffer
	if err := WriteJSON(&got, configDocumentOf(entries)); err != nil {
		t.Fatalf("WriteJSON: %v", err)
	}
	if strings.Contains(got.String(), `"value"`) {
		t.Errorf("document = %q, want no value member for a secret", got.String())
	}
	for _, want := range []string{
		`{"key":"pairing.static_key","type":"secret","set":true}`,
		`{"key":"relays.r.api_key","type":"secret","set":false}`,
	} {
		if !strings.Contains(got.String(), want) {
			t.Errorf("document = %q, want it to contain %q", got.String(), want)
		}
	}
}

// TestConfigDocumentEmptyEntries checks that no entries gives an empty array,
// never null.
func TestConfigDocumentEmptyEntries(t *testing.T) {
	var got bytes.Buffer
	if err := WriteJSON(&got, configDocumentOf(nil)); err != nil {
		t.Fatalf("WriteJSON: %v", err)
	}
	if want := `{"format":1,"entries":[]}` + "\n"; got.String() != want {
		t.Errorf("document = %q, want %q", got.String(), want)
	}
}

// TestConfigDocumentUntypedEntryLeftOut checks that an entry whose value
// carries no type is left out rather than given a type the document does not
// define.
func TestConfigDocumentUntypedEntryLeftOut(t *testing.T) {
	entries := []*localpb.ConfigEntry{
		{Key: "k"},
		{Key: "a.string", Value: stringValue("value")},
	}

	var got bytes.Buffer
	if err := WriteJSON(&got, configDocumentOf(entries)); err != nil {
		t.Fatalf("WriteJSON: %v", err)
	}
	if want := `{"format":1,"entries":[{"key":"a.string","type":"string","value":"value"}]}` + "\n"; got.String() != want {
		t.Errorf("document = %q, want %q", got.String(), want)
	}
}
