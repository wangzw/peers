package pairingpb

import (
	"testing"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// TestPairingFrameDescriptor checks that PairChallenge and PairConfirm each
// carry an ephemeral bool that is a plain field and decode as false when
// absent from the wire, and that PairConfirm carries the initiator's advertised
// address list in field 4.
func TestPairingFrameDescriptor(t *testing.T) {
	file := File_internal_pairing_pairingpb_pairing_proto

	t.Run("pair_challenge", func(t *testing.T) {
		assertFields(t, file, "PairChallenge", []wantField{
			{1, "responder_nonce", protoreflect.BytesKind, false},
			{2, "responder_alias", protoreflect.StringKind, false},
			{3, "advertised_addresses", protoreflect.MessageKind, true},
			{4, "proof", protoreflect.BytesKind, false},
			{5, "ephemeral", protoreflect.BoolKind, false},
		})
	})

	t.Run("pair_confirm", func(t *testing.T) {
		assertFields(t, file, "PairConfirm", []wantField{
			{1, "proof", protoreflect.BytesKind, false},
			{2, "initiator_alias", protoreflect.StringKind, false},
			{3, "ephemeral", protoreflect.BoolKind, false},
			{4, "advertised_addresses", protoreflect.MessageKind, true},
		})
	})

	t.Run("absent_decodes_false", func(t *testing.T) {
		t.Run("pair_challenge", func(t *testing.T) {
			encoded, err := proto.Marshal(&PairChallenge{ResponderAlias: "peer"})
			if err != nil {
				t.Fatalf("Marshal: %v", err)
			}
			var after PairChallenge
			if err := proto.Unmarshal(encoded, &after); err != nil {
				t.Fatalf("Unmarshal: %v", err)
			}
			if after.GetEphemeral() {
				t.Fatal("PairChallenge without field 5 decoded with GetEphemeral() true")
			}
		})
		t.Run("pair_confirm", func(t *testing.T) {
			encoded, err := proto.Marshal(&PairConfirm{InitiatorAlias: "peer"})
			if err != nil {
				t.Fatalf("Marshal: %v", err)
			}
			var after PairConfirm
			if err := proto.Unmarshal(encoded, &after); err != nil {
				t.Fatalf("Unmarshal: %v", err)
			}
			if after.GetEphemeral() {
				t.Fatal("PairConfirm without field 3 decoded with GetEphemeral() true")
			}
			if len(after.GetAdvertisedAddresses()) != 0 {
				t.Fatalf("PairConfirm without field 4 decoded with %d addresses, want none", len(after.GetAdvertisedAddresses()))
			}
		})
	})
}

type wantField struct {
	number   protoreflect.FieldNumber
	name     protoreflect.Name
	kind     protoreflect.Kind
	repeated bool
}

func assertFields(t *testing.T, file protoreflect.FileDescriptor, message protoreflect.Name, want []wantField) {
	t.Helper()
	md := file.Messages().ByName(message)
	if md == nil {
		t.Fatalf("message %s not found", message)
	}
	fields := md.Fields()
	for _, w := range want {
		fd := fields.ByNumber(w.number)
		if fd == nil {
			t.Errorf("%s field %d not found", message, w.number)
			continue
		}
		if got := fd.Name(); got != w.name {
			t.Errorf("%s field %d name = %s, want %s", message, w.number, got, w.name)
		}
		if got := fd.Kind(); got != w.kind {
			t.Errorf("%s field %s kind = %s, want %s", message, w.name, got, w.kind)
		}
		if got := fd.IsList(); got != w.repeated {
			t.Errorf("%s field %s is a list = %t, want %t", message, w.name, got, w.repeated)
		}
		if w.repeated {
			continue
		}
		if fd.HasPresence() {
			t.Errorf("%s field %s should not have presence", message, w.name)
		}
		if oneof := fd.ContainingOneof(); oneof != nil {
			t.Errorf("%s field %s belongs to oneof %s, want none", message, w.name, oneof.Name())
		}
		if got, want := fd.Cardinality(), protoreflect.Optional; got != want {
			t.Errorf("%s field %s cardinality = %s, want optional", message, w.name, got)
		}
		if fd.IsMap() {
			t.Errorf("%s field %s should not be a map", message, w.name)
		}
	}
	if got := fields.Len(); got != len(want) {
		t.Errorf("%s field count = %d, want %d", message, got, len(want))
	}
}
