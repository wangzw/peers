package localpb

import (
	"testing"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// TestRegistrationStreamDescriptor pins the RegisterAgent stream contract: the
// messages, field numbers and types, oneof membership, Registration.status's
// presence, the DeliveryOutcome values, and the method's streaming signature.
// The design fixes these names and numbers, so any change must fail here.
func TestRegistrationStreamDescriptor(t *testing.T) {
	file := File_pkg_peers_localpb_local_proto

	t.Run("messages", func(t *testing.T) {
		type field struct {
			name     protoreflect.Name
			number   protoreflect.FieldNumber
			kind     protoreflect.Kind
			typeName protoreflect.FullName // message or enum type; empty for scalars
			oneof    protoreflect.Name     // containing oneof; empty when none
			optional bool                  // explicit proto3 optional presence
		}
		cases := []struct {
			message protoreflect.FullName
			fields  []field
		}{
			{
				message: "internal.broker.localpb.AgentUp",
				fields: []field{
					{"registration", 1, protoreflect.MessageKind, "internal.broker.localpb.Registration", "event", false},
					{"name_report", 2, protoreflect.MessageKind, "internal.broker.localpb.NameReport", "event", false},
					{"status_report", 3, protoreflect.MessageKind, "internal.broker.localpb.StatusReport", "event", false},
					{"delivery_report", 4, protoreflect.MessageKind, "internal.broker.localpb.DeliveryReport", "event", false},
					{"session_report", 5, protoreflect.MessageKind, "internal.broker.localpb.SessionReport", "event", false},
				},
			},
			{
				message: "internal.broker.localpb.Registration",
				fields: []field{
					{"name", 1, protoreflect.StringKind, "", "", false},
					{"stable_id", 2, protoreflect.StringKind, "", "", false},
					{"inbox_socket_path", 3, protoreflect.StringKind, "", "", false},
					{"status", 4, protoreflect.EnumKind, "internal.broker.localpb.AgentStatus", "", true},
					{"session", 5, protoreflect.MessageKind, "internal.broker.localpb.SessionReport", "", false},
				},
			},
			{
				message: "internal.broker.localpb.NameReport",
				fields: []field{
					{"name", 1, protoreflect.StringKind, "", "", false},
				},
			},
			{
				message: "internal.broker.localpb.StatusReport",
				fields: []field{
					{"status", 1, protoreflect.EnumKind, "internal.broker.localpb.AgentStatus", "", false},
				},
			},
			{
				message: "internal.broker.localpb.DeliveryReport",
				fields: []field{
					{"delivery_id", 1, protoreflect.Uint64Kind, "", "", false},
					{"outcome", 2, protoreflect.EnumKind, "internal.broker.localpb.DeliveryOutcome", "", false},
					{"detail", 3, protoreflect.StringKind, "", "", false},
				},
			},
			{
				message: "internal.broker.localpb.AgentDown",
				fields: []field{
					{"registration_complete", 1, protoreflect.MessageKind, "internal.broker.localpb.RegistrationComplete", "event", false},
					{"not_registered", 2, protoreflect.MessageKind, "internal.broker.localpb.RegistrationProblem", "event", false},
					{"agent_changed", 3, protoreflect.MessageKind, "internal.broker.localpb.AgentChangedEvent", "event", false},
					{"delivery", 4, protoreflect.MessageKind, "internal.broker.localpb.Delivery", "event", false},
					{"session_value", 5, protoreflect.MessageKind, "internal.broker.localpb.SessionValue", "event", false},
				},
			},
			{
				message: "internal.broker.localpb.Delivery",
				fields: []field{
					{"delivery_id", 1, protoreflect.Uint64Kind, "", "", false},
					{"message_id", 2, protoreflect.StringKind, "", "", false},
					{"sender", 3, protoreflect.StringKind, "", "", false},
					{"text", 4, protoreflect.StringKind, "", "", false},
					{"time_limit_ms", 5, protoreflect.Uint32Kind, "", "", false},
					{"file", 6, protoreflect.MessageKind, "internal.broker.localpb.FileMessage", "", false},
					{"sender_unique_address", 7, protoreflect.StringKind, "", "", false},
					{"sender_allowed", 8, protoreflect.BoolKind, "", "", false},
				},
			},
		}

		for _, tc := range cases {
			t.Run(string(tc.message.Name()), func(t *testing.T) {
				md := file.Messages().ByName(tc.message.Name())
				if md == nil {
					t.Fatalf("message %s not found", tc.message)
				}
				if got := md.FullName(); got != tc.message {
					t.Fatalf("message full name = %s, want %s", got, tc.message)
				}
				fields := md.Fields()
				if got, want := fields.Len(), len(tc.fields); got != want {
					t.Fatalf("field count = %d, want %d", got, want)
				}
				for _, want := range tc.fields {
					fd := fields.ByName(want.name)
					if fd == nil {
						t.Errorf("field %s not found", want.name)
						continue
					}
					if got := fd.Number(); got != want.number {
						t.Errorf("%s number = %d, want %d", want.name, got, want.number)
					}
					if got := fd.Kind(); got != want.kind {
						t.Errorf("%s kind = %s, want %s", want.name, got, want.kind)
					}
					if got := fd.Cardinality(); got != protoreflect.Optional {
						t.Errorf("%s cardinality = %s, want optional", want.name, got)
					}
					if fd.IsList() || fd.IsMap() {
						t.Errorf("%s should not be repeated or a map", want.name)
					}
					switch want.kind {
					case protoreflect.MessageKind:
						if got := fd.Message().FullName(); got != want.typeName {
							t.Errorf("%s message type = %s, want %s", want.name, got, want.typeName)
						}
					case protoreflect.EnumKind:
						if got := fd.Enum().FullName(); got != want.typeName {
							t.Errorf("%s enum type = %s, want %s", want.name, got, want.typeName)
						}
					}
					oneof := fd.ContainingOneof()
					switch {
					case want.oneof != "":
						if oneof == nil || oneof.IsSynthetic() {
							t.Errorf("%s oneof = %v, want %s", want.name, oneof, want.oneof)
						} else if got := oneof.Name(); got != want.oneof {
							t.Errorf("%s oneof name = %s, want %s", want.name, got, want.oneof)
						}
					case want.optional:
						if oneof == nil || !oneof.IsSynthetic() {
							t.Errorf("%s should be proto3 optional, oneof = %v", want.name, oneof)
						}
						if !fd.HasPresence() {
							t.Errorf("%s should have presence", want.name)
						}
					default:
						if oneof != nil {
							t.Errorf("%s belongs to oneof %s, want none", want.name, oneof.Name())
						}
						// A message field has presence in proto3; scalars do not
						// unless they are explicitly optional.
						if fd.HasPresence() && want.kind != protoreflect.MessageKind {
							t.Errorf("%s should not have presence", want.name)
						}
					}
				}
			})
		}
	})

	t.Run("delivery_outcome", func(t *testing.T) {
		ed := file.Enums().ByName("DeliveryOutcome")
		if ed == nil {
			t.Fatal("enum DeliveryOutcome not found")
		}
		if got := ed.FullName(); got != "internal.broker.localpb.DeliveryOutcome" {
			t.Fatalf("enum full name = %s", got)
		}
		want := []struct {
			name   protoreflect.Name
			number protoreflect.EnumNumber
		}{
			{"DELIVERY_OUTCOME_UNSPECIFIED", 0},
			{"DELIVERY_OUTCOME_ACCEPTED", 1},
			{"DELIVERY_OUTCOME_NOT_ACCEPTED", 2},
			{"DELIVERY_OUTCOME_UNCERTAIN", 3},
		}
		values := ed.Values()
		if got := values.Len(); got != len(want) {
			t.Fatalf("value count = %d, want %d", got, len(want))
		}
		for _, w := range want {
			vd := values.ByName(w.name)
			if vd == nil {
				t.Errorf("enum value %s not found", w.name)
				continue
			}
			if got := vd.Number(); got != w.number {
				t.Errorf("%s number = %d, want %d", w.name, got, w.number)
			}
		}
	})

	t.Run("method", func(t *testing.T) {
		svc := file.Services().ByName("Local")
		if svc == nil {
			t.Fatal("service Local not found")
		}
		md := svc.Methods().ByName("RegisterAgent")
		if md == nil {
			t.Fatal("method RegisterAgent not found")
		}
		if !md.IsStreamingClient() {
			t.Error("RegisterAgent should stream its request")
		}
		if !md.IsStreamingServer() {
			t.Error("RegisterAgent should stream its response")
		}
		if got, want := md.Input().FullName(), protoreflect.FullName("internal.broker.localpb.AgentUp"); got != want {
			t.Errorf("input = %s, want %s", got, want)
		}
		if got, want := md.Output().FullName(), protoreflect.FullName("internal.broker.localpb.AgentDown"); got != want {
			t.Errorf("output = %s, want %s", got, want)
		}
		if got, want := Local_RegisterAgent_FullMethodName, "/internal.broker.localpb.Local/RegisterAgent"; got != want {
			t.Errorf("full method name = %q, want %q", got, want)
		}
	})
}

// TestSessionDescriptor pins the session contract of the local interface: the
// SessionReport, SessionValue and SessionTopic messages with their field
// numbers, kinds, message types and repeated fields, the
// RegistrationComplete.session_scan_interval field, and that ProtocolVersion
// stays 1.
func TestSessionDescriptor(t *testing.T) {
	file := File_pkg_peers_localpb_local_proto

	type field struct {
		name     protoreflect.Name
		number   protoreflect.FieldNumber
		kind     protoreflect.Kind
		typeName protoreflect.FullName // message type; empty for scalars
		list     bool                  // repeated
	}
	messages := []struct {
		message protoreflect.FullName
		fields  []field
	}{
		{
			"internal.broker.localpb.SessionReport",
			[]field{
				{"pid", 1, protoreflect.Uint32Kind, "", false},
				{"started_at_ms", 2, protoreflect.Int64Kind, "", false},
				{"session_id", 3, protoreflect.StringKind, "", false},
				{"continued_from", 4, protoreflect.StringKind, "", false},
				{"default_topics", 5, protoreflect.StringKind, "", true},
				{"memory", 6, protoreflect.MessageKind, "internal.broker.localpb.SessionValue", false},
			},
		},
		{
			"internal.broker.localpb.SessionValue",
			[]field{
				{"session_id", 1, protoreflect.StringKind, "", false},
				{"name", 2, protoreflect.StringKind, "", false},
				{"topics", 3, protoreflect.MessageKind, "internal.broker.localpb.SessionTopic", true},
				{"updated_at_ms", 4, protoreflect.Int64Kind, "", false},
			},
		},
		{
			"internal.broker.localpb.SessionTopic",
			[]field{
				{"name", 1, protoreflect.StringKind, "", false},
				{"is_public", 2, protoreflect.BoolKind, "", false},
				{"description", 3, protoreflect.StringKind, "", false},
			},
		},
	}

	for _, tc := range messages {
		t.Run(string(tc.message.Name()), func(t *testing.T) {
			md := file.Messages().ByName(tc.message.Name())
			if md == nil {
				t.Fatalf("message %s not found", tc.message)
			}
			fields := md.Fields()
			if got, want := fields.Len(), len(tc.fields); got != want {
				t.Fatalf("field count = %d, want %d", got, want)
			}
			for _, want := range tc.fields {
				fd := fields.ByName(want.name)
				if fd == nil {
					t.Errorf("field %s not found", want.name)
					continue
				}
				if got := fd.Number(); got != want.number {
					t.Errorf("%s number = %d, want %d", want.name, got, want.number)
				}
				if got := fd.Kind(); got != want.kind {
					t.Errorf("%s kind = %s, want %s", want.name, got, want.kind)
				}
				if got := fd.IsList(); got != want.list {
					t.Errorf("%s IsList = %v, want %v", want.name, got, want.list)
				}
				if want.kind == protoreflect.MessageKind {
					if got := fd.Message().FullName(); got != want.typeName {
						t.Errorf("%s message type = %s, want %s", want.name, got, want.typeName)
					}
				}
				if oneof := fd.ContainingOneof(); oneof != nil {
					t.Errorf("%s belongs to oneof %s, want none", want.name, oneof.Name())
				}
			}
		})
	}

	t.Run("registration_complete_interval", func(t *testing.T) {
		md := file.Messages().ByName("RegistrationComplete")
		if md == nil {
			t.Fatal("message RegistrationComplete not found")
		}
		fields := md.Fields()
		if fd := fields.ByNumber(6); fd == nil {
			t.Fatalf("RegistrationComplete field 6 not found among %d fields", fields.Len())
		}
		fd := fields.ByName("session_scan_interval")
		if fd == nil {
			t.Fatal("RegistrationComplete.session_scan_interval not found")
		}
		if got, want := fd.Number(), protoreflect.FieldNumber(6); got != want {
			t.Errorf("session_scan_interval number = %d, want %d", got, want)
		}
		if got, want := fd.Kind(), protoreflect.MessageKind; got != want {
			t.Errorf("session_scan_interval kind = %s, want %s", got, want)
		}
		if got, want := fd.Message().FullName(), protoreflect.FullName("google.protobuf.Duration"); got != want {
			t.Errorf("session_scan_interval message type = %s, want %s", got, want)
		}
		if fd.IsList() || fd.IsMap() {
			t.Error("session_scan_interval should not be repeated or a map")
		}
		if oneof := fd.ContainingOneof(); oneof != nil {
			t.Errorf("session_scan_interval belongs to oneof %s, want none", oneof.Name())
		}
	})

	t.Run("protocol_version", func(t *testing.T) {
		if ProtocolVersion != 1 {
			t.Fatalf("ProtocolVersion = %d, want 1", ProtocolVersion)
		}
	})
}

// TestServiceLevelEmbeddedAndBrokerInfoEphemeral checks the embedded service
// level value and that BrokerInfo's ephemeral mark is a plain bool decoding as
// false when the field is absent from the wire.
func TestServiceLevelEmbeddedAndBrokerInfoEphemeral(t *testing.T) {
	t.Run("service_level", func(t *testing.T) {
		ed := File_pkg_peers_localpb_local_proto.Enums().ByName("ServiceLevel")
		if ed == nil {
			t.Fatal("enum ServiceLevel not found")
		}
		want := []struct {
			name   protoreflect.Name
			number protoreflect.EnumNumber
		}{
			{"SERVICE_LEVEL_UNSPECIFIED", 0},
			{"SERVICE_LEVEL_USER", 1},
			{"SERVICE_LEVEL_SYSTEM", 2},
			{"SERVICE_LEVEL_EMBEDDED", 3},
		}
		values := ed.Values()
		if got := values.Len(); got != len(want) {
			t.Fatalf("value count = %d, want %d", got, len(want))
		}
		for _, w := range want {
			vd := values.ByName(w.name)
			if vd == nil {
				t.Errorf("enum value %s not found", w.name)
				continue
			}
			if got := vd.Number(); got != w.number {
				t.Errorf("%s number = %d, want %d", w.name, got, w.number)
			}
		}
		if got, want := ServiceLevel_SERVICE_LEVEL_EMBEDDED, ServiceLevel(3); got != want {
			t.Errorf("ServiceLevel_SERVICE_LEVEL_EMBEDDED = %d, want %d", got, want)
		}
	})

	t.Run("broker_info_field", func(t *testing.T) {
		fields := (&BrokerInfo{}).ProtoReflect().Descriptor().Fields()
		fd := fields.ByNumber(13)
		if fd == nil {
			t.Fatal("BrokerInfo field 13 not found")
		}
		if got, want := fd.Name(), protoreflect.Name("ephemeral"); got != want {
			t.Errorf("field 13 name = %s, want %s", got, want)
		}
		if got, want := fd.Kind(), protoreflect.BoolKind; got != want {
			t.Errorf("field 13 kind = %s, want %s", got, want)
		}
		if got, want := fd.Number(), protoreflect.FieldNumber(13); got != want {
			t.Errorf("field ephemeral number = %d, want %d", got, want)
		}
		if fd.HasPresence() {
			t.Error("field 13 should not have presence")
		}
		if oneof := fd.ContainingOneof(); oneof != nil {
			t.Errorf("field 13 belongs to oneof %s, want none", oneof.Name())
		}
		if got, want := fd.Cardinality(), protoreflect.Optional; got != want {
			t.Errorf("field 13 cardinality = %s, want optional", got)
		}
		if fd.IsList() || fd.IsMap() {
			t.Error("field 13 should not be repeated or a map")
		}
	})

	t.Run("absent_decodes_false", func(t *testing.T) {
		before := &BrokerInfo{Alias: "peer"}
		encoded, err := proto.Marshal(before)
		if err != nil {
			t.Fatalf("Marshal: %v", err)
		}
		var after BrokerInfo
		if err := proto.Unmarshal(encoded, &after); err != nil {
			t.Fatalf("Unmarshal: %v", err)
		}
		if after.GetEphemeral() {
			t.Fatal("BrokerInfo without field 13 decoded with GetEphemeral() true")
		}
	})
}

// TestFileTransferDescriptor pins the file-transfer contract of the local
// interface: the added RPCs, every added message's field numbers and types,
// oneof membership, the added enum values, and that SendRequest.message stays
// outside any oneof and ProtocolVersion stays 1.
func TestFileTransferDescriptor(t *testing.T) {
	file := File_pkg_peers_localpb_local_proto

	type field struct {
		name     protoreflect.Name
		number   protoreflect.FieldNumber
		kind     protoreflect.Kind
		typeName protoreflect.FullName
		oneof    protoreflect.Name
		list     bool
	}
	messages := []struct {
		message protoreflect.FullName
		fields  []field
	}{
		{
			"internal.broker.localpb.SendRequest",
			[]field{
				{"agent_id", 1, protoreflect.StringKind, "", "", false},
				{"to_address", 2, protoreflect.StringKind, "", "", false},
				{"message", 3, protoreflect.StringKind, "", "", false},
				{"file", 4, protoreflect.MessageKind, "internal.broker.localpb.FileMessage", "", false},
				{"message_id", 5, protoreflect.StringKind, "", "", false},
			},
		},
		{
			"internal.broker.localpb.FileMessage",
			[]field{
				{"offer_id", 1, protoreflect.StringKind, "", "", false},
				{"offer", 2, protoreflect.MessageKind, "internal.broker.localpb.FileOffer", "kind", false},
				{"accept", 3, protoreflect.MessageKind, "internal.broker.localpb.FileAccept", "kind", false},
				{"decline", 4, protoreflect.MessageKind, "internal.broker.localpb.FileDecline", "kind", false},
				{"content", 5, protoreflect.MessageKind, "internal.broker.localpb.FileContent", "kind", false},
				{"result", 6, protoreflect.MessageKind, "internal.broker.localpb.FileResult", "kind", false},
			},
		},
		{
			"internal.broker.localpb.FileOffer",
			[]field{
				{"path", 1, protoreflect.StringKind, "", "", false},
				{"path_bytes", 2, protoreflect.BytesKind, "", "", false},
				{"real_path", 3, protoreflect.StringKind, "", "", false},
				{"real_path_bytes", 4, protoreflect.BytesKind, "", "", false},
				{"name", 5, protoreflect.StringKind, "", "", false},
				{"name_bytes", 6, protoreflect.BytesKind, "", "", false},
				{"path_type", 7, protoreflect.StringKind, "", "", false},
				{"size", 8, protoreflect.Uint64Kind, "", "", false},
				{"sha256", 9, protoreflect.StringKind, "", "", false},
				{"mode", 10, protoreflect.Uint32Kind, "", "", false},
				{"owner", 11, protoreflect.MessageKind, "internal.broker.localpb.FileOwner", "", false},
				{"modified", 12, protoreflect.StringKind, "", "", false},
				{"delivery", 13, protoreflect.StringKind, "", "", false},
				{"key", 14, protoreflect.BytesKind, "", "", false},
				{"expires_in_ms", 15, protoreflect.Uint64Kind, "", "", false},
				{"note", 16, protoreflect.StringKind, "", "", false},
				{"media_type", 17, protoreflect.StringKind, "", "", false},
			},
		},
		{
			"internal.broker.localpb.FileOwner",
			[]field{
				{"uid", 1, protoreflect.Uint32Kind, "", "", false},
				{"name", 2, protoreflect.StringKind, "", "", false},
			},
		},
		{
			"internal.broker.localpb.FileAccept",
			[]field{
				{"token", 1, protoreflect.BytesKind, "", "", false},
				{"key", 2, protoreflect.BytesKind, "", "", false},
				{"local_direct_copy", 3, protoreflect.MessageKind, "internal.broker.localpb.LocalDirectCopy", "", false},
			},
		},
		{
			"internal.broker.localpb.LocalDirectCopy",
			[]field{
				{"socket_path", 1, protoreflect.StringKind, "", "", false},
				{"token", 2, protoreflect.BytesKind, "", "", false},
			},
		},
		{
			"internal.broker.localpb.DirectCopyMessage",
			[]field{
				{"source", 1, protoreflect.MessageKind, "internal.broker.localpb.DirectCopySource", "msg", false},
				{"progress", 2, protoreflect.MessageKind, "internal.broker.localpb.DirectCopyProgress", "msg", false},
				{"outcome", 3, protoreflect.MessageKind, "internal.broker.localpb.DirectCopyOutcome", "msg", false},
			},
		},
		{
			"internal.broker.localpb.DirectCopySource",
			[]field{
				{"offer_id", 1, protoreflect.StringKind, "", "", false},
				{"token", 2, protoreflect.BytesKind, "", "", false},
				{"size", 3, protoreflect.Uint64Kind, "", "", false},
				{"sha256", 4, protoreflect.StringKind, "", "", false},
				{"block_sha256", 5, protoreflect.BytesKind, "", "", true},
				{"stat", 6, protoreflect.MessageKind, "internal.broker.localpb.DirectCopyStat", "", false},
			},
		},
		{
			"internal.broker.localpb.DirectCopyStat",
			[]field{
				{"dev", 1, protoreflect.Uint64Kind, "", "", false},
				{"ino", 2, protoreflect.Uint64Kind, "", "", false},
				{"size", 3, protoreflect.Uint64Kind, "", "", false},
				{"mode", 4, protoreflect.Uint32Kind, "", "", false},
				{"uid", 5, protoreflect.Uint32Kind, "", "", false},
				{"gid", 6, protoreflect.Uint32Kind, "", "", false},
				{"mtime_sec", 7, protoreflect.Int64Kind, "", "", false},
				{"mtime_nsec", 8, protoreflect.Int32Kind, "", "", false},
				{"ctime_sec", 9, protoreflect.Int64Kind, "", "", false},
				{"ctime_nsec", 10, protoreflect.Int32Kind, "", "", false},
			},
		},
		{
			"internal.broker.localpb.DirectCopyProgress",
			[]field{
				{"verified_offset", 1, protoreflect.Uint64Kind, "", "", false},
			},
		},
		{
			"internal.broker.localpb.DirectCopyOutcome",
			[]field{
				{"outcome", 1, protoreflect.StringKind, "", "", false},
				{"reason", 2, protoreflect.StringKind, "", "", false},
				{"bytes", 3, protoreflect.Uint64Kind, "", "", false},
			},
		},
		{
			"internal.broker.localpb.ReportFileProgressRequest",
			[]field{
				{"agent_id", 1, protoreflect.StringKind, "", "", false},
				{"offer_id", 2, protoreflect.StringKind, "", "", false},
				{"verified_offset", 3, protoreflect.Uint64Kind, "", "", false},
			},
		},
		{
			"internal.broker.localpb.ReportFileProgressResponse",
			nil,
		},
		{
			"internal.broker.localpb.FileDecline",
			[]field{
				{"reason", 1, protoreflect.StringKind, "", "", false},
				{"note", 2, protoreflect.StringKind, "", "", false},
			},
		},
		{
			"internal.broker.localpb.FileContent",
			[]field{
				{"token", 1, protoreflect.BytesKind, "", "", false},
				{"raw", 2, protoreflect.BytesKind, "", "", false},
				{"name", 3, protoreflect.StringKind, "", "", false},
				{"media_type", 4, protoreflect.StringKind, "", "", false},
			},
		},
		{
			"internal.broker.localpb.FileResult",
			[]field{
				{"outcome", 1, protoreflect.StringKind, "", "", false},
				{"reason", 2, protoreflect.StringKind, "", "", false},
				{"bytes", 3, protoreflect.Uint64Kind, "", "", false},
				{"security_warning", 4, protoreflect.BoolKind, "", "", false},
			},
		},
		{
			"internal.broker.localpb.TransferUp",
			[]field{
				{"open", 1, protoreflect.MessageKind, "internal.broker.localpb.TransferOpen", "msg", false},
				{"record", 2, protoreflect.BytesKind, "", "msg", false},
			},
		},
		{
			"internal.broker.localpb.TransferOpen",
			[]field{
				{"agent_id", 1, protoreflect.StringKind, "", "", false},
				{"offer_id", 2, protoreflect.StringKind, "", "", false},
				{"peer_address", 3, protoreflect.StringKind, "", "", false},
				{"direct_transport", 4, protoreflect.BoolKind, "", "", false},
			},
		},
		{
			"internal.broker.localpb.TransferDown",
			[]field{
				{"opened", 1, protoreflect.MessageKind, "internal.broker.localpb.TransferOpened", "msg", false},
				{"record", 2, protoreflect.BytesKind, "", "msg", false},
				{"handoff", 3, protoreflect.MessageKind, "internal.broker.localpb.TransferHandoff", "msg", false},
			},
		},
		{
			"internal.broker.localpb.TransferOpened",
			[]field{
				{"path", 1, protoreflect.EnumKind, "internal.broker.localpb.TransferPath", "", false},
			},
		},
		{
			"internal.broker.localpb.TransferHandoff",
			[]field{
				{"endpoint", 1, protoreflect.StringKind, "", "", false},
				{"token", 2, protoreflect.BytesKind, "", "", false},
				{"offer_id", 3, protoreflect.StringKind, "", "", false},
				{"agent_id", 4, protoreflect.StringKind, "", "", false},
				{"role", 5, protoreflect.StringKind, "", "", false},
			},
		},
		{
			"internal.broker.localpb.DirectTransferHello",
			[]field{
				{"token", 1, protoreflect.BytesKind, "", "", false},
				{"offer_id", 2, protoreflect.StringKind, "", "", false},
				{"agent_id", 3, protoreflect.StringKind, "", "", false},
				{"role", 4, protoreflect.StringKind, "", "", false},
			},
		},
		{
			"internal.broker.localpb.DirectTransferGrant",
			[]field{
				{"ready", 1, protoreflect.BoolKind, "", "", false},
			},
		},
		{
			"internal.broker.localpb.TransferRecord",
			[]field{
				{"start", 1, protoreflect.MessageKind, "internal.broker.localpb.TransferStart", "record", false},
				{"ready", 2, protoreflect.MessageKind, "internal.broker.localpb.TransferReady", "record", false},
				{"sealed", 3, protoreflect.BytesKind, "", "record", false},
				{"abort", 4, protoreflect.MessageKind, "internal.broker.localpb.TransferAbort", "record", false},
			},
		},
		{
			"internal.broker.localpb.TransferStart",
			[]field{
				{"offer_id", 1, protoreflect.StringKind, "", "", false},
				{"token", 2, protoreflect.BytesKind, "", "", false},
				{"nonce", 3, protoreflect.BytesKind, "", "", false},
			},
		},
		{
			"internal.broker.localpb.TransferReady",
			[]field{
				{"nonce", 1, protoreflect.BytesKind, "", "", false},
				{"resume", 2, protoreflect.BytesKind, "", "", false},
			},
		},
		{
			"internal.broker.localpb.TransferAbort",
			[]field{
				{"reason", 1, protoreflect.StringKind, "", "", false},
				{"detail", 2, protoreflect.StringKind, "", "", false},
			},
		},
		{
			"internal.broker.localpb.SealedBody",
			[]field{
				{"data", 1, protoreflect.MessageKind, "internal.broker.localpb.TransferData", "body", false},
				{"ack", 2, protoreflect.MessageKind, "internal.broker.localpb.TransferAck", "body", false},
				{"end", 3, protoreflect.MessageKind, "internal.broker.localpb.TransferEnd", "body", false},
				{"done", 4, protoreflect.MessageKind, "internal.broker.localpb.TransferDone", "body", false},
				{"abort", 5, protoreflect.MessageKind, "internal.broker.localpb.TransferAbort", "body", false},
				{"resume", 6, protoreflect.MessageKind, "internal.broker.localpb.TransferResume", "body", false},
			},
		},
		{
			"internal.broker.localpb.TransferData",
			[]field{
				{"offset", 1, protoreflect.Uint64Kind, "", "", false},
				{"data", 2, protoreflect.BytesKind, "", "", false},
			},
		},
		{
			"internal.broker.localpb.TransferAck",
			[]field{
				{"offset", 1, protoreflect.Uint64Kind, "", "", false},
			},
		},
		{
			"internal.broker.localpb.TransferEnd",
			nil,
		},
		{
			"internal.broker.localpb.TransferDone",
			nil,
		},
		{
			"internal.broker.localpb.TransferResume",
			[]field{
				{"offset", 1, protoreflect.Uint64Kind, "", "", false},
			},
		},
		{
			"internal.broker.localpb.FilePolicyRequest",
			[]field{
				{"agent_id", 1, protoreflect.StringKind, "", "", false},
			},
		},
		{
			"internal.broker.localpb.FilePolicy",
			[]field{
				{"receive_dir", 1, protoreflect.StringKind, "", "", false},
				{"receive_quota_mib", 2, protoreflect.Uint64Kind, "", "", false},
				{"min_free_mib", 3, protoreflect.Uint64Kind, "", "", false},
				{"no_write_dirs", 4, protoreflect.StringKind, "", "", true},
				{"never_send", 5, protoreflect.StringKind, "", "", true},
				{"offer_lifetime", 6, protoreflect.MessageKind, "google.protobuf.Duration", "", false},
				{"resume_window", 7, protoreflect.MessageKind, "google.protobuf.Duration", "", false},
				{"stall_timeout", 8, protoreflect.MessageKind, "google.protobuf.Duration", "", false},
			},
		},
		{
			"internal.broker.localpb.FileEventRequest",
			[]field{
				{"agent_id", 1, protoreflect.StringKind, "", "", false},
				{"kind", 2, protoreflect.EnumKind, "internal.broker.localpb.AuditEventKind", "", false},
				{"offer_id", 3, protoreflect.StringKind, "", "", false},
				{"detail", 4, protoreflect.StringKind, "", "", false},
			},
		},
		{
			"internal.broker.localpb.FileEventResponse",
			nil,
		},
		{
			"internal.broker.localpb.FileSecurityEvents",
			[]field{
				{"count", 1, protoreflect.Uint64Kind, "", "", false},
				{"since", 2, protoreflect.MessageKind, "google.protobuf.Timestamp", "", false},
				{"all_accounts", 3, protoreflect.BoolKind, "", "", false},
			},
		},
		{
			"internal.broker.localpb.TargetRef",
			[]field{
				{"address", 1, protoreflect.StringKind, "", "", false},
				{"account", 2, protoreflect.StringKind, "", "", false},
			},
		},
	}

	for _, tc := range messages {
		t.Run(string(tc.message.Name()), func(t *testing.T) {
			md := file.Messages().ByName(tc.message.Name())
			if md == nil {
				t.Fatalf("message %s not found", tc.message)
			}
			fields := md.Fields()
			if got, want := fields.Len(), len(tc.fields); got != want {
				t.Fatalf("field count = %d, want %d", got, want)
			}
			for _, want := range tc.fields {
				fd := fields.ByName(want.name)
				if fd == nil {
					t.Errorf("field %s not found", want.name)
					continue
				}
				if got := fd.Number(); got != want.number {
					t.Errorf("%s number = %d, want %d", want.name, got, want.number)
				}
				if got := fd.Kind(); got != want.kind {
					t.Errorf("%s kind = %s, want %s", want.name, got, want.kind)
				}
				if got := fd.IsList(); got != want.list {
					t.Errorf("%s IsList = %v, want %v", want.name, got, want.list)
				}
				switch want.kind {
				case protoreflect.MessageKind:
					if got := fd.Message().FullName(); got != want.typeName {
						t.Errorf("%s message type = %s, want %s", want.name, got, want.typeName)
					}
				case protoreflect.EnumKind:
					if got := fd.Enum().FullName(); got != want.typeName {
						t.Errorf("%s enum type = %s, want %s", want.name, got, want.typeName)
					}
				}
				oneof := fd.ContainingOneof()
				switch {
				case want.oneof != "":
					if oneof == nil || oneof.IsSynthetic() || oneof.Name() != want.oneof {
						t.Errorf("%s oneof = %v, want %s", want.name, oneof, want.oneof)
					}
				default:
					if oneof != nil {
						t.Errorf("%s belongs to oneof %s, want none", want.name, oneof.Name())
					}
				}
			}
		})
	}

	t.Run("added_fields_on_existing_messages", func(t *testing.T) {
		cases := []struct {
			message  protoreflect.FullName
			name     protoreflect.Name
			number   protoreflect.FieldNumber
			typeName protoreflect.FullName
		}{
			{"internal.broker.localpb.StatusResponse", "file_security_events", 15, "internal.broker.localpb.FileSecurityEvents"},
			{"internal.broker.localpb.AuditEvent", "target", 11, "internal.broker.localpb.TargetRef"},
		}
		for _, c := range cases {
			md := file.Messages().ByName(c.message.Name())
			if md == nil {
				t.Fatalf("message %s not found", c.message)
			}
			fd := md.Fields().ByName(c.name)
			if fd == nil {
				t.Errorf("%s.%s not found", c.message.Name(), c.name)
				continue
			}
			if got := fd.Number(); got != c.number {
				t.Errorf("%s.%s number = %d, want %d", c.message.Name(), c.name, got, c.number)
			}
			if got := fd.Kind(); got != protoreflect.MessageKind {
				t.Errorf("%s.%s kind = %s, want message", c.message.Name(), c.name, got)
			}
			if got := fd.Message().FullName(); got != c.typeName {
				t.Errorf("%s.%s type = %s, want %s", c.message.Name(), c.name, got, c.typeName)
			}
		}
	})

	t.Run("send_message_outside_oneof", func(t *testing.T) {
		fd := (&SendRequest{}).ProtoReflect().Descriptor().Fields().ByName("message")
		if fd == nil {
			t.Fatal("SendRequest.message not found")
		}
		if oneof := fd.ContainingOneof(); oneof != nil {
			t.Fatalf("SendRequest.message belongs to oneof %s, want none", oneof.Name())
		}
	})

	enums := []struct {
		name   protoreflect.Name
		values map[protoreflect.Name]protoreflect.EnumNumber
	}{
		{
			"AuditEventKind",
			map[protoreflect.Name]protoreflect.EnumNumber{
				"AUDIT_EVENT_KIND_FILE_TOKEN_REJECTED":   17,
				"AUDIT_EVENT_KIND_FILE_CONTENT_MISMATCH": 18,
				"AUDIT_EVENT_KIND_FILE_SEND_REFUSED":     19,
				"AUDIT_EVENT_KIND_FILE_WRITE_REFUSED":    20,
				"AUDIT_EVENT_KIND_FILE_TRANSFER_REFUSED": 21,
				"AUDIT_EVENT_KIND_PEER_ADDED":            22,
			},
		},
		{
			"ErrorCode",
			map[protoreflect.Name]protoreflect.EnumNumber{
				"ERROR_CODE_CONNECTION_LOST": 21,
				"ERROR_CODE_REFUSED":         22,
				"ERROR_CODE_BUSY":            23,
			},
		},
		{
			"TransferPath",
			map[protoreflect.Name]protoreflect.EnumNumber{
				"TRANSFER_PATH_UNSPECIFIED": 0,
				"TRANSFER_PATH_DIRECT":      1,
				"TRANSFER_PATH_RELAYED":     2,
				"TRANSFER_PATH_LOCAL":       3,
			},
		},
	}
	for _, tc := range enums {
		t.Run(string(tc.name), func(t *testing.T) {
			ed := file.Enums().ByName(tc.name)
			if ed == nil {
				t.Fatalf("enum %s not found", tc.name)
			}
			for name, number := range tc.values {
				vd := ed.Values().ByName(name)
				if vd == nil {
					t.Errorf("enum value %s not found", name)
					continue
				}
				if got := vd.Number(); got != number {
					t.Errorf("%s number = %d, want %d", name, got, number)
				}
			}
		})
	}

	t.Run("methods", func(t *testing.T) {
		svc := file.Services().ByName("Local")
		if svc == nil {
			t.Fatal("service Local not found")
		}
		cases := []struct {
			method        protoreflect.Name
			client        bool
			server        bool
			input, output protoreflect.FullName
		}{
			{"Transfer", true, true, "internal.broker.localpb.TransferUp", "internal.broker.localpb.TransferDown"},
			{"ExportCard", false, false, "internal.broker.localpb.ExportCardRequest", "internal.broker.localpb.ExportCardResponse"},
			{"AddPeer", false, false, "internal.broker.localpb.AddPeerRequest", "internal.broker.localpb.AddPeerResponse"},
			{"GetFilePolicy", false, false, "internal.broker.localpb.FilePolicyRequest", "internal.broker.localpb.FilePolicy"},
			{"ReportFileEvent", false, false, "internal.broker.localpb.FileEventRequest", "internal.broker.localpb.FileEventResponse"},
			{"ReportFileProgress", false, false, "internal.broker.localpb.ReportFileProgressRequest", "internal.broker.localpb.ReportFileProgressResponse"},
		}
		for _, c := range cases {
			md := svc.Methods().ByName(c.method)
			if md == nil {
				t.Errorf("method %s not found", c.method)
				continue
			}
			if got := md.IsStreamingClient(); got != c.client {
				t.Errorf("%s IsStreamingClient = %v, want %v", c.method, got, c.client)
			}
			if got := md.IsStreamingServer(); got != c.server {
				t.Errorf("%s IsStreamingServer = %v, want %v", c.method, got, c.server)
			}
			if got := md.Input().FullName(); got != c.input {
				t.Errorf("%s input = %s, want %s", c.method, got, c.input)
			}
			if got := md.Output().FullName(); got != c.output {
				t.Errorf("%s output = %s, want %s", c.method, got, c.output)
			}
		}
	})

	t.Run("protocol_version", func(t *testing.T) {
		if ProtocolVersion != 1 {
			t.Fatalf("ProtocolVersion = %d, want 1", ProtocolVersion)
		}
	})
}

// TestRedialDescriptor pins the Redial contract of the local interface: the
// request and response field numbers, kinds and types, the unary Redial method,
// and that ProtocolVersion stays 1.
func TestRedialDescriptor(t *testing.T) {
	file := File_pkg_peers_localpb_local_proto

	type field struct {
		name     protoreflect.Name
		number   protoreflect.FieldNumber
		kind     protoreflect.Kind
		typeName protoreflect.FullName
	}
	messages := []struct {
		message protoreflect.FullName
		fields  []field
	}{
		{
			"internal.broker.localpb.RedialRequest",
			[]field{
				{"broker", 1, protoreflect.StringKind, ""},
				{"agent_id", 2, protoreflect.StringKind, ""},
			},
		},
		{
			"internal.broker.localpb.RedialResponse",
			[]field{
				{"alias", 1, protoreflect.StringKind, ""},
				{"fingerprint", 2, protoreflect.BytesKind, ""},
				{"link_outcome", 3, protoreflect.EnumKind, "internal.broker.localpb.ConnectLinkOutcome"},
				{"link_path", 4, protoreflect.EnumKind, "internal.broker.localpb.LinkPath"},
				{"relay_address", 5, protoreflect.StringKind, ""},
				{"status_detail", 6, protoreflect.StringKind, ""},
				{"role", 7, protoreflect.EnumKind, "internal.broker.localpb.PeerRole"},
			},
		},
	}
	for _, tc := range messages {
		t.Run(string(tc.message.Name()), func(t *testing.T) {
			md := file.Messages().ByName(tc.message.Name())
			if md == nil {
				t.Fatalf("message %s not found", tc.message)
			}
			fields := md.Fields()
			if got, want := fields.Len(), len(tc.fields); got != want {
				t.Fatalf("field count = %d, want %d", got, want)
			}
			for _, want := range tc.fields {
				fd := fields.ByName(want.name)
				if fd == nil {
					t.Errorf("field %s not found", want.name)
					continue
				}
				if got := fd.Number(); got != want.number {
					t.Errorf("%s number = %d, want %d", want.name, got, want.number)
				}
				if got := fd.Kind(); got != want.kind {
					t.Errorf("%s kind = %s, want %s", want.name, got, want.kind)
				}
				if fd.IsList() || fd.IsMap() {
					t.Errorf("%s should not be repeated or a map", want.name)
				}
				switch want.kind {
				case protoreflect.EnumKind:
					if got := fd.Enum().FullName(); got != want.typeName {
						t.Errorf("%s enum type = %s, want %s", want.name, got, want.typeName)
					}
				case protoreflect.MessageKind:
					if got := fd.Message().FullName(); got != want.typeName {
						t.Errorf("%s message type = %s, want %s", want.name, got, want.typeName)
					}
				}
				if oneof := fd.ContainingOneof(); oneof != nil {
					t.Errorf("%s belongs to oneof %s, want none", want.name, oneof.Name())
				}
			}
		})
	}

	t.Run("method", func(t *testing.T) {
		svc := file.Services().ByName("Local")
		if svc == nil {
			t.Fatal("service Local not found")
		}
		md := svc.Methods().ByName("Redial")
		if md == nil {
			t.Fatal("method Redial not found")
		}
		if md.IsStreamingClient() || md.IsStreamingServer() {
			t.Error("Redial should not stream")
		}
		if got, want := md.Input().FullName(), protoreflect.FullName("internal.broker.localpb.RedialRequest"); got != want {
			t.Errorf("Redial input = %s, want %s", got, want)
		}
		if got, want := md.Output().FullName(), protoreflect.FullName("internal.broker.localpb.RedialResponse"); got != want {
			t.Errorf("Redial output = %s, want %s", got, want)
		}
	})

	t.Run("protocol_version", func(t *testing.T) {
		if ProtocolVersion != 1 {
			t.Fatalf("ProtocolVersion = %d, want 1", ProtocolVersion)
		}
	})
}

// TestCardCallsDescriptor pins the card-call contract of the local interface:
// the four messages and their field numbers, kinds and repeated fields, the
// ExportCard and AddPeer unary methods, and that ProtocolVersion stays 1.
func TestCardCallsDescriptor(t *testing.T) {
	file := File_pkg_peers_localpb_local_proto

	type field struct {
		name     protoreflect.Name
		number   protoreflect.FieldNumber
		kind     protoreflect.Kind
		typeName protoreflect.FullName // message or enum type; empty for scalars
		list     bool                  // repeated
	}
	messages := []struct {
		message protoreflect.FullName
		fields  []field
	}{
		{
			"internal.broker.localpb.ExportCardRequest",
			nil,
		},
		{
			"internal.broker.localpb.ExportCardResponse",
			[]field{
				{"card", 1, protoreflect.StringKind, "", false},
				{"fingerprint", 2, protoreflect.StringKind, "", false},
				{"alias", 3, protoreflect.StringKind, "", false},
				{"addresses", 4, protoreflect.MessageKind, "internal.broker.localpb.AdvertisedAddress", true},
			},
		},
		{
			"internal.broker.localpb.AddPeerRequest",
			[]field{
				{"card", 1, protoreflect.StringKind, "", false},
				{"role", 2, protoreflect.EnumKind, "internal.broker.localpb.PeerRole", false},
				{"agent_id", 3, protoreflect.StringKind, "", false},
			},
		},
		{
			"internal.broker.localpb.AddPeerResponse",
			[]field{
				{"fingerprint", 1, protoreflect.StringKind, "", false},
				{"alias", 2, protoreflect.StringKind, "", false},
				{"role", 3, protoreflect.EnumKind, "internal.broker.localpb.PeerRole", false},
				{"replaced", 4, protoreflect.BoolKind, "", false},
				{"usable", 5, protoreflect.BoolKind, "", false},
				{"relays_without_entry", 6, protoreflect.StringKind, "", true},
			},
		},
	}
	for _, tc := range messages {
		t.Run(string(tc.message.Name()), func(t *testing.T) {
			md := file.Messages().ByName(tc.message.Name())
			if md == nil {
				t.Fatalf("message %s not found", tc.message)
			}
			fields := md.Fields()
			if got, want := fields.Len(), len(tc.fields); got != want {
				t.Fatalf("field count = %d, want %d", got, want)
			}
			for _, want := range tc.fields {
				fd := fields.ByName(want.name)
				if fd == nil {
					t.Errorf("field %s not found", want.name)
					continue
				}
				if got := fd.Number(); got != want.number {
					t.Errorf("%s number = %d, want %d", want.name, got, want.number)
				}
				if got := fd.Kind(); got != want.kind {
					t.Errorf("%s kind = %s, want %s", want.name, got, want.kind)
				}
				if got := fd.IsList(); got != want.list {
					t.Errorf("%s IsList = %v, want %v", want.name, got, want.list)
				}
				switch want.kind {
				case protoreflect.MessageKind:
					if got := fd.Message().FullName(); got != want.typeName {
						t.Errorf("%s message type = %s, want %s", want.name, got, want.typeName)
					}
				case protoreflect.EnumKind:
					if got := fd.Enum().FullName(); got != want.typeName {
						t.Errorf("%s enum type = %s, want %s", want.name, got, want.typeName)
					}
				}
				if oneof := fd.ContainingOneof(); oneof != nil {
					t.Errorf("%s belongs to oneof %s, want none", want.name, oneof.Name())
				}
			}
		})
	}

	t.Run("methods", func(t *testing.T) {
		svc := file.Services().ByName("Local")
		if svc == nil {
			t.Fatal("service Local not found")
		}
		cases := []struct {
			method        protoreflect.Name
			input, output protoreflect.FullName
		}{
			{"ExportCard", "internal.broker.localpb.ExportCardRequest", "internal.broker.localpb.ExportCardResponse"},
			{"AddPeer", "internal.broker.localpb.AddPeerRequest", "internal.broker.localpb.AddPeerResponse"},
		}
		for _, c := range cases {
			md := svc.Methods().ByName(c.method)
			if md == nil {
				t.Errorf("method %s not found", c.method)
				continue
			}
			if md.IsStreamingClient() || md.IsStreamingServer() {
				t.Errorf("%s should not stream", c.method)
			}
			if got := md.Input().FullName(); got != c.input {
				t.Errorf("%s input = %s, want %s", c.method, got, c.input)
			}
			if got := md.Output().FullName(); got != c.output {
				t.Errorf("%s output = %s, want %s", c.method, got, c.output)
			}
		}
	})

	t.Run("protocol_version", func(t *testing.T) {
		if ProtocolVersion != 1 {
			t.Fatalf("ProtocolVersion = %d, want 1", ProtocolVersion)
		}
	})
}
