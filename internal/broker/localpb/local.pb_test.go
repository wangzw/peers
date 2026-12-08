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
	file := File_internal_broker_localpb_local_proto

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
				},
			},
			{
				message: "internal.broker.localpb.Registration",
				fields: []field{
					{"name", 1, protoreflect.StringKind, "", "", false},
					{"stable_id", 2, protoreflect.StringKind, "", "", false},
					{"inbox_socket_path", 3, protoreflect.StringKind, "", "", false},
					{"status", 4, protoreflect.EnumKind, "internal.broker.localpb.AgentStatus", "", true},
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
						if fd.HasPresence() {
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

// TestServiceLevelEmbeddedAndBrokerInfoEphemeral checks the embedded service
// level value and that BrokerInfo's ephemeral mark is a plain bool decoding as
// false when the field is absent from the wire.
func TestServiceLevelEmbeddedAndBrokerInfoEphemeral(t *testing.T) {
	t.Run("service_level", func(t *testing.T) {
		ed := File_internal_broker_localpb_local_proto.Enums().ByName("ServiceLevel")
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
