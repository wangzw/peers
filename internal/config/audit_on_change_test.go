package config

import (
	"os"
	"testing"
	"time"
)

// TestREQBrokerConfig106_UnchangedSetWritesAndNotifies checks that a Set to the
// value a key already has returns the value, writes the file and notifies the
// subscribers as before, and appends no config_set record.
func TestREQBrokerConfig106_UnchangedSetWritesAndNotifies(t *testing.T) {
	c, path := newValueCore(t, "broker:\n  public: false\n", "")
	installCoreForTest(t, c)

	writes := 0
	realWrite := c.writeFile
	c.writeFile = func(name string, data []byte, mode Mode) error {
		writes++
		return realWrite(name, data, mode)
	}

	notified := make(chan Value, 1)
	Subscribe("broker.public", func(old, new Value) { notified <- new })

	old, err := Set(Actor{Account: "ana", Agent: "hostA/ana"}, "broker.public", boolValue(false))
	if err != nil {
		t.Fatalf("same-value Set error = %v", err)
	}
	if old.Kind != KindBool || old.Bool {
		t.Errorf("same-value Set returned old = %+v, want false", old)
	}
	if writes != 1 {
		t.Errorf("write attempts = %d, want 1", writes)
	}
	select {
	case v := <-notified:
		if v.Kind != KindBool || v.Bool {
			t.Errorf("notification value = %+v, want false", v)
		}
	case <-time.After(eventTimeout):
		t.Error("a same-value Set notified no subscriber")
	}
	if n := countEvent(t, c, EventConfigSet, "broker.public"); n != 0 {
		t.Errorf("config_set records for an unchanged value = %d, want 0", n)
	}

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	doc, err := parseConfigFile(data)
	if err != nil {
		t.Fatalf("the written file does not parse: %v", err)
	}
	if got, ok := doc.values["broker.public"]; !ok || got.Bool {
		t.Errorf("file broker.public = %+v (present %v), want false", got, ok)
	}
}

// TestREQBrokerConfig106_ChangedSetIsAuditedOnce checks that a Set to another
// value appends exactly one config_set record.
func TestREQBrokerConfig106_ChangedSetIsAuditedOnce(t *testing.T) {
	c, _ := newValueCore(t, "broker:\n  public: false\n", "")
	installCoreForTest(t, c)

	old, err := Set(Actor{Account: "ana", Agent: "hostA/ana"}, "broker.public", boolValue(true))
	if err != nil {
		t.Fatalf("Set error = %v", err)
	}
	if old.Kind != KindBool || old.Bool {
		t.Errorf("Set returned old = %+v, want false", old)
	}
	if n := countEvent(t, c, EventConfigSet, "broker.public"); n != 1 {
		t.Errorf("config_set records for a changed value = %d, want 1", n)
	}
}

// TestREQBrokerConfig106_RepeatedSameOfflineValueIsAuditedOnce checks that
// setting broker.offline false, then true, then true again leaves one
// config_set record: only the run that changed the value is audited.
func TestREQBrokerConfig106_RepeatedSameOfflineValueIsAuditedOnce(t *testing.T) {
	c, _ := newValueCore(t, "", "")
	installCoreForTest(t, c)

	for i := 0; i < 2; i++ {
		if _, err := Set(Actor{Account: "ana"}, "broker.offline", boolValue(true)); err != nil {
			t.Fatalf("Set(broker.offline) run %d error = %v", i+1, err)
		}
	}
	if n := countEvent(t, c, EventConfigSet, "broker.offline"); n != 1 {
		t.Errorf("config_set records for broker.offline false -> true -> true = %d, want 1", n)
	}
}
