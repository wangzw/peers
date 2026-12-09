package termcmd

import (
	"encoding/json"
	"sort"

	"github.com/wangzw/peers/internal/broker/localpb"
)

// jsonFormatVersion is the value of the format member of every JSON document
// the terminal commands write.
const jsonFormatVersion = 1

// Configuration value type names used by the --json documents.
const (
	configTypeString     = "string"
	configTypeBool       = "bool"
	configTypeInt        = "int"
	configTypeDuration   = "duration"
	configTypeStringList = "string_list"
	configTypeSecret     = "secret"
)

// ConfigValueJSON is the JSON form of one configuration value without its key:
// a typed value carries value, and a secret carries set and no value.
type ConfigValueJSON struct {
	Type  string          `json:"type"`
	Value json.RawMessage `json:"value,omitempty"`
	Set   *bool           `json:"set,omitempty"`
}

// configEntryJSON is one entry of a configuration document.
type configEntryJSON struct {
	Key   string          `json:"key"`
	Type  string          `json:"type"`
	Value json.RawMessage `json:"value,omitempty"`
	Set   *bool           `json:"set,omitempty"`
}

// configDocument is the document `peers-broker config list --json` and
// `peers-broker config get --json` write. Format comes first.
type configDocument struct {
	Format  int               `json:"format"`
	Entries []configEntryJSON `json:"entries"`
}

// configDocumentOf builds the document of entries sorted by key, as the text
// output sorts them.
func configDocumentOf(entries []*localpb.ConfigEntry) configDocument {
	sorted := append([]*localpb.ConfigEntry(nil), entries...)
	sort.SliceStable(sorted, func(i, j int) bool {
		return sorted[i].GetKey() < sorted[j].GetKey()
	})
	doc := configDocument{Format: jsonFormatVersion, Entries: make([]configEntryJSON, 0, len(sorted))}
	for _, entry := range sorted {
		value, ok := configValueJSON(entry.GetValue())
		if !ok {
			// The Broker types every configuration item; one without a type has
			// none the document defines, so it is left out.
			continue
		}
		doc.Entries = append(doc.Entries, configEntryJSON{
			Key:   entry.GetKey(),
			Type:  value.Type,
			Value: value.Value,
			Set:   value.Set,
		})
	}
	return doc
}

// configValueJSON returns the JSON form of v and whether v holds a value. A nil
// value or a ConfigValue with no member set returns false. A secret never reads
// its value.
func configValueJSON(v *localpb.ConfigValue) (ConfigValueJSON, bool) {
	if v == nil {
		return ConfigValueJSON{}, false
	}
	switch value := v.GetValue().(type) {
	case *localpb.ConfigValue_StringValue:
		return typedConfigValue(configTypeString, value.StringValue), true
	case *localpb.ConfigValue_BoolValue:
		return typedConfigValue(configTypeBool, value.BoolValue), true
	case *localpb.ConfigValue_IntValue:
		return typedConfigValue(configTypeInt, value.IntValue), true
	case *localpb.ConfigValue_DurationValue:
		text := ""
		if value.DurationValue != nil {
			text = value.DurationValue.AsDuration().String()
		}
		return typedConfigValue(configTypeDuration, text), true
	case *localpb.ConfigValue_StringListValue:
		// A missing list is an empty list, which encodes as [] and never null.
		values := []string{}
		if value.StringListValue != nil {
			values = append(values, value.StringListValue.GetValues()...)
		}
		return typedConfigValue(configTypeStringList, values), true
	case *localpb.ConfigValue_SecretIsSet:
		set := value.SecretIsSet
		return ConfigValueJSON{Type: configTypeSecret, Set: &set}, true
	default:
		return ConfigValueJSON{}, false
	}
}

func typedConfigValue(typeName string, v any) ConfigValueJSON {
	data, err := EncodeJSONValue(v)
	if err != nil {
		// The value types built here always encode; an impossible failure
		// leaves the value null rather than failing the whole document.
		data = []byte("null")
	}
	return ConfigValueJSON{Type: typeName, Value: json.RawMessage(data)}
}
