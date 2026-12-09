//go:build e2e_darwin || !e2e

package dsutil

import (
	"bytes"
	"encoding/xml"
	"errors"
	"io"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// ProgramArguments parses the ProgramArguments array of a launchd plist.
func ProgramArguments(data []byte) ([]string, error) {
	var doc struct {
		Dict struct {
			ProgramArguments []string `xml:"array>string"`
		} `xml:"dict"`
	}
	if err := xml.Unmarshal(data, &doc); err != nil {
		return nil, err
	}
	return doc.Dict.ProgramArguments, nil
}

// AssertProgramArguments checks that the plist named source starts want.
func AssertProgramArguments(t *testing.T, source string, data []byte, want []string) {
	t.Helper()
	got, err := ProgramArguments(data)
	if err != nil {
		t.Fatalf("parsing %s: %v", source, err)
	}
	if !slices.Equal(got, want) {
		t.Errorf("ProgramArguments of %s = %q, want %q", source, got, want)
	}
}

// PlistKeyString returns the string value of key in the plist named source, or
// "" when the key or its value is absent.
func PlistKeyString(t *testing.T, source string, data []byte, key string) string {
	t.Helper()
	dec := xml.NewDecoder(bytes.NewReader(data))
	for {
		tok, err := dec.Token()
		if errors.Is(err, io.EOF) {
			return ""
		}
		if err != nil {
			t.Fatalf("parsing %s: %v", source, err)
		}
		start, ok := tok.(xml.StartElement)
		if !ok || start.Name.Local != "key" {
			continue
		}
		var name string
		if err := dec.DecodeElement(&name, &start); err != nil {
			t.Fatalf("parsing a plist key in %s: %v", source, err)
		}
		if name != key {
			continue
		}
		for {
			tok, err := dec.Token()
			if err != nil {
				t.Fatalf("parsing the value of %s in %s: %v", key, source, err)
			}
			value, ok := tok.(xml.StartElement)
			if !ok {
				continue
			}
			var text string
			if err := dec.DecodeElement(&text, &value); err != nil {
				t.Fatalf("parsing the value of %s in %s: %v", key, source, err)
			}
			return text
		}
	}
}

// Plist parses a launchd plist into its top-level dict, with nested dicts and
// arrays as map[string]any and []any, so two plists compare as trees where
// whitespace carries no meaning.
func Plist(data []byte) (map[string]any, error) {
	dec := xml.NewDecoder(bytes.NewReader(data))
	var parse func(start xml.StartElement) (any, error)
	parse = func(start xml.StartElement) (any, error) {
		switch start.Name.Local {
		case "dict":
			out := map[string]any{}
			for {
				tok, err := dec.Token()
				if err != nil {
					return nil, err
				}
				if end, ok := tok.(xml.EndElement); ok && end.Name.Local == "dict" {
					return out, nil
				}
				key, ok := tok.(xml.StartElement)
				if !ok || key.Name.Local != "key" {
					continue
				}
				var name string
				if err := dec.DecodeElement(&name, &key); err != nil {
					return nil, err
				}
				for {
					tok, err := dec.Token()
					if err != nil {
						return nil, err
					}
					value, ok := tok.(xml.StartElement)
					if !ok {
						continue
					}
					parsed, err := parse(value)
					if err != nil {
						return nil, err
					}
					out[name] = parsed
					break
				}
			}
		case "array":
			var out []any
			for {
				tok, err := dec.Token()
				if err != nil {
					return nil, err
				}
				if end, ok := tok.(xml.EndElement); ok && end.Name.Local == "array" {
					return out, nil
				}
				value, ok := tok.(xml.StartElement)
				if !ok {
					continue
				}
				parsed, err := parse(value)
				if err != nil {
					return nil, err
				}
				out = append(out, parsed)
			}
		case "string":
			var text string
			if err := dec.DecodeElement(&text, &start); err != nil {
				return nil, err
			}
			return text, nil
		case "integer":
			var text string
			if err := dec.DecodeElement(&text, &start); err != nil {
				return nil, err
			}
			n, err := strconv.Atoi(strings.TrimSpace(text))
			if err != nil {
				return nil, err
			}
			return n, nil
		case "real":
			var text string
			if err := dec.DecodeElement(&text, &start); err != nil {
				return nil, err
			}
			f, err := strconv.ParseFloat(strings.TrimSpace(text), 64)
			if err != nil {
				return nil, err
			}
			return f, nil
		case "data", "date":
			var text string
			if err := dec.DecodeElement(&text, &start); err != nil {
				return nil, err
			}
			return strings.TrimSpace(text), nil
		case "true":
			var text string
			if err := dec.DecodeElement(&text, &start); err != nil {
				return nil, err
			}
			return true, nil
		case "false":
			var text string
			if err := dec.DecodeElement(&text, &start); err != nil {
				return nil, err
			}
			return false, nil
		default:
			var text string
			if err := dec.DecodeElement(&text, &start); err != nil {
				return nil, err
			}
			return text, nil
		}
	}
	for {
		tok, err := dec.Token()
		if err != nil {
			return nil, err
		}
		if start, ok := tok.(xml.StartElement); ok && start.Name.Local == "plist" {
			for {
				tok, err := dec.Token()
				if err != nil {
					return nil, err
				}
				if start, ok := tok.(xml.StartElement); ok {
					value, err := parse(start)
					if err != nil {
						return nil, err
					}
					dict, ok := value.(map[string]any)
					if !ok {
						return nil, errors.New("the plist root is not a dict")
					}
					return dict, nil
				}
			}
		}
	}
}

// WithoutKeys returns a shallow copy of tree without the named keys.
func WithoutKeys(tree map[string]any, keys ...string) map[string]any {
	out := make(map[string]any, len(tree))
	for k, v := range tree {
		out[k] = v
	}
	for _, k := range keys {
		delete(out, k)
	}
	return out
}

// WithoutEnvironmentEntries returns a copy of tree whose EnvironmentVariables
// dict lacks the named entries; a dict left empty counts as absent.
func WithoutEnvironmentEntries(tree map[string]any, names ...string) map[string]any {
	out := WithoutKeys(tree)
	env, ok := out["EnvironmentVariables"].(map[string]any)
	if !ok {
		return out
	}
	kept := WithoutKeys(env, names...)
	if len(kept) == 0 {
		delete(out, "EnvironmentVariables")
		return out
	}
	out["EnvironmentVariables"] = kept
	return out
}
