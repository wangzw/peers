//go:build e2e_darwin

package dsutil

import (
	"bytes"
	"encoding/xml"
	"errors"
	"io"
	"slices"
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
