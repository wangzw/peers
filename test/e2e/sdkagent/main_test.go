//go:build e2e

package main

import (
	"go/parser"
	"go/token"
	"strconv"
	"strings"
	"testing"
)

// TestMainImportsOnlyTheSDK checks that the probe imports only pkg/peers from
// this module, so it exercises the SDK as a program outside the module would.
func TestMainImportsOnlyTheSDK(t *testing.T) {
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, "main.go", nil, parser.ImportsOnly)
	if err != nil {
		t.Fatalf("parsing main.go: %v", err)
	}
	const sdk = "github.com/wangzw/peers/pkg/peers"
	for _, imp := range file.Imports {
		path, err := strconv.Unquote(imp.Path.Value)
		if err != nil {
			t.Fatalf("reading an import path: %v", err)
		}
		if strings.HasPrefix(path, "github.com/wangzw/peers") && path != sdk {
			t.Errorf("main.go imports %q; the probe may import only %q from this module", path, sdk)
		}
	}
}
