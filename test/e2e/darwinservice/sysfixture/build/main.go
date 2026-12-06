// Command build builds the fixtures the macOS system-level service tests read
// from PEERS_E2E_DARWIN_BIN_DIR. It runs as the invoking account, so no
// root-owned file enters the Go module and build caches.
package main

import (
	"flag"
	"fmt"
	"os"

	"github.com/wangzw/peers/test/e2e/darwinservice/sysfixture"
)

func main() {
	fs := flag.NewFlagSet("sysfixture/build", flag.ContinueOnError)
	out := fs.String("out", "", "absolute directory to write the fixtures to")
	goos := fs.String("goos", "", "GOOS of the built fixtures (default: the host's)")
	goarch := fs.String("goarch", "", "GOARCH of the built fixtures (default: the host's)")
	if err := fs.Parse(os.Args[1:]); err != nil {
		os.Exit(2)
	}
	if *out == "" || fs.NArg() != 0 {
		fmt.Fprintln(os.Stderr, "usage: sysfixture/build -out DIR [-goos GOOS] [-goarch GOARCH]")
		os.Exit(2)
	}
	if err := sysfixture.Build(*out, *goos, *goarch); err != nil {
		fmt.Fprintf(os.Stderr, "sysfixture/build: %v\n", err)
		os.Exit(1)
	}
}
