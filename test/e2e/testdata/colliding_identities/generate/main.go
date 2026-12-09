// Command generate writes two Ed25519 Broker identities whose fingerprints share
// their first eight hex digits, the fixture
// TestREQAgentMessaging095_AmbiguousFingerprintPrefix uses for the
// ambiguous-prefix requirement. It searches by the birthday bound, about 2^16
// keys.
package main

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"encoding/hex"
	"encoding/pem"
	"flag"
	"fmt"
	"os"
	"path/filepath"

	"github.com/wangzw/peers/internal/pairing"
)

func main() {
	out := flag.String("out", ".", "directory for the a and b identity directories")
	flag.Parse()

	seen := make(map[string]ed25519.PrivateKey)
	for i := 1; ; i++ {
		pub, priv, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		fp := pairing.FingerprintOf(pub)
		prefix := hex.EncodeToString(fp[:])[:8]
		if other, ok := seen[prefix]; ok {
			if err := writeIdentity(filepath.Join(*out, "a"), other); err != nil {
				fmt.Fprintln(os.Stderr, err)
				os.Exit(1)
			}
			if err := writeIdentity(filepath.Join(*out, "b"), priv); err != nil {
				fmt.Fprintln(os.Stderr, err)
				os.Exit(1)
			}
			fmt.Printf("prefix=%s\n", prefix)
			fmt.Printf("a=%x\n", pairing.FingerprintOf(other.Public().(ed25519.PublicKey)))
			fmt.Printf("b=%x\n", fp)
			fmt.Printf("tries=%d\n", i)
			return
		}
		seen[prefix] = priv
	}
}

func writeIdentity(dir string, priv ed25519.PrivateKey) error {
	der, err := x509.MarshalPKCS8PrivateKey(priv)
	if err != nil {
		return err
	}
	data := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der})
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dir, "identity.key"), data, 0o600)
}
