package relay

import (
	"errors"
	"os"
	"strings"

	"gopkg.in/yaml.v3"

	relayserver "github.com/wangzw/peers/pkg/relay"
)

// ConnectSettings are the relay connection settings a Broker needs from the
// relay configuration file: the canonical relay.address and whether relay.tls
// is self_signed.
type ConnectSettings struct {
	// Address is the canonical relay.address, empty when the file does not set
	// it.
	Address string
	// SelfSigned reports whether relay.tls is self_signed, set or by default.
	SelfSigned bool
}

// ReadConnectSettings reads relay.address and relay.tls from the configuration
// file at path, ignoring the other keys. A file that cannot be read or does not
// parse, and an invalid relay.address or relay.tls, are errors; the error text
// is the cause without the path, because the caller names the file.
func ReadConnectSettings(path string) (ConnectSettings, error) {
	data, err := readRelayConfigFile(path)
	if err != nil {
		return ConnectSettings{}, relayConfigCause(path, err)
	}
	root, err := parseRelayConfig(data)
	if err != nil {
		return ConnectSettings{}, err
	}
	cfg := defaultConfig()
	if err := applyConnectKeys(&cfg, root); err != nil {
		return ConnectSettings{}, err
	}
	return ConnectSettings{Address: cfg.address, SelfSigned: cfg.tls == relayserver.ModeSelfSigned}, nil
}

// applyConnectKeys applies relay.address and relay.tls from root and skips every
// other key, whose validity is not this reader's concern.
func applyConnectKeys(cfg *Config, root *yaml.Node) error {
	if root == nil {
		return nil
	}
	for i := 0; i+1 < len(root.Content); i += 2 {
		if root.Content[i].Value != "relay" || root.Content[i+1].Kind != yaml.MappingNode {
			continue
		}
		section := root.Content[i+1]
		for j := 0; j+1 < len(section.Content); j += 2 {
			leaf := section.Content[j]
			name := "relay." + leaf.Value
			if name != "relay.address" && name != "relay.tls" {
				continue
			}
			if err := cfg.setKey(configKeySpecs[name], leaf.Line, section.Content[j+1]); err != nil {
				return err
			}
		}
	}
	return nil
}

// relayConfigCause returns the cause of a configuration-file read error without
// the path readRelayConfigFile adds.
func relayConfigCause(path string, err error) error {
	var pathErr *os.PathError
	if errors.As(err, &pathErr) {
		return pathErr.Err
	}
	if cause, found := strings.CutPrefix(err.Error(), path+": "); found {
		return errors.New(cause)
	}
	return err
}
