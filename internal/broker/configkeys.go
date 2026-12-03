package broker

import "github.com/wangzw/peers/internal/config"

// ConfigKeys returns every fixed configuration key in lexicographic order.
func ConfigKeys() []string { return config.KeyNames() }

// ConfigKeyPatterns returns the key patterns that carry a variable part, in
// order, written with <name> for the relay entry's name.
func ConfigKeyPatterns() []string { return config.KeyPatterns() }
