package broker

import (
	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/directory"
)

// dirCardAddresses returns the advertised address list the persistence
// directory's card carries. The directory's fingerprint must be set with
// config.SetLocalFingerprint first.
func dirCardAddresses() []config.AdvertisedAddr {
	return config.Advertised()
}

// dirCardUsable reports whether the persistence directory can dial a: a
// legally spelled direct item, or a recognized relay item whose relay
// config.HasRelayKey reports an entry for.
func dirCardUsable(a config.AdvertisedAddr) bool {
	return directory.UsableAddressWith(a, config.HasRelayKey)
}
