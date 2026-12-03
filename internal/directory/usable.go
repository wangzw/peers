package directory

import (
	"github.com/wangzw/peers/internal/config"
)

// RecognizeRelay reports whether address is a relay address. When it is, it
// returns the address in canonical spelling and the relay's canonical
// host:port; otherwise both strings are empty.
func RecognizeRelay(address string) (canonical, relay string, ok bool) {
	return recognizeRelay(address)
}

// UsableAddress reports whether a is a usable advertised address: a legally
// spelled direct item, or a legally spelled relay item whose relay the local
// Broker holds a relay API key for. It reports false for every other item.
func (d *Directory) UsableAddress(a config.AdvertisedAddr) bool {
	switch a.Kind {
	case config.AdvertisedKindDirect:
		return validDirectAddr(a.Addr)
	case config.AdvertisedKindRelay:
		_, relay, ok := recognizeRelay(a.Addr)
		if !ok {
			return false
		}
		return d.settings.HasRelayKey(relay)
	default:
		return false
	}
}
