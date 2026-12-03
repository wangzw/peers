//go:build !peers_testenv

package relay

import (
	"reflect"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/update"
)

func TestRelayUpdateAfterFuncReleaseReturnsTheGivenFunction(t *testing.T) {
	t.Setenv("PEERS_TEST_RELAY_UPDATE_DIVISOR", "3600")
	after := func(time.Duration, func()) update.Timer { return nil }
	got := relayUpdateAfterFunc(after)
	if reflect.ValueOf(got).Pointer() != reflect.ValueOf(after).Pointer() {
		t.Fatalf("relayUpdateAfterFunc returned another function; a release build must use the given one unchanged")
	}
}
