//go:build conformance

package conformance

import (
	"testing"
	"time"

	"github.com/wangzw/peers/test/conformance/lineproto"
)

// TestConformanceInterop has drivers of every language the run includes, on one
// Broker, exchange messages pairwise.
func TestConformanceInterop(t *testing.T) {
	forEachPair(t, "exchange", func(t *testing.T, senderLang, receiverLang *language) {
		s := newScenario(t, senderLang)
		s.StartBroker(brokerOptions{})

		sender := startAgent(t, s, senderLang, "sender", "accept", []string{"interop"})
		receiver := startAgent(t, s, receiverLang, "receiver", "accept", []string{"interop"})
		senderAddress := sender.Do(lineproto.Command{Cmd: "state", ID: "sender-state"}).Address
		address := receiver.Do(lineproto.Command{Cmd: "state", ID: "receiver-state"}).Address
		if address == "" || senderAddress == "" {
			t.Fatalf("a driver has no address")
		}
		result := sender.Do(lineproto.Command{Cmd: "send", ID: "send", To: address, Text: "across", TimeoutMS: 20000})
		if !result.OK {
			t.Fatalf("the send from %s to %s = %+v, want ok", senderLang.name, receiverLang.name, result)
		}
		message := receiver.Expect(func(ev lineproto.Event) bool { return ev.Event == "message" }, 15*time.Second)
		if message.Text != "across" {
			t.Errorf("the received text = %q, want across", message.Text)
		}
		if !fromMatches(message.From, senderAddress) {
			t.Errorf("the message came from %q, want %q with its Broker prefix", message.From, senderAddress)
		}
		sender.Exit()
		receiver.Exit()
	})
}
