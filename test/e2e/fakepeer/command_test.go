//go:build e2e

package main

import "testing"

// TestDecodeCommandListen checks that the listen command decodes its address.
func TestDecodeCommandListen(t *testing.T) {
	cmd, err := decodeCommand([]byte(`{"cmd":"listen"}`))
	if err != nil {
		t.Fatalf("decode listen: %v", err)
	}
	if cmd.Cmd != "listen" || cmd.Address != "" {
		t.Fatalf("decoded %+v, want cmd listen with an empty address", cmd)
	}

	cmd, err = decodeCommand([]byte(`{"cmd":"listen","address":"127.0.0.1:41000"}`))
	if err != nil {
		t.Fatalf("decode listen with an address: %v", err)
	}
	if cmd.Address != "127.0.0.1:41000" {
		t.Fatalf("decoded address %q, want 127.0.0.1:41000", cmd.Address)
	}
}

// TestDecodeCommandAdvertise checks that the advertise command decodes the
// list it carries and the announcement count.
func TestDecodeCommandAdvertise(t *testing.T) {
	cmd, err := decodeCommand([]byte(`{"cmd":"advertise","count":3,"addresses":[{"kind":"direct","addr":"127.0.0.1:41001"},{"kind":"relay","addr":"relay.example:41002"}]}`))
	if err != nil {
		t.Fatalf("decode advertise: %v", err)
	}
	if cmd.Cmd != "advertise" || cmd.Count != 3 {
		t.Fatalf("decoded %+v, want cmd advertise with count 3", cmd)
	}
	if len(cmd.Addresses) != 2 {
		t.Fatalf("decoded %d addresses, want 2", len(cmd.Addresses))
	}
	if cmd.Addresses[0] != (wireAddress{Kind: "direct", Addr: "127.0.0.1:41001"}) {
		t.Errorf("address 0 = %+v, want direct 127.0.0.1:41001", cmd.Addresses[0])
	}
	if cmd.Addresses[1] != (wireAddress{Kind: "relay", Addr: "relay.example:41002"}) {
		t.Errorf("address 1 = %+v, want relay relay.example:41002", cmd.Addresses[1])
	}
}

// TestDecodeCommandDrop checks that the drop command decodes the peer it names.
func TestDecodeCommandDrop(t *testing.T) {
	cmd, err := decodeCommand([]byte(`{"cmd":"drop","peer":"0102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f20"}`))
	if err != nil {
		t.Fatalf("decode drop: %v", err)
	}
	if cmd.Cmd != "drop" || cmd.Peer != "0102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f20" {
		t.Fatalf("decoded %+v, want cmd drop with the given peer", cmd)
	}
}

// TestDecodeCommandRecordsOnce checks that the records command decodes the
// answer-once option.
func TestDecodeCommandRecordsOnce(t *testing.T) {
	cmd, err := decodeCommand([]byte(`{"cmd":"records","once":true,"records":[]}`))
	if err != nil {
		t.Fatalf("decode records: %v", err)
	}
	if cmd.Cmd != "records" || !cmd.Once {
		t.Fatalf("decoded %+v, want cmd records with once set", cmd)
	}
}

// TestDecodeCommandRejectsMalformedJSON checks that a malformed command is an
// error rather than a command with no name.
func TestDecodeCommandRejectsMalformedJSON(t *testing.T) {
	if _, err := decodeCommand([]byte(`{"cmd":`)); err == nil {
		t.Fatal("decodeCommand accepted malformed JSON")
	}
}
