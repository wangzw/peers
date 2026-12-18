package termcmd

import (
	"context"
	"errors"

	"github.com/wangzw/peers/pkg/peers/localpb"
)

// AddressBroker carries a Broker's alias and its 32-byte identity fingerprint.
type AddressBroker struct {
	Alias       string
	Fingerprint [32]byte
}

const brokerDegradedListText = "the Broker cannot list other Brokers while it runs degraded (diagnostics only); run peers-broker status for the reason and the fix"

const missingFingerprintText = "the Broker reports no fingerprint; peers-broker status shows why"

// LocalAddressBroker connects to the selected Broker, performs the version
// handshake and returns the Broker's alias and identity fingerprint from Status,
// whose call is bounded by UnaryTimeout. A differing local protocol version is
// reported as a *VersionMismatchError or the Broker's refusal text; a Broker that
// runs diagnostics only or reports a fingerprint that is not 32 bytes long yields
// an error naming peers-broker status.
func LocalAddressBroker(ctx context.Context, sel Selector) (AddressBroker, error) {
	client, _, closeConn, err := dial(ctx, sel)
	if err != nil {
		return AddressBroker{}, err
	}
	defer closeConn()

	callCtx, cancel := context.WithTimeout(ctx, UnaryTimeout)
	defer cancel()

	resp, err := client.Status(callCtx, &localpb.StatusRequest{})
	if err != nil {
		return AddressBroker{}, describedError(err)
	}
	fp := resp.GetFingerprint()
	if len(fp) != 32 {
		return AddressBroker{}, errors.New(missingFingerprintText)
	}
	out := AddressBroker{Alias: resp.GetAlias()}
	copy(out.Fingerprint[:], fp)
	return out, nil
}

// PairedAddressBrokers connects to the selected Broker, performs the version
// handshake and returns its paired Brokers in the order ListBrokers gives them,
// skipping entries whose fingerprint is not 32 bytes long. The ListBrokers call
// is bounded by UnaryTimeout. A differing local protocol version is reported as
// a *VersionMismatchError or the Broker's refusal text; a diagnostics-only Broker
// yields an error naming peers-broker status, and another Broker error is
// described like the other terminal commands.
func PairedAddressBrokers(ctx context.Context, sel Selector) ([]AddressBroker, error) {
	client, _, closeConn, err := dial(ctx, sel)
	if err != nil {
		return nil, err
	}
	defer closeConn()

	resp, err := listBrokers(ctx, client)
	if err != nil {
		if errorCode(err) == localpb.ErrorCode_ERROR_CODE_BROKER_DEGRADED {
			return nil, errors.New(brokerDegradedListText)
		}
		return nil, describedError(err)
	}
	var out []AddressBroker
	for _, b := range resp.GetBrokers() {
		if !b.GetIsPeer() {
			continue
		}
		fp := b.GetFingerprint()
		if len(fp) != 32 {
			continue
		}
		entry := AddressBroker{Alias: b.GetAlias()}
		copy(entry.Fingerprint[:], fp)
		out = append(out, entry)
	}
	return out, nil
}
