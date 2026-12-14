package transfertest

import (
	"context"
	"errors"
	"sync"

	"github.com/wangzw/peers/pkg/peers/localpb"
)

// errNotRecord reports a TransferDown that carries no record, which is only a
// second Opened answer after Open consumed the first.
var errNotRecord = errors.New("transfertest: the Broker sent a TransferDown that is not a record")

// Stream drives one Transfer stream of an agent through a localpb.LocalClient.
type Stream struct {
	stream localpb.Local_TransferClient
	cancel context.CancelFunc
	// sendMu serializes writes, which a gRPC stream does not allow concurrently.
	sendMu sync.Mutex
}

// Open opens a Transfer stream for offerID, sends TransferOpen for the calling
// agent and offerID with peer, and waits for the Broker's TransferOpened answer.
func Open(ctx context.Context, c localpb.LocalClient, agentID, offerID, peer string) (*Stream, localpb.TransferPath, error) {
	streamCtx, cancel := context.WithCancel(ctx)
	up, err := c.Transfer(streamCtx)
	if err != nil {
		cancel()
		return nil, localpb.TransferPath_TRANSFER_PATH_UNSPECIFIED, err
	}
	if err := up.Send(&localpb.TransferUp{Msg: &localpb.TransferUp_Open{Open: &localpb.TransferOpen{
		AgentId:     agentID,
		OfferId:     offerID,
		PeerAddress: peer,
	}}}); err != nil {
		cancel()
		return nil, localpb.TransferPath_TRANSFER_PATH_UNSPECIFIED, err
	}
	down, err := up.Recv()
	if err != nil {
		cancel()
		return nil, localpb.TransferPath_TRANSFER_PATH_UNSPECIFIED, err
	}
	opened := down.GetOpened()
	if opened == nil {
		cancel()
		return nil, localpb.TransferPath_TRANSFER_PATH_UNSPECIFIED, errors.New("transfertest: the Broker answered no TransferOpened")
	}
	return &Stream{stream: up, cancel: cancel}, opened.GetPath(), nil
}

// Send writes one serialized record on the stream.
func (st *Stream) Send(record []byte) error {
	st.sendMu.Lock()
	defer st.sendMu.Unlock()
	return st.stream.Send(&localpb.TransferUp{Msg: &localpb.TransferUp_Record{Record: record}})
}

// Recv returns the next serialized record the Broker sent.
func (st *Stream) Recv() ([]byte, error) {
	for {
		down, err := st.stream.Recv()
		if err != nil {
			return nil, err
		}
		switch m := down.Msg.(type) {
		case *localpb.TransferDown_Record:
			return m.Record, nil
		default:
			return nil, errNotRecord
		}
	}
}

// Close ends the stream's sending side and cancels the stream's context.
func (st *Stream) Close() error {
	err := st.stream.CloseSend()
	st.cancel()
	return err
}
