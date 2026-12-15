package transfer

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/wangzw/peers/pkg/peers/localpb"
	"github.com/wangzw/peers/pkg/peers/peerstest"
)

// directChannelSize is a test file size large enough for channel delivery.
const directChannelSize = InlineMax + 4*BlockSize + 123

// directPair is two engines that route file messages to each other through a
// fake Broker that keeps the local-only direct-copy block.
type directPair struct {
	aEng, bEng     *Engine
	aLocal, bLocal *fakeLocal
	aSink, bSink   *reportSink
	sink           *recordSink
	aAddr, bAddr   string
	dir            string
}

func newDirectPair(t *testing.T, clock clock, mutateAccept func(*localpb.FileAccept)) *directPair {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "inbox")
	policy := policyAt(dir, 30*time.Minute, 5*time.Minute)
	aSink := newReportSink(64)
	bSink := newReportSink(64)
	sink := &recordSink{}
	real := dialTransferServer(t, peerstest.Handlers{Transfer: peerstest.TransferSplice()})
	aLocal := &fakeLocal{
		policyFn:       func(*localpb.FilePolicyRequest) (*localpb.FilePolicy, error) { return policy, nil },
		transferClient: real,
		recordSink:     sink,
	}
	bLocal := &fakeLocal{
		policyFn:       func(*localpb.FilePolicyRequest) (*localpb.FilePolicy, error) { return policy, nil },
		transferClient: real,
		recordSink:     sink,
	}
	aEng := NewEngine(EngineConfig{Local: func() (localpb.LocalClient, string, bool) { return aLocal, "a", true }, clock: clock, OnEvent: aSink.onEvent})
	bEng := NewEngine(EngineConfig{Local: func() (localpb.LocalClient, string, bool) { return bLocal, "b", true }, AcceptOffers: true, clock: clock, OnEvent: bSink.onEvent})
	p := &directPair{
		aEng: aEng, bEng: bEng, aLocal: aLocal, bLocal: bLocal,
		aSink: aSink, bSink: bSink, sink: sink, dir: dir,
		aAddr: "alice [aa]@" + testFingerprint,
		bAddr: "bob [bb]@" + testFingerprint,
	}
	route := func(dst *Engine, senderAddr string) func(*localpb.SendRequest) error {
		return func(req *localpb.SendRequest) error {
			fm := req.GetFile()
			if fm == nil {
				return nil
			}
			if accept := fm.GetAccept(); accept != nil && accept.GetLocalDirectCopy() != nil && mutateAccept != nil {
				mutateAccept(accept)
			}
			after := dst.Dispatch(&localpb.Delivery{
				File:                fm,
				SenderUniqueAddress: senderAddr,
				SenderAllowed:       true,
			})
			if after != nil {
				after()
			}
			return nil
		}
	}
	aLocal.setSend(route(bEng, p.aAddr))
	bLocal.setSend(route(aEng, p.bAddr))
	t.Cleanup(aEng.Close)
	t.Cleanup(bEng.Close)
	return p
}

func (p *directPair) start(t *testing.T, size int) (string, string, []byte) {
	t.Helper()
	path, content := writePatternFile(t, size)
	offer, err := p.aEng.SendFile(context.Background(), p.bAddr, path, Options{})
	if err != nil {
		t.Fatalf("SendFile: %v", err)
	}
	if offer.Delivery != deliveryChannel {
		t.Fatalf("delivery = %q, want channel", offer.Delivery)
	}
	if ev := p.aSink.next(t); ev.Kind != KindOfferSent {
		t.Fatalf("sender report = %v, want offer_sent", ev.Kind)
	}
	if ev := p.bSink.next(t); ev.Kind != KindOffered {
		t.Fatalf("receiver report = %v, want offered", ev.Kind)
	}
	if _, err := p.bEng.AcceptFile(context.Background(), offer.OfferID); err != nil {
		t.Fatalf("AcceptFile: %v", err)
	}
	return offer.OfferID, path, content
}

func (p *directPair) awaitBoth(t *testing.T) {
	t.Helper()
	for {
		ev := p.aSink.next(t)
		if ev.Kind == KindAccepted {
			continue
		}
		if ev.Kind != KindCompleted || ev.Transfer.State != StateCompleted {
			t.Fatalf("sender report = %v/%v/%q, want completed", ev.Kind, ev.Transfer.State, ev.Transfer.Reason)
		}
		break
	}
	if ev := p.bSink.next(t); ev.Kind != KindReceived || ev.Transfer.State != StateCompleted {
		t.Fatalf("receiver report = %v/%v/%q, want received", ev.Kind, ev.Transfer.State, ev.Transfer.Reason)
	}
}

// directSourceForFile builds a DirectCopySource for path with the offer's
// metadata and the file's own stat identity and block digests.
func directSourceForFile(t *testing.T, offer *localpb.FileOffer, offerID string, token []byte, path string) (*localpb.DirectCopySource, *os.File, []byte) {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatalf("opening %s: %v", path, err)
	}
	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		t.Fatalf("stat %s: %v", path, err)
	}
	content, err := os.ReadFile(path)
	if err != nil {
		_ = f.Close()
		t.Fatalf("reading %s: %v", path, err)
	}
	st, err := statOf(info)
	if err != nil {
		_ = f.Close()
		t.Fatalf("statOf %s: %v", path, err)
	}
	var blocks [][]byte
	for off := 0; off < len(content); off += BlockSize {
		end := off + BlockSize
		if end > len(content) {
			end = len(content)
		}
		sum := sha256.Sum256(content[off:end])
		blocks = append(blocks, append([]byte(nil), sum[:]...))
	}
	msg := &localpb.DirectCopySource{
		OfferId:     offerID,
		Token:       append([]byte(nil), token...),
		Size:        offer.GetSize(),
		Sha256:      offer.GetSha256(),
		BlockSha256: blocks,
		Stat: &localpb.DirectCopyStat{
			Dev:       st.dev,
			Ino:       st.ino,
			Size:      uint64(st.size),
			Mode:      st.mode,
			Uid:       st.uid,
			Gid:       st.gid,
			MtimeSec:  st.mtime.Sec,
			MtimeNsec: int32(st.mtime.Nsec),
			CtimeSec:  st.ctime.Sec,
			CtimeNsec: int32(st.ctime.Nsec),
		},
	}
	if uint64(st.size) != offer.GetSize() {
		_ = f.Close()
		t.Fatalf("file size %d does not match the offer's %d", st.size, offer.GetSize())
	}
	return msg, f, content
}

// streamOffer opens path as a channel offer with every member the offer check
// requires.
func streamOffer(t *testing.T, offerID, path string) *localpb.FileMessage {
	t.Helper()
	src, err := OpenSource(context.Background(), Policy{}, SourceRequest{Path: path, WorkDir: filepath.Dir(path)})
	if err != nil {
		t.Fatalf("OpenSource: %v", err)
	}
	if err := src.Hash(context.Background()); err != nil {
		_ = src.Close()
		t.Fatalf("Hash: %v", err)
	}
	offer := src.Offer()
	offer.Key = make([]byte, 32)
	offer.ExpiresInMs = uint64((30 * time.Minute).Milliseconds())
	_ = src.Close()
	if offer.GetDelivery() != deliveryChannel {
		t.Fatalf("offer delivery = %q, want channel", offer.GetDelivery())
	}
	return &localpb.FileMessage{OfferId: offerID, Kind: &localpb.FileMessage_Offer{Offer: offer}}
}

// directRecvFixture is one receiving engine holding an accepted channel offer,
// with its direct-copy listener ready.
type directRecvFixture struct {
	e          *Engine
	local      *fakeLocal
	sink       *reportSink
	dir        string
	offerID    string
	offer      *localpb.FileOffer
	directCopy *localpb.LocalDirectCopy
}

func newDirectRecvFixture(t *testing.T, path string) *directRecvFixture {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "inbox")
	local := &fakeLocal{policyFn: func(*localpb.FilePolicyRequest) (*localpb.FilePolicy, error) {
		return receivePolicy(dir), nil
	}}
	sink := newReportSink(16)
	e := NewEngine(EngineConfig{
		Local:        func() (localpb.LocalClient, string, bool) { return local, "agent-1", true },
		AcceptOffers: true,
		OnEvent:      sink.onEvent,
	})
	t.Cleanup(e.Close)
	offerID := "11111111-2222-4333-8444-555555555111"
	fm := streamOffer(t, offerID, path)
	if after := e.Dispatch(offerDelivery(fm, true)); after != nil {
		after()
	}
	if ev := sink.next(t); ev.Kind != KindOffered {
		t.Fatalf("report = %v, want offered", ev.Kind)
	}
	if _, err := e.AcceptFile(context.Background(), offerID); err != nil {
		t.Fatalf("AcceptFile: %v", err)
	}
	var directCopy *localpb.LocalDirectCopy
	for _, req := range local.recordedSends() {
		if a := req.GetFile().GetAccept(); a != nil && a.GetLocalDirectCopy() != nil {
			directCopy = a.GetLocalDirectCopy()
		}
	}
	if directCopy == nil {
		t.Fatal("the accept carried no LocalDirectCopy")
	}
	return &directRecvFixture{
		e: e, local: local, sink: sink, dir: dir, offerID: offerID,
		offer: fm.GetOffer(), directCopy: directCopy,
	}
}

func dialDirectCopy(t *testing.T, dc *localpb.LocalDirectCopy) *net.UnixConn {
	t.Helper()
	conn, err := net.DialUnix("unix", nil, &net.UnixAddr{Name: dc.GetSocketPath(), Net: "unix"})
	if err != nil {
		t.Fatalf("dialing direct copy: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func sendDirectSourceRaw(t *testing.T, conn *net.UnixConn, src *localpb.DirectCopySource, fd int) {
	t.Helper()
	frame, err := marshalDirectFrame(&localpb.DirectCopyMessage{Msg: &localpb.DirectCopyMessage_Source{Source: src}})
	if err != nil {
		t.Fatalf("marshal source: %v", err)
	}
	if fd >= 0 {
		if err := sendFrameWithFD(conn, frame, fd); err != nil {
			t.Fatalf("sending source with fd: %v", err)
		}
		return
	}
	if err := writeDirectMessage(conn, &localpb.DirectCopyMessage{Msg: &localpb.DirectCopyMessage_Source{Source: src}}); err != nil {
		t.Fatalf("sending source without fd: %v", err)
	}
}

// waitDirectResult waits for the result message of offerID the receiver sends.
func waitDirectResult(t *testing.T, local *fakeLocal, offerID string) *localpb.FileResult {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		for _, req := range local.recordedSends() {
			fm := req.GetFile()
			if fm == nil || fm.GetOfferId() != offerID {
				continue
			}
			if r := fm.GetResult(); r != nil {
				return r
			}
		}
		if time.Now().After(deadline) {
			t.Fatal("the direct-copy result did not arrive")
		}
		time.Sleep(2 * time.Millisecond)
	}
}

func waitDirectState(t *testing.T, e *Engine, incoming bool, offerID string, state State) Transfer {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		list := e.Transfers()
		src := list.Outgoing
		if incoming {
			src = list.Incoming
		}
		for _, tr := range src {
			if tr.OfferID == offerID && tr.State == state {
				return tr
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("transfer %s did not reach %v; transfers = %+v", offerID, state, list)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

func TestDirectListenerPrivateAndCleaned(t *testing.T) {
	old := directSocketBases
	directSocketBases = func() []string { return []string{peerstest.SocketDir(t)} }
	t.Cleanup(func() { directSocketBases = old })

	l, err := newDirectListener()
	if err != nil {
		t.Fatalf("newDirectListener: %v", err)
	}
	dirInfo, err := os.Stat(l.dir)
	if err != nil {
		t.Fatalf("stat dir: %v", err)
	}
	if dirInfo.Mode().Perm() != 0o700 {
		t.Errorf("dir mode = %o, want 700", dirInfo.Mode().Perm())
	}
	sockInfo, err := os.Stat(l.path)
	if err != nil {
		t.Fatalf("stat socket: %v", err)
	}
	if sockInfo.Mode()&os.ModeSocket == 0 || sockInfo.Mode().Perm() != 0o600 {
		t.Errorf("socket mode = %v %o, want socket 600", sockInfo.Mode(), sockInfo.Mode().Perm())
	}
	if len(l.path) > directMaxSocketPath {
		t.Errorf("socket path is %d bytes, over %d", len(l.path), directMaxSocketPath)
	}
	l.close()
	if _, err := os.Stat(l.path); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("socket path still exists after close: %v", err)
	}
	if _, err := os.Stat(l.dir); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("socket directory still exists after close: %v", err)
	}
	l.close()
}

func TestDirectListenerFallsBackFromLongBase(t *testing.T) {
	old := directSocketBases
	t.Cleanup(func() { directSocketBases = old })
	base := filepath.Join(t.TempDir(), strings.Repeat("a", 90))
	if err := os.MkdirAll(base, 0o700); err != nil {
		t.Fatalf("mkdir long base: %v", err)
	}
	good := peerstest.SocketDir(t)
	directSocketBases = func() []string { return []string{base, good} }
	l, err := newDirectListener()
	if err != nil {
		t.Fatalf("newDirectListener: %v", err)
	}
	defer l.close()
	if !strings.HasPrefix(l.path, good) {
		t.Errorf("socket path = %q, want under the fallback base %q", l.path, good)
	}
	entries, err := os.ReadDir(base)
	if err != nil {
		t.Fatalf("read long base: %v", err)
	}
	if len(entries) != 0 {
		t.Errorf("the too-long base still holds %v, want nothing left behind", entries)
	}
}

func TestDirectFrameAndDescriptorRoundTrip(t *testing.T) {
	old := directSocketBases
	directSocketBases = func() []string { return []string{peerstest.SocketDir(t)} }
	t.Cleanup(func() { directSocketBases = old })
	l, err := newDirectListener()
	if err != nil {
		t.Fatalf("newDirectListener: %v", err)
	}
	defer l.close()
	client, err := net.DialUnix("unix", nil, &net.UnixAddr{Name: l.path, Net: "unix"})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer func() { _ = client.Close() }()
	server, err := l.ln.AcceptUnix()
	if err != nil {
		t.Fatalf("accept: %v", err)
	}
	defer func() { _ = server.Close() }()

	path := filepath.Join(t.TempDir(), "src.txt")
	want := []byte("direct-copy-source")
	if err := os.WriteFile(path, want, 0o600); err != nil {
		t.Fatalf("write source: %v", err)
	}
	f, err := os.Open(path)
	if err != nil {
		t.Fatalf("open source: %v", err)
	}
	defer func() { _ = f.Close() }()
	src := &localpb.DirectCopySource{OfferId: "11111111-2222-4333-8444-555555555555", Token: bytes.Repeat([]byte{7}, 32), Size: uint64(len(want)), Sha256: strings.Repeat("ab", 32)}
	frame, err := marshalDirectFrame(&localpb.DirectCopyMessage{Msg: &localpb.DirectCopyMessage_Source{Source: src}})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	done := make(chan error, 1)
	go func() { done <- sendFrameWithFD(client, frame, int(f.Fd())) }()
	got, gotFile, err := readDirectSource(server)
	if err != nil {
		t.Fatalf("readDirectSource: %v", err)
	}
	if err := <-done; err != nil {
		t.Fatalf("sendFrameWithFD: %v", err)
	}
	defer func() { _ = gotFile.Close() }()
	if got.GetOfferId() != src.GetOfferId() || !bytes.Equal(got.GetToken(), src.GetToken()) {
		t.Errorf("source = %+v, want %+v", got, src)
	}
	read, err := os.ReadFile(gotFile.Name())
	if err != nil {
		// The descriptor is anonymous; read through it directly.
		buf := make([]byte, len(want))
		if _, rerr := gotFile.ReadAt(buf, 0); rerr != nil {
			t.Fatalf("reading received fd: %v", rerr)
		}
		read = buf
	}
	if !bytes.Equal(read, want) {
		t.Errorf("received content = %q, want %q", read, want)
	}

	if err := writeDirectMessage(client, &localpb.DirectCopyMessage{Msg: &localpb.DirectCopyMessage_Progress{Progress: &localpb.DirectCopyProgress{VerifiedOffset: 42}}}); err != nil {
		t.Fatalf("write progress: %v", err)
	}
	msg, err := readDirectMessage(server)
	if err != nil {
		t.Fatalf("read progress: %v", err)
	}
	if msg.GetProgress().GetVerifiedOffset() != 42 {
		t.Errorf("progress = %+v, want 42", msg.GetProgress())
	}
}

func TestVerifyDirectSourceChecksOfferAndDescriptor(t *testing.T) {
	path := filepath.Join(t.TempDir(), "src.bin")
	content := bytes.Repeat([]byte("abcd"), 64)
	if err := os.WriteFile(path, content, 0o600); err != nil {
		t.Fatalf("write: %v", err)
	}
	sum := sha256.Sum256(content)
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat: %v", err)
	}
	st, err := statOf(info)
	if err != nil {
		t.Fatalf("statOf: %v", err)
	}
	offer := &localpb.FileOffer{
		Size:     uint64(len(content)),
		Sha256:   hexString(sum[:]),
		Mode:     st.mode,
		Owner:    &localpb.FileOwner{Uid: st.uid},
		Delivery: deliveryChannel,
	}
	token := bytes.Repeat([]byte{0x5a}, 32)
	offerID := "11111111-2222-4333-8444-555555555555"
	msg := &localpb.DirectCopySource{
		OfferId: offerID,
		Token:   append([]byte(nil), token...),
		Size:    offer.Size,
		Sha256:  offer.Sha256,
		BlockSha256: [][]byte{func() []byte {
			s := sha256.Sum256(content)
			return s[:]
		}()},
		Stat: &localpb.DirectCopyStat{
			Dev: st.dev, Ino: st.ino, Size: uint64(st.size), Mode: st.mode,
			Uid: st.uid, Gid: st.gid,
			MtimeSec: st.mtime.Sec, MtimeNsec: int32(st.mtime.Nsec),
			CtimeSec: st.ctime.Sec, CtimeNsec: int32(st.ctime.Nsec),
		},
	}
	open := func() *os.File {
		f, err := os.Open(path)
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		t.Cleanup(func() { _ = f.Close() })
		return f
	}
	if err := verifyDirectSource(open(), offer, offerID, offer.Sha256, token, msg); err != nil {
		t.Fatalf("valid source rejected: %v", err)
	}
	clone := func() *localpb.DirectCopySource {
		return proto.Clone(msg).(*localpb.DirectCopySource)
	}
	cases := []struct {
		name   string
		change func(*localpb.DirectCopySource, *localpb.FileOffer, []byte)
		fd     func() *os.File
	}{
		{"wrong token", func(m *localpb.DirectCopySource, _ *localpb.FileOffer, _ []byte) { m.Token[0] ^= 1 }, open},
		{"wrong offer id", func(m *localpb.DirectCopySource, _ *localpb.FileOffer, _ []byte) { m.OfferId = "other" }, open},
		{"wrong size", func(m *localpb.DirectCopySource, _ *localpb.FileOffer, _ []byte) { m.Size++ }, open},
		{"wrong sha", func(m *localpb.DirectCopySource, _ *localpb.FileOffer, _ []byte) { m.Sha256 = strings.Repeat("00", 32) }, open},
		{"wrong block count", func(m *localpb.DirectCopySource, _ *localpb.FileOffer, _ []byte) { m.BlockSha256 = nil }, open},
		{"short block digest", func(m *localpb.DirectCopySource, _ *localpb.FileOffer, _ []byte) { m.BlockSha256[0] = []byte{1} }, open},
		{"no stat", func(m *localpb.DirectCopySource, _ *localpb.FileOffer, _ []byte) { m.Stat = nil }, open},
		{"stat uid mismatch", func(m *localpb.DirectCopySource, _ *localpb.FileOffer, _ []byte) { m.Stat.Uid++ }, open},
		{"stat mode mismatch", func(m *localpb.DirectCopySource, _ *localpb.FileOffer, _ []byte) { m.Stat.Mode = 0o600 ^ 0o077 }, open},
		{"non channel offer", func(_ *localpb.DirectCopySource, o *localpb.FileOffer, _ []byte) { o.Delivery = deliveryInline }, open},
		{"writable descriptor", func(_ *localpb.DirectCopySource, _ *localpb.FileOffer, _ []byte) {}, func() *os.File {
			f, err := os.OpenFile(path, os.O_RDWR, 0)
			if err != nil {
				t.Fatalf("open rw: %v", err)
			}
			t.Cleanup(func() { _ = f.Close() })
			return f
		}},
		{"directory descriptor", func(_ *localpb.DirectCopySource, _ *localpb.FileOffer, _ []byte) {}, func() *os.File {
			f, err := os.Open(filepath.Dir(path))
			if err != nil {
				t.Fatalf("open dir: %v", err)
			}
			t.Cleanup(func() { _ = f.Close() })
			return f
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			m := clone()
			o := proto.Clone(offer).(*localpb.FileOffer)
			tok := append([]byte(nil), token...)
			tc.change(m, o, tok)
			if err := verifyDirectSource(tc.fd(), o, offerID, o.Sha256, tok, m); err == nil {
				t.Fatal("invalid source accepted")
			}
		})
	}
	// The original message stays valid.
	if err := verifyDirectSource(open(), offer, offerID, offer.Sha256, token, msg); err != nil {
		t.Fatalf("original source invalidated: %v", err)
	}
}

func hexString(b []byte) string {
	const digits = "0123456789abcdef"
	out := make([]byte, len(b)*2)
	for i, c := range b {
		out[2*i] = digits[c>>4]
		out[2*i+1] = digits[c&0x0f]
	}
	return string(out)
}

// TestDirectLargeSourceFrameWithFD checks that a DirectCopySource frame larger
// than 8 MiB crosses the direct-copy socket with its SCM_RIGHTS descriptor.
func TestDirectLargeSourceFrameWithFD(t *testing.T) {
	old := directSocketBases
	directSocketBases = func() []string { return []string{peerstest.SocketDir(t)} }
	t.Cleanup(func() { directSocketBases = old })
	l, err := newDirectListener()
	if err != nil {
		t.Fatalf("newDirectListener: %v", err)
	}
	defer l.close()
	client, err := net.DialUnix("unix", nil, &net.UnixAddr{Name: l.path, Net: "unix"})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer func() { _ = client.Close() }()
	server, err := l.ln.AcceptUnix()
	if err != nil {
		t.Fatalf("accept: %v", err)
	}
	defer func() { _ = server.Close() }()

	path := filepath.Join(t.TempDir(), "src.bin")
	want := []byte("large-frame-source")
	if err := os.WriteFile(path, want, 0o600); err != nil {
		t.Fatalf("write source: %v", err)
	}
	f, err := os.Open(path)
	if err != nil {
		t.Fatalf("open source: %v", err)
	}
	defer func() { _ = f.Close() }()
	const blocks = 300000
	digest := bytes.Repeat([]byte{0x5a}, 32)
	blockDigests := make([][]byte, blocks)
	for i := range blockDigests {
		blockDigests[i] = digest
	}
	src := &localpb.DirectCopySource{
		OfferId:     "11111111-2222-4333-8444-555555555555",
		Token:       bytes.Repeat([]byte{7}, 32),
		Size:        uint64(blocks * BlockSize),
		Sha256:      strings.Repeat("ab", 32),
		BlockSha256: blockDigests,
	}
	frame, err := marshalDirectFrame(&localpb.DirectCopyMessage{Msg: &localpb.DirectCopyMessage_Source{Source: src}})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if len(frame) <= 8<<20 {
		t.Fatalf("frame is %d bytes, want over 8 MiB", len(frame))
	}
	done := make(chan error, 1)
	go func() { done <- sendFrameWithFD(client, frame, int(f.Fd())) }()
	got, gotFile, err := readDirectSource(server)
	if err != nil {
		t.Fatalf("readDirectSource: %v", err)
	}
	defer func() { _ = gotFile.Close() }()
	if err := <-done; err != nil {
		t.Fatalf("sendFrameWithFD: %v", err)
	}
	if len(got.GetBlockSha256()) != blocks {
		t.Fatalf("block digests = %d, want %d", len(got.GetBlockSha256()), blocks)
	}
	if !bytes.Equal(got.GetBlockSha256()[0], digest) || !bytes.Equal(got.GetBlockSha256()[blocks-1], digest) {
		t.Fatal("large source frame changed block digests")
	}
	buf := make([]byte, len(want))
	if _, err := gotFile.ReadAt(buf, 0); err != nil {
		t.Fatalf("reading received fd: %v", err)
	}
	if !bytes.Equal(buf, want) {
		t.Fatalf("descriptor content = %q, want %q", buf, want)
	}
}
