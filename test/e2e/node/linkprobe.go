package node

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"sync/atomic"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/protobuf/proto"

	"github.com/wangzw/peers/internal/link/linkpb"
)

// ProbeHello dials addr over TLS with a fresh certificate, sends a Hello as the
// first frame and returns the Reject reason. It is how a test asks a Broker
// what it does with a client that is not a paired peer.
//
// gRPC's own TLS credentials insist on the h2 ALPN protocol, which the Broker's
// Link server does not negotiate, so the handshake is done here and the
// connection is then handed to gRPC.
//
// A stream that ends, or a ctx that expires, before a Reject arrives is an
// error.
func ProbeHello(ctx context.Context, addr string) (linkpb.RejectReason, error) {
	return probeHello(ctx, addr, directDial)
}

// ProbeHelloFrom dials addr from the loopback source IP localIP with a fresh
// certificate and sends a Hello as the first frame, returning the Reject
// reason.
func ProbeHelloFrom(ctx context.Context, addr, localIP string) (linkpb.RejectReason, error) {
	ip := net.ParseIP(localIP)
	if ip == nil {
		return linkpb.RejectReason_REJECT_REASON_UNSPECIFIED, fmt.Errorf("node: probe hello: source %q is not an IP address", localIP)
	}
	dial := func(ctx context.Context, network, target string) (net.Conn, error) {
		d := net.Dialer{LocalAddr: &net.TCPAddr{IP: ip}}
		return d.DialContext(ctx, network, target)
	}
	return probeHello(ctx, addr, dial)
}

// ProbeHelloFromEnv is ProbeHello over DialFromEnv: through the dial proxy named
// by PEERS_TEST_DIAL_PROXY when it is set, and directly otherwise.
func ProbeHelloFromEnv(ctx context.Context, addr string) (linkpb.RejectReason, error) {
	return probeHello(ctx, addr, DialFromEnv)
}

func probeHello(ctx context.Context, addr string, dial dialFunc) (linkpb.RejectReason, error) {
	raw, err := dial(ctx, "tcp", addr)
	if err != nil {
		return linkpb.RejectReason_REJECT_REASON_UNSPECIFIED, fmt.Errorf("node: probe hello: dial %s: %w", addr, err)
	}
	defer func() { _ = raw.Close() }()
	reason, _, err := linkHelloOver(ctx, raw)
	return reason, err
}

// dialFunc opens a connection to a network address.
type dialFunc func(ctx context.Context, network, addr string) (net.Conn, error)

// linkHelloOver runs the link's client side over an established connection: TLS
// 1.3 with a fresh certificate, then a Hello, and returns the Reject reason and
// the SubjectPublicKeyInfo fingerprint of the certificate it presented. It does
// not close raw.
func linkHelloOver(ctx context.Context, raw net.Conn) (linkpb.RejectReason, string, error) {
	cert, err := NewSelfSignedCert()
	if err != nil {
		return linkpb.RejectReason_REJECT_REASON_UNSPECIFIED, "", err
	}
	fingerprint := ""
	if cert.Leaf != nil {
		fingerprint = relayProbeSPKIFingerprint(cert.Leaf)
	}
	nonce := make([]byte, 32)
	if _, err := rand.Read(nonce); err != nil {
		return linkpb.RejectReason_REJECT_REASON_UNSPECIFIED, fingerprint, fmt.Errorf("node: probe hello: generate nonce: %w", err)
	}
	payload, err := proto.Marshal(&linkpb.Hello{
		ProtocolVersion: linkpb.ProtocolVersion,
		Alias:           "probe",
		Nonce:           nonce,
	})
	if err != nil {
		return linkpb.RejectReason_REJECT_REASON_UNSPECIFIED, fingerprint, fmt.Errorf("node: probe hello: encode hello: %w", err)
	}

	tc := tls.Client(raw, &tls.Config{
		MinVersion:         tls.VersionTLS13,
		InsecureSkipVerify: true, // A peer is identified by its pairing key, not by a trusted chain.
		Certificates:       []tls.Certificate{cert},
	})
	if err := tc.HandshakeContext(ctx); err != nil {
		return linkpb.RejectReason_REJECT_REASON_UNSPECIFIED, fingerprint, fmt.Errorf("node: probe hello: TLS handshake: %w", err)
	}

	var used atomic.Bool
	conn, err := grpc.NewClient("passthrough:///link-hello",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) {
			if !used.CompareAndSwap(false, true) {
				return nil, errors.New("node: probe hello: transport already used")
			}
			return tc, nil
		}),
		grpc.WithTransportCredentials(probeCreds{}),
		grpc.WithNoProxy(),
	)
	if err != nil {
		_ = tc.Close()
		return linkpb.RejectReason_REJECT_REASON_UNSPECIFIED, fingerprint, fmt.Errorf("node: probe hello: dial: %w", err)
	}
	defer func() {
		_ = conn.Close()
		_ = tc.Close()
	}()

	stream, err := linkpb.NewLinkClient(conn).Connect(ctx)
	if err != nil {
		return linkpb.RejectReason_REJECT_REASON_UNSPECIFIED, fingerprint, fmt.Errorf("node: probe hello: open stream: %w", err)
	}
	if err := stream.Send(&linkpb.Frame{Kind: linkpb.KindHello, Payload: payload}); err != nil {
		return linkpb.RejectReason_REJECT_REASON_UNSPECIFIED, fingerprint, fmt.Errorf("node: probe hello: send hello: %w", err)
	}

	for {
		frame, err := stream.Recv()
		if err != nil {
			if errors.Is(err, io.EOF) {
				return linkpb.RejectReason_REJECT_REASON_UNSPECIFIED, fingerprint, fmt.Errorf("node: probe hello: stream ended before a reject: %w", err)
			}
			return linkpb.RejectReason_REJECT_REASON_UNSPECIFIED, fingerprint, fmt.Errorf("node: probe hello: no reject: %w", err)
		}
		if frame.GetKind() != linkpb.KindReject {
			continue
		}
		var reject linkpb.Reject
		if err := proto.Unmarshal(frame.GetPayload(), &reject); err != nil {
			return linkpb.RejectReason_REJECT_REASON_UNSPECIFIED, fingerprint, fmt.Errorf("node: probe hello: decode reject: %w", err)
		}
		return reject.GetReason(), fingerprint, nil
	}
}

// linkCustomFrameOver runs a link client connection over raw with the given
// TLS certificate and first frame ("hello" or "data_open"), and reports the
// Reject reason or that the peer closed the connection after the frame.
func linkCustomFrameOver(ctx context.Context, raw net.Conn, cert tls.Certificate, firstFrame, offerID string) (linkpb.RejectReason, string, error) {
	fingerprint := ""
	if cert.Leaf != nil {
		fingerprint = relayProbeSPKIFingerprint(cert.Leaf)
	}
	var first *linkpb.Frame
	switch firstFrame {
	case "", "hello":
		nonce := make([]byte, 32)
		if _, err := rand.Read(nonce); err != nil {
			return linkpb.RejectReason_REJECT_REASON_UNSPECIFIED, fingerprint, fmt.Errorf("node: custom link frame: generate nonce: %w", err)
		}
		payload, err := proto.Marshal(&linkpb.Hello{
			ProtocolVersion: linkpb.ProtocolVersion,
			Alias:           "probe",
			Nonce:           nonce,
		})
		if err != nil {
			return linkpb.RejectReason_REJECT_REASON_UNSPECIFIED, fingerprint, fmt.Errorf("node: custom link frame: encode hello: %w", err)
		}
		first = &linkpb.Frame{Kind: linkpb.KindHello, Payload: payload}
	case "data_open":
		if offerID == "" {
			offerID = "00000000-0000-4000-8000-000000000001"
		}
		payload, err := proto.Marshal(&linkpb.DataOpen{OfferId: offerID})
		if err != nil {
			return linkpb.RejectReason_REJECT_REASON_UNSPECIFIED, fingerprint, fmt.Errorf("node: custom link frame: encode data open: %w", err)
		}
		first = &linkpb.Frame{Kind: linkpb.KindDataOpen, Payload: payload}
	default:
		return linkpb.RejectReason_REJECT_REASON_UNSPECIFIED, fingerprint, fmt.Errorf("node: custom link frame: unknown first frame %q", firstFrame)
	}

	tc := tls.Client(raw, &tls.Config{
		MinVersion:         tls.VersionTLS13,
		InsecureSkipVerify: true, // A peer is identified by its pairing key, not by a trusted chain.
		Certificates:       []tls.Certificate{cert},
		GetClientCertificate: func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
			return &cert, nil
		},
	})
	if err := tc.HandshakeContext(ctx); err != nil {
		return linkpb.RejectReason_REJECT_REASON_UNSPECIFIED, fingerprint, fmt.Errorf("node: custom link frame: TLS handshake: %w", err)
	}

	var used atomic.Bool
	conn, err := grpc.NewClient("passthrough:///link-custom",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) {
			if !used.CompareAndSwap(false, true) {
				return nil, errors.New("node: custom link frame: transport already used")
			}
			return tc, nil
		}),
		grpc.WithTransportCredentials(probeCreds{}),
		grpc.WithNoProxy(),
	)
	if err != nil {
		_ = tc.Close()
		return linkpb.RejectReason_REJECT_REASON_UNSPECIFIED, fingerprint, fmt.Errorf("node: custom link frame: dial: %w", err)
	}
	defer func() {
		_ = conn.Close()
		_ = tc.Close()
	}()

	stream, err := linkpb.NewLinkClient(conn).Connect(ctx)
	if err != nil {
		return linkpb.RejectReason_REJECT_REASON_UNSPECIFIED, fingerprint, fmt.Errorf("node: custom link frame: open stream: %w", err)
	}
	if err := stream.Send(first); err != nil {
		return linkpb.RejectReason_REJECT_REASON_UNSPECIFIED, fingerprint, fmt.Errorf("node: custom link frame: send first frame: %w", err)
	}
	for {
		frame, err := stream.Recv()
		if err != nil {
			if errors.Is(err, context.DeadlineExceeded) || ctx.Err() != nil {
				return linkpb.RejectReason_REJECT_REASON_UNSPECIFIED, fingerprint, fmt.Errorf("no close before the deadline: %w", err)
			}
			return linkpb.RejectReason_REJECT_REASON_UNSPECIFIED, fingerprint, fmt.Errorf("connection closed after first frame: %w", err)
		}
		if frame.GetKind() != linkpb.KindReject {
			continue
		}
		var reject linkpb.Reject
		if err := proto.Unmarshal(frame.GetPayload(), &reject); err != nil {
			return linkpb.RejectReason_REJECT_REASON_UNSPECIFIED, fingerprint, fmt.Errorf("node: custom link frame: decode reject: %w", err)
		}
		return reject.GetReason(), fingerprint, nil
	}
}

type probeCreds struct{}

func (probeCreds) ClientHandshake(_ context.Context, _ string, raw net.Conn) (net.Conn, credentials.AuthInfo, error) {
	return raw, probeAuthInfo{}, nil
}

func (probeCreds) ServerHandshake(net.Conn) (net.Conn, credentials.AuthInfo, error) {
	return nil, nil, errors.New("node: probe credentials cannot accept")
}

func (probeCreds) Info() credentials.ProtocolInfo {
	return credentials.ProtocolInfo{SecurityProtocol: "tls"}
}

func (probeCreds) Clone() credentials.TransportCredentials { return probeCreds{} }

func (probeCreds) OverrideServerName(string) error { return nil }

type probeAuthInfo struct{}

func (probeAuthInfo) AuthType() string { return "peers-tls" }

func (probeAuthInfo) GetCommonAuthInfo() credentials.CommonAuthInfo {
	return credentials.CommonAuthInfo{SecurityLevel: credentials.PrivacyAndIntegrity}
}
