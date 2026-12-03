package node

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/pairing"
)

// waitCertRecorderCounts waits up to two seconds for the recorder to report
// the wanted handshake, certificate and byte counts.
func waitCertRecorderCounts(t *testing.T, r *CertRecorder, handshakes, clientCertificates int, bytesAfterHandshake int64) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		stats := r.Stats()
		if stats.Handshakes == handshakes && stats.ClientCertificates == clientCertificates && stats.BytesAfterHandshake == bytesAfterHandshake {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("CertRecorder.Stats() = %+v, want %d handshakes, %d client certificates and %d bytes",
				stats, handshakes, clientCertificates, bytesAfterHandshake)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// dialCertRecorder dials a recorder without verifying its certificate.
func dialCertRecorder(addr string, cfg *tls.Config) (*tls.Conn, error) {
	cfg.MinVersion = tls.VersionTLS13
	cfg.InsecureSkipVerify = true
	return tls.Dial("tcp", addr, cfg)
}

// TestCertRecorderCountsClientCertificate checks that a client presenting a
// certificate is counted with one and that Stats reports the recorder's
// fingerprint as a Broker derives a presented one.
func TestCertRecorderCountsClientCertificate(t *testing.T) {
	recorder, err := StartCertRecorder("127.0.0.1:0")
	if err != nil {
		t.Fatalf("StartCertRecorder: %v", err)
	}
	t.Cleanup(func() { _ = recorder.Close() })

	cert, err := NewSelfSignedCert()
	if err != nil {
		t.Fatalf("NewSelfSignedCert: %v", err)
	}
	conn, err := dialCertRecorder(recorder.listener.Addr().String(), &tls.Config{
		Certificates: []tls.Certificate{cert},
	})
	if err != nil {
		t.Fatalf("dialing the recorder: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	waitCertRecorderCounts(t, recorder, 1, 1, 0)

	presented := conn.ConnectionState().PeerCertificates[0]
	want := pairing.FingerprintOf(presented.RawSubjectPublicKeyInfo).String()
	if got := recorder.Stats().Fingerprint; got != want {
		t.Fatalf("Fingerprint = %q, want %q", got, want)
	}
}

// TestCertRecorderCountsFailedVerification checks that a client whose
// connection verification fails is counted as a handshake with no certificate
// and no bytes.
func TestCertRecorderCountsFailedVerification(t *testing.T) {
	recorder, err := StartCertRecorder("127.0.0.1:0")
	if err != nil {
		t.Fatalf("StartCertRecorder: %v", err)
	}
	t.Cleanup(func() { _ = recorder.Close() })

	cert, err := NewSelfSignedCert()
	if err != nil {
		t.Fatalf("NewSelfSignedCert: %v", err)
	}
	_, err = dialCertRecorder(recorder.listener.Addr().String(), &tls.Config{
		Certificates: []tls.Certificate{cert},
		VerifyPeerCertificate: func([][]byte, [][]*x509.Certificate) error {
			return errors.New("rejected by the test")
		},
	})
	if err == nil {
		t.Fatal("dialing succeeded, want a failed verification")
	}

	waitCertRecorderCounts(t, recorder, 1, 0, 0)
}

// TestCertRecorderCountsBytesAfterHandshake checks that bytes a client writes
// after the handshake are counted.
func TestCertRecorderCountsBytesAfterHandshake(t *testing.T) {
	recorder, err := StartCertRecorder("127.0.0.1:0")
	if err != nil {
		t.Fatalf("StartCertRecorder: %v", err)
	}
	t.Cleanup(func() { _ = recorder.Close() })

	conn, err := dialCertRecorder(recorder.listener.Addr().String(), &tls.Config{})
	if err != nil {
		t.Fatalf("dialing the recorder: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	payload := []byte("pairing material")
	if _, err := conn.Write(payload); err != nil {
		t.Fatalf("writing after the handshake: %v", err)
	}

	waitCertRecorderCounts(t, recorder, 1, 0, int64(len(payload)))
}
