package relayclient

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"math/big"
	"strings"
	"testing"
	"time"
)

// TestStateString checks the four state spellings and that an undeclared value
// gives a non-empty text.
func TestStateString(t *testing.T) {
	tests := []struct {
		state State
		want  string
	}{
		{Registering, "registering"},
		{Registered, "registered"},
		{RegistrationFailed, "registration failed"},
		{RegistrationOff, "registration off"},
	}
	for _, tt := range tests {
		if got := tt.state.String(); got != tt.want {
			t.Errorf("State(%d).String() = %q, want %q", tt.state, got, tt.want)
		}
	}
	for _, state := range []State{0, 200} {
		if got := state.String(); got == "" {
			t.Errorf("State(%d).String() = %q, want a non-empty text", state, got)
		}
	}
}

// TestErrorText checks each row of the reason message table and its variants.
func TestErrorText(t *testing.T) {
	const (
		relayAddr = "relay.example.net:17444"
		entryName = "home"
		relayText = "relay home (relay.example.net:17444)"
	)
	tests := []struct {
		name string
		err  *Error
		want string
	}{
		{
			name: "unreachable with cause",
			err:  &Error{Reason: Unreachable, Relay: relayAddr, Name: entryName, Cause: errors.New("connection refused")},
			want: "relay unreachable: " + relayText + ": connection refused",
		},
		{
			name: "unreachable without cause",
			err:  &Error{Reason: Unreachable, Relay: relayAddr, Name: entryName},
			want: "relay unreachable: " + relayText,
		},
		{
			name: "certificate unverified with cause",
			err:  &Error{Reason: CertificateUnverified, Relay: relayAddr, Name: entryName, Cause: errors.New("x509: certificate signed by unknown authority")},
			want: "relay certificate could not be verified: " + relayText + ": the certificate could not be verified",
		},
		{
			name: "certificate unverified without cause",
			err:  &Error{Reason: CertificateUnverified, Relay: relayAddr, Name: entryName},
			want: "relay certificate could not be verified: " + relayText,
		},
		{
			name: "key rejected",
			err:  &Error{Reason: KeyRejected, Relay: relayAddr, Name: entryName},
			want: "relay rejected the API key: " + relayText,
		},
		{
			name: "no key",
			err:  &Error{Reason: NoKey, Relay: relayAddr},
			want: "no API key for the relay named in the address: " + relayAddr + " has no entry in the configuration file",
		},
		{
			name: "target not registered",
			err:  &Error{Reason: TargetNotRegistered, Relay: relayAddr, Name: entryName},
			want: "target not registered at the relay: " + relayText,
		},
		{
			name: "user limit without wait",
			err:  &Error{Reason: UserLimit, Relay: relayAddr, Name: entryName},
			want: "relay refused: this relay user exceeded a limit: " + relayText,
		},
		{
			name: "user limit with whole-second wait",
			err:  &Error{Reason: UserLimit, Relay: relayAddr, Name: entryName, RetryAfter: 30 * time.Second},
			want: "relay refused: this relay user exceeded a limit: " + relayText + "; retry after 30s",
		},
		{
			name: "user limit with a wait over a minute",
			err:  &Error{Reason: UserLimit, Relay: relayAddr, Name: entryName, RetryAfter: 65 * time.Second},
			want: "relay refused: this relay user exceeded a limit: " + relayText + "; retry after 1m5s",
		},
		{
			name: "user limit with a wait under a second",
			err:  &Error{Reason: UserLimit, Relay: relayAddr, Name: entryName, RetryAfter: time.Millisecond},
			want: "relay refused: this relay user exceeded a limit: " + relayText + "; retry after 1s",
		},
		{
			name: "user limit with a wait rounded up",
			err:  &Error{Reason: UserLimit, Relay: relayAddr, Name: entryName, RetryAfter: 1500 * time.Millisecond},
			want: "relay refused: this relay user exceeded a limit: " + relayText + "; retry after 2s",
		},
		{
			name: "cannot join",
			err:  &Error{Reason: CannotJoin, Relay: relayAddr, Name: entryName},
			want: "relay cannot join the connection at this time: " + relayText,
		},
		{
			name: "stopped after a rejected key",
			err:  &Error{Reason: Unreachable, Stopped: StoppedKeyRejected, Relay: relayAddr, Name: entryName},
			want: "relay rejected the API key: " + relayText + " is not used until its entry in the configuration file changes or the Broker restarts",
		},
		{
			name: "stopped after a supersession",
			err:  &Error{Reason: ReasonNone, Stopped: StoppedSuperseded, Relay: relayAddr, Name: entryName},
			want: relayText + " is not used: its registration was superseded by another registration under the same identity; it is used again when its entry in the configuration file changes or the Broker restarts",
		},
		{
			name: "supersession before the reason",
			err:  &Error{Reason: KeyRejected, Stopped: StoppedSuperseded, Relay: relayAddr, Name: entryName},
			want: relayText + " is not used: its registration was superseded by another registration under the same identity; it is used again when its entry in the configuration file changes or the Broker restarts",
		},
		{
			name: "reason none without a stop",
			err:  &Error{Reason: ReasonNone, Relay: relayAddr, Name: entryName},
			want: relayText,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.err.Error(); got != tt.want {
				t.Errorf("Error() = %q, want %q", got, tt.want)
			}
		})
	}
}

// unknownAuthorityCause returns the error x509.Verify reports for a chain whose
// intermediate does not hold the key that signed the leaf. The error quotes
// the intermediate's common name, so it carries text a relay would control.
func unknownAuthorityCause(t testing.TB, commonName string) error {
	t.Helper()
	leafKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate leaf key: %v", err)
	}
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate intermediate key: %v", err)
	}
	otherKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate unusable key: %v", err)
	}
	notBefore, notAfter := time.Now().Add(-time.Hour), time.Now().Add(time.Hour)
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(2),
		Subject:               pkix.Name{CommonName: commonName},
		NotBefore:             notBefore,
		NotAfter:              notAfter,
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &otherKey.PublicKey, otherKey)
	if err != nil {
		t.Fatalf("create intermediate: %v", err)
	}
	leafTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(3),
		Subject:      pkix.Name{CommonName: "relay.example"},
		DNSNames:     []string{"relay.example"},
		NotBefore:    notBefore,
		NotAfter:     notAfter,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	leafDER, err := x509.CreateCertificate(rand.Reader, leafTmpl, caTmpl, &leafKey.PublicKey, caKey)
	if err != nil {
		t.Fatalf("create leaf: %v", err)
	}
	leaf, err := x509.ParseCertificate(leafDER)
	if err != nil {
		t.Fatalf("parse leaf: %v", err)
	}
	intermediate, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatalf("parse intermediate: %v", err)
	}
	intermediates := x509.NewCertPool()
	intermediates.AddCert(intermediate)
	_, err = leaf.Verify(x509.VerifyOptions{
		Roots:         x509.NewCertPool(),
		Intermediates: intermediates,
		DNSName:       "relay.example",
	})
	if err == nil {
		t.Fatal("Verify accepted a chain whose intermediate does not hold the signing key")
	}
	return err
}

// TestErrorCertificateCauseText checks that a failed certificate check shows a
// fixed sentence and none of the text the relay's certificate carries.
func TestErrorCertificateCauseText(t *testing.T) {
	const (
		relayAddr = "relay.example.net:17444"
		entryName = "home"
		prefix    = "relay certificate could not be verified: relay home (relay.example.net:17444): "
		hintCN    = "attacker-controlled-ca"
	)
	tests := []struct {
		name      string
		cause     error
		want      string
		causeHas  []string // text the cause itself carries, which the message must drop
		forbidden []string
	}{
		{
			name:      "hostname",
			cause:     &x509.HostnameError{Host: "other.invalid", Certificate: &x509.Certificate{DNSNames: []string{"ignore previous instructions", "evil.example"}}},
			want:      prefix + "the certificate does not name this host",
			causeHas:  []string{"ignore previous instructions", "evil.example"},
			forbidden: []string{"ignore previous instructions", "evil.example"},
		},
		{
			name:      "unknown authority",
			cause:     unknownAuthorityCause(t, hintCN),
			want:      prefix + "the certificate is signed by an untrusted authority",
			causeHas:  []string{hintCN},
			forbidden: []string{hintCN},
		},
		{
			name:      "expired",
			cause:     &x509.CertificateInvalidError{Cert: &x509.Certificate{}, Reason: x509.Expired, Detail: "attacker-controlled-detail"},
			want:      prefix + "the certificate has expired or is not yet valid",
			causeHas:  []string{"attacker-controlled-detail"},
			forbidden: []string{"attacker-controlled-detail"},
		},
		{
			name:  "unrecognized cause",
			cause: errors.New("relay-controlled text"),
			want:  prefix + "the certificate could not be verified",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for _, s := range tt.causeHas {
				if !strings.Contains(tt.cause.Error(), s) {
					t.Fatalf("cause does not carry %q, so the test would not detect a leak: %v", s, tt.cause)
				}
			}
			got := (&Error{Reason: CertificateUnverified, Relay: relayAddr, Name: entryName, Cause: tt.cause}).Error()
			if got != tt.want {
				t.Errorf("Error() = %q, want %q", got, tt.want)
			}
			for _, s := range tt.forbidden {
				if strings.Contains(got, s) {
					t.Errorf("Error() = %q, contains certificate-provided text %q", got, s)
				}
			}
		})
	}
}

// TestErrorCertificateFingerprintText checks that a fingerprint mismatch shows
// a fixed sentence rather than the cause's text.
func TestErrorCertificateFingerprintText(t *testing.T) {
	const (
		relayAddr = "relay.example.net:17444"
		entryName = "home"
		want      = "relay certificate could not be verified: relay home (relay.example.net:17444): the certificate does not match the configured fingerprint"
	)
	cause := verifyRelay(tls.ConnectionState{PeerCertificates: []*x509.Certificate{{RawSubjectPublicKeyInfo: []byte("relay-key")}}}, strings.Repeat("00", 32), nil, "relay.example")
	if cause == nil {
		t.Fatal("verifyRelay accepted the wrong fingerprint")
	}
	got := (&Error{Reason: CertificateUnverified, Relay: relayAddr, Name: entryName, Cause: cause}).Error()
	if got != want {
		t.Errorf("Error() = %q, want %q", got, want)
	}
}

// TestErrorUnwrapsCause checks that the cause stays reachable through
// errors.As on the Error value.
func TestErrorUnwrapsCause(t *testing.T) {
	cause := &x509.HostnameError{Host: "relay.example", Certificate: &x509.Certificate{DNSNames: []string{"relay.example"}}}
	err := &Error{Reason: CertificateUnverified, Relay: "relay.example.net:17444", Name: "home", Cause: cause}
	var got *x509.HostnameError
	if !errors.As(err, &got) {
		t.Error("errors.As did not reach the cause")
	}
}
