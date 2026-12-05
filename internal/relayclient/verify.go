package relayclient

import (
	"crypto/x509"
	"errors"
)

// verifyRelayCertificate judges the relay's certificate. It takes the peer
// certificates of the handshake, the entry's name, the host of the entry's
// address, whether the entry's trust control is on and the roots (nil means the
// system roots), and returns nil or an error from which the client derives one
// fixed sentence. It is the only place the relay certificate is judged, and
// relayclient-speaks-v2 calls it unchanged.
func verifyRelayCertificate(peerCerts []*x509.Certificate, name, host string, trustSelfSigned bool, roots *x509.CertPool) error {
	if len(peerCerts) == 0 {
		return errors.New("the relay presented no certificate")
	}
	leaf := peerCerts[0]
	opts := x509.VerifyOptions{
		Roots:         roots,
		DNSName:       host,
		Intermediates: x509.NewCertPool(),
	}
	for _, cert := range peerCerts[1:] {
		opts.Intermediates.AddCert(cert)
	}
	_, err := leaf.Verify(opts)
	return err
}
