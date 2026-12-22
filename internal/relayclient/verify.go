package relayclient

import (
	"bytes"
	"crypto/x509"
	"errors"
	"time"
)

// certificateSentenceError carries the one fixed sentence the refusal shows for
// a certificate failure. The sentence is built here, never from text the
// certificate supplies.
type certificateSentenceError struct {
	sentence string
}

func (e *certificateSentenceError) Error() string { return e.sentence }

// verifyRelayCertificate judges the relay's certificate. It takes the peer
// certificates of the handshake, the entry's name, the host of the entry's
// address, whether the entry's trust control is on, the roots (nil means the
// system roots) and where the entries came from, and returns nil or an error
// from which the client derives one fixed sentence. It is the only place the
// relay certificate is judged.
//
// A chain that verifies for the host is accepted whatever the control says.
// Otherwise, with the control off a self-issued leaf signed by its own key is
// refused with the remedy, and any other leaf with the sentence for the
// verification's cause. With the control on a self-issued leaf signed by its own
// key is accepted when it names the host and is within its validity period;
// nothing about it is pinned, recorded or compared between connections.
func verifyRelayCertificate(peerCerts []*x509.Certificate, name, host string, trustSelfSigned bool, roots *x509.CertPool, source EntrySource, persistDir string) error {
	if len(peerCerts) == 0 {
		return &certificateSentenceError{sentence: "the certificate could not be verified"}
	}
	leaf := peerCerts[0]
	chainErr := verifyChain(leaf, peerCerts[1:], host, roots)
	if chainErr == nil {
		return nil
	}
	selfIssued := isSelfSignedLeaf(leaf)
	if !trustSelfSigned {
		if selfIssued {
			return &certificateSentenceError{sentence: selfSignedRefusalSentence(name, source, persistDir)}
		}
		return &certificateSentenceError{sentence: certificateCauseSentence(chainErr)}
	}
	if !selfIssued {
		return &certificateSentenceError{sentence: certificateCauseSentence(chainErr)}
	}
	if err := leaf.VerifyHostname(host); err != nil {
		return &certificateSentenceError{sentence: "the relay's self-signed certificate does not name this host"}
	}
	now := time.Now()
	if now.Before(leaf.NotBefore) || now.After(leaf.NotAfter) {
		return &certificateSentenceError{sentence: "the relay's self-signed certificate has expired or is not yet valid"}
	}
	return nil
}

// selfSignedRefusalSentence returns the remedy for a self-signed relay whose
// trust control is off, naming the option that sets the control where the
// entries came from.
func selfSignedRefusalSentence(name string, source EntrySource, persistDir string) string {
	if source == EntryFromStartupOption {
		return "the relay presents a self-signed certificate; if this relay is yours, add trust_self_signed=true to its --relay option in the session's MCP server configuration and restart the session" + startupEnding(persistDir, name)
	}
	return "the relay presents a self-signed certificate; if this relay is yours, trust it with peers relay change " + name + " --trust-self-signed, or set relays." + name + ".trust_self_signed: true in relays.yaml"
}

// verifyChain verifies the chain against the roots for host, taking the
// intermediates from the handshake.
func verifyChain(leaf *x509.Certificate, intermediates []*x509.Certificate, host string, roots *x509.CertPool) error {
	opts := x509.VerifyOptions{
		Roots:         roots,
		DNSName:       host,
		Intermediates: x509.NewCertPool(),
	}
	for _, cert := range intermediates {
		opts.Intermediates.AddCert(cert)
	}
	_, err := leaf.Verify(opts)
	return err
}

// isSelfSignedLeaf reports whether the leaf's subject equals its issuer and its
// signature over its own to-be-signed bytes verifies with its own key, whatever
// its basic constraints and key usages say.
func isSelfSignedLeaf(leaf *x509.Certificate) bool {
	if !bytes.Equal(leaf.RawSubject, leaf.RawIssuer) {
		return false
	}
	return leaf.CheckSignature(leaf.SignatureAlgorithm, leaf.RawTBSCertificate, leaf.Signature) == nil
}

// certificateCauseSentence returns the fixed sentence for a failed chain
// verification. No text the certificate carries is used.
func certificateCauseSentence(err error) string {
	var hostname x509.HostnameError
	var hostnamePtr *x509.HostnameError
	if errors.As(err, &hostname) || errors.As(err, &hostnamePtr) {
		return "the certificate does not name this host"
	}
	var unknownAuthority x509.UnknownAuthorityError
	var unknownAuthorityPtr *x509.UnknownAuthorityError
	if errors.As(err, &unknownAuthority) || errors.As(err, &unknownAuthorityPtr) {
		return "the certificate is signed by an untrusted authority"
	}
	var invalid x509.CertificateInvalidError
	var invalidPtr *x509.CertificateInvalidError
	if errors.As(err, &invalid) {
		return certificateInvalidSentence(invalid.Reason)
	}
	if errors.As(err, &invalidPtr) {
		return certificateInvalidSentence(invalidPtr.Reason)
	}
	return "the certificate could not be verified"
}

// certificateInvalidSentence names a certificate's own invalidity without
// repeating any name or detail it carries.
func certificateInvalidSentence(reason x509.InvalidReason) string {
	if reason == x509.Expired {
		return "the certificate has expired or is not yet valid"
	}
	return "the certificate could not be verified"
}
