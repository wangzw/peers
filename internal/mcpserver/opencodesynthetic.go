package mcpserver

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"strings"

	"github.com/wangzw/peers/internal/netdial"
)

// newOpencodeHTTPClient returns the client that carries a delivery to the
// background service. Each attempt opens its own connection, no proxy is used,
// no redirect is followed, and a dial refuses any host that is not a loopback
// address, so the service record's password cannot reach another host.
func newOpencodeHTTPClient() *http.Client {
	transport := &http.Transport{
		// A nil Proxy ignores HTTP_PROXY, HTTPS_PROXY and NO_PROXY.
		Proxy: nil,
		DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
			host, _, err := net.SplitHostPort(address)
			if err != nil {
				return nil, err
			}
			if !isLoopbackHost(host) {
				return nil, fmt.Errorf("refusing to dial %q: the opencode service must be a loopback address", host)
			}
			return netdial.DialContext(ctx, network, address)
		},
		DisableKeepAlives: true,
	}
	return &http.Client{
		Transport: transport,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}

// isLoopbackHost reports whether host names this machine: localhost or a
// loopback IP literal.
func isLoopbackHost(host string) bool {
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}
