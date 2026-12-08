package relaytest

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/wangzw/peers/pkg/relay/relayproto"
)

// TestRequestScriptsActOnce checks that each request-answer script affects the
// next matching request only: the request after the scripted one is normal.
func TestRequestScriptsActOnce(t *testing.T) {
	r := New(t, Options{})
	p := newProtoPeer(t, r, protoKey("a"))
	p.client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	get := func() (int, http.Header, []byte) {
		resp, body := p.do(http.MethodGet, relayproto.PathMe, nil, "")
		return resp.StatusCode, resp.Header, body
	}

	r.RefuseNext(relayproto.PathMe, relayproto.ErrorBody{Error: relayproto.ErrorObject{Code: relayproto.CodeUserLimit, Limit: relayproto.LimitRegistrations}})
	if status, _, _ := get(); status != http.StatusTooManyRequests {
		t.Fatalf("refuse: first status = %d, want 429", status)
	}
	if status, _, _ := get(); status != http.StatusOK {
		t.Fatalf("refuse: second status = %d, want 200", status)
	}

	r.RedirectNext(relayproto.PathMe, "http://example.test/elsewhere")
	if status, _, _ := get(); status != http.StatusTemporaryRedirect {
		t.Fatalf("redirect: first status = %d, want 307", status)
	}
	if status, _, _ := get(); status != http.StatusOK {
		t.Fatalf("redirect: second status = %d, want 200", status)
	}

	r.OversizeHeadersNext(relayproto.PathMe, 40<<10)
	if _, header, _ := get(); len(header.Get("X-Oversize")) != 40<<10 {
		t.Fatalf("oversize headers: first length = %d, want %d", len(header.Get("X-Oversize")), 40<<10)
	}
	if _, header, _ := get(); header.Get("X-Oversize") != "" {
		t.Fatal("oversize headers: the second answer carried the oversize header")
	}

	r.OversizeBodyNext(relayproto.PathMe, 20<<10)
	if _, _, body := get(); len(body) != 20<<10 {
		t.Fatalf("oversize body: first length = %d, want %d", len(body), 20<<10)
	}
	if _, _, body := get(); !json.Valid(body) {
		t.Fatal("oversize body: the second body is not a normal JSON answer")
	}

	r.WrongFormNext(relayproto.PathMe, "address", "not an address")
	if _, _, body := get(); !strings.Contains(string(body), "not an address") {
		t.Fatal("wrong form: the first answer lacks the injected value")
	}
	if _, _, body := get(); strings.Contains(string(body), "not an address") {
		t.Fatal("wrong form: the second answer carried the injected value")
	}
}
