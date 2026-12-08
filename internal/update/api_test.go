package update

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/iotest"
)

// TestLatestReturnsNewestRelease checks that Latest returns the tag and release
// page of the newest formal release.
func TestLatestReturnsNewestRelease(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if want := "/repos/wangzw/peers/releases/latest"; r.URL.Path != want {
			t.Errorf("path = %q, want %q", r.URL.Path, want)
		}
		_, _ = io.WriteString(w, `{"tag_name":"v0.2.0","html_url":"https://github.com/wangzw/peers/releases/tag/v0.2.0"}`)
	}))
	t.Cleanup(srv.Close)

	got, err := Latest(context.Background(), srv.Client(), srv.URL)
	if err != nil {
		t.Fatalf("Latest() error = %v", err)
	}
	if got.Version != "0.2.0" {
		t.Errorf("Latest().Version = %q, want %q", got.Version, "0.2.0")
	}
	if want := "https://github.com/wangzw/peers/releases/tag/v0.2.0"; got.URL != want {
		t.Errorf("Latest().URL = %q, want %q", got.URL, want)
	}
}

// TestLatestRejectsAPIError checks that a failing API response becomes an error
// carrying the status.
func TestLatestRejectsAPIError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "boom", http.StatusInternalServerError)
	}))
	t.Cleanup(srv.Close)

	_, err := Latest(context.Background(), srv.Client(), srv.URL)
	if err == nil {
		t.Fatal("Latest() error = nil, want an error for a failing API")
	}
	for _, want := range []string{"500 Internal Server Error", "releases/latest"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("Latest() error = %q, want it to contain %q", err, want)
		}
	}
}

// TestLatestRejectsOversizedResponse checks that a response above the body limit
// is refused.
func TestLatestRejectsOversizedResponse(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write(bytes.Repeat([]byte{'x'}, int(maxAPIBodySize)+1))
	}))
	t.Cleanup(srv.Close)

	_, err := Latest(context.Background(), srv.Client(), srv.URL)
	if err == nil {
		t.Fatal("Latest() error = nil, want an error for an oversized response")
	}
	want := fmt.Sprintf("response from %s/repos/wangzw/peers/releases/latest exceeds the %d-byte limit", srv.URL, maxAPIBodySize)
	if !strings.Contains(err.Error(), want) {
		t.Errorf("Latest() error = %q, want it to contain %q", err, want)
	}
}

// TestLatestRejectsInvalidContent checks that malformed JSON and non-release
// tags are rejected with a reason.
func TestLatestRejectsInvalidContent(t *testing.T) {
	tests := []struct {
		name string
		body string
		want []string
	}{
		{
			name: "malformed json",
			body: `not json`,
			want: []string{"decoding", "invalid character"},
		},
		{
			name: "missing tag",
			body: `{}`,
			want: []string{`release tag "" is not a formal version`},
		},
		{
			name: "tag is not a version",
			body: `{"tag_name":"latest"}`,
			want: []string{`release tag "latest" is not a formal version`},
		},
		{
			name: "tag is a prerelease",
			body: `{"tag_name":"v0.2.0-rc.1"}`,
			want: []string{`release tag "v0.2.0-rc.1" is not a formal version`},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				_, _ = io.WriteString(w, tc.body)
			}))
			t.Cleanup(srv.Close)

			_, err := Latest(context.Background(), srv.Client(), srv.URL)
			if err == nil {
				t.Fatal("Latest() error = nil, want an error for invalid content")
			}
			for _, want := range tc.want {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("Latest() error = %q, want it to contain %q", err, want)
				}
			}
		})
	}
}

// TestLatestReportsABodyReadFailure checks that a response body which stops
// early returns the read error with the release URL.
func TestLatestReportsABodyReadFailure(t *testing.T) {
	cause := errors.New("body read failed")
	client := &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusOK,
			Status:     "200 OK",
			Header:     make(http.Header),
			Body:       io.NopCloser(iotest.ErrReader(cause)),
		}, nil
	})}

	_, err := Latest(context.Background(), client, "https://api.example.com")
	if !errors.Is(err, cause) {
		t.Fatalf("Latest() error = %v, want the body's read error", err)
	}
	want := "reading https://api.example.com/repos/wangzw/peers/releases/latest"
	if !strings.Contains(err.Error(), want) {
		t.Errorf("Latest() error = %v, want it to contain %q", err, want)
	}
}

// TestLatestRejectsAnUnparsableAPIBase checks that a base URL the request
// builder rejects is reported.
func TestLatestRejectsAnUnparsableAPIBase(t *testing.T) {
	_, err := Latest(context.Background(), nil, "https://exa mple.com")
	if err == nil {
		t.Fatal("Latest() = nil, want an error")
	}
	if !strings.Contains(err.Error(), "building a request") {
		t.Errorf("Latest() error = %v, want it to report the request build", err)
	}
}

// TestHTTPClientDefaultsToTheStandardClient checks that a nil client resolves
// to the standard one.
func TestHTTPClientDefaultsToTheStandardClient(t *testing.T) {
	if got := httpClient(nil); got != http.DefaultClient {
		t.Errorf("httpClient(nil) = %p, want http.DefaultClient %p", got, http.DefaultClient)
	}
}
