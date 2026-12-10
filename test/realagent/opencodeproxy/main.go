// Command opencodeproxy is a test tool that sits on the loopback address an
// opencode service record names and produces the refusal a scenario needs: it
// forwards a request to the real service (real409, forward) or answers the
// refusal itself (close401). It runs inside the scenario's container and
// changes no network configuration.
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"strings"
	"sync/atomic"
)

func main() {
	listen := flag.String("listen", "127.0.0.1:0", "address to listen on")
	portFile := flag.String("port-file", "", "file to write the listening port to")
	mode := flag.String("mode", "close401", "real409 | forward | close401")
	realURL := flag.String("real", "", "real opencode service base URL")
	realPassword := flag.String("real-password", "", "real service password")
	otherSession := flag.String("other-session", "", "session id the conflict seed goes to")
	flag.Parse()

	client := &http.Client{Transport: &http.Transport{Proxy: nil}}
	var syntheticCount atomic.Int64

	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(io.LimitReader(r.Body, 4<<20))
		isSynthetic := r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/synthetic")
		switch *mode {
		case "close401":
			if isSynthetic && syntheticCount.Add(1) == 1 {
				log.Printf("%s %s -> close without answer", r.Method, r.URL.Path)
				hj, ok := w.(http.Hijacker)
				if !ok {
					http.Error(w, "no hijack", http.StatusInternalServerError)
					return
				}
				conn, _, err := hj.Hijack()
				if err == nil {
					_ = conn.Close()
				}
				return
			}
			log.Printf("%s %s -> 401", r.Method, r.URL.Path)
			http.Error(w, `{"error":"probe credentials"}`, http.StatusUnauthorized)
		case "real409":
			// Seeding the request's own id into another session makes the real
			// service answer the forwarded request with the 409 it gives an id
			// held by another session.
			if isSynthetic && *otherSession != "" && *realURL != "" {
				var parsed map[string]any
				if err := json.Unmarshal(body, &parsed); err == nil {
					id, _ := parsed["id"].(string)
					parsed["text"] = "conflict seed"
					seed, _ := json.Marshal(parsed)
					seedURL := strings.TrimRight(*realURL, "/") + "/api/session/" + *otherSession + "/synthetic"
					req, err := http.NewRequest(http.MethodPost, seedURL, bytes.NewReader(seed))
					if err == nil {
						req.SetBasicAuth("opencode", *realPassword)
						req.Header.Set("Content-Type", "application/json")
						resp, err := client.Do(req)
						status := 0
						if err == nil {
							status = resp.StatusCode
							_ = resp.Body.Close()
						}
						log.Printf("seeded id %q into %s -> %d %v", id, *otherSession, status, err)
					}
				}
			}
			status, payload := forward(client, *realURL, *realPassword, r.Method, r.URL.RequestURI(), body)
			log.Printf("%s %s -> %d (forwarded)", r.Method, r.URL.Path, status)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(status)
			_, _ = w.Write(payload)
		case "forward":
			status, payload := forwardAuthorization(client, *realURL, r.Header.Get("Authorization"), r.Method, r.URL.RequestURI(), body)
			log.Printf("%s %s -> %d (forwarded)", r.Method, r.URL.Path, status)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(status)
			_, _ = w.Write(payload)
		default:
			http.Error(w, "unknown mode", http.StatusInternalServerError)
		}
	})

	ln, err := net.Listen("tcp", *listen)
	if err != nil {
		log.Fatal(err)
	}
	srv := &http.Server{Handler: mux}
	if *portFile != "" {
		addr := ln.Addr().String()
		if i := strings.LastIndexByte(addr, ':'); i >= 0 {
			if err := os.WriteFile(*portFile, []byte(addr[i+1:]+"\n"), 0o644); err != nil {
				log.Fatal(err)
			}
		}
	}
	log.Printf("opencodeproxy %s listening on %s", *mode, ln.Addr().String())
	if err := srv.Serve(ln); err != nil {
		log.Fatal(err)
	}
}

func forward(client *http.Client, base, password, method, uri string, body []byte) (int, []byte) {
	req, err := http.NewRequest(method, strings.TrimRight(base, "/")+uri, bytes.NewReader(body))
	if err != nil {
		return http.StatusBadGateway, []byte(fmt.Sprintf("%v", err))
	}
	req.SetBasicAuth("opencode", password)
	return doForward(client, req)
}

func forwardAuthorization(client *http.Client, base, authorization, method, uri string, body []byte) (int, []byte) {
	req, err := http.NewRequest(method, strings.TrimRight(base, "/")+uri, bytes.NewReader(body))
	if err != nil {
		return http.StatusBadGateway, []byte(fmt.Sprintf("%v", err))
	}
	if authorization != "" {
		req.Header.Set("Authorization", authorization)
	}
	return doForward(client, req)
}

func doForward(client *http.Client, req *http.Request) (int, []byte) {
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return http.StatusBadGateway, []byte(fmt.Sprintf("%v", err))
	}
	defer func() { _ = resp.Body.Close() }()
	data, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	return resp.StatusCode, data
}
