// Command stubmodel is an OpenAI-compatible model server for tests of real
// agent programs.
//
// It listens on 127.0.0.1, answers the Responses API, the chat-completions API
// and the Anthropic Messages API, and logs every model request as one JSON
// line. What it answers is scripted in a control file that it re-reads before
// every request. Tests never reach a real model or need an account.
package main

import (
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
)

// defaultListen keeps the stub on loopback: a test never reaches it from
// outside the container.
const defaultListen = "127.0.0.1:0"

func main() {
	listen := flag.String("listen", defaultListen, "listen address")
	controlPath := flag.String("control", "", "control file (I12)")
	logPath := flag.String("log", "stub-requests.jsonl", "request log file (I12)")
	portFile := flag.String("port-file", "", "file to write the chosen port to")
	flag.Parse()

	listener, err := net.Listen("tcp", *listen)
	if err != nil {
		log.Fatalf("stubmodel: listening on %s: %v", *listen, err)
	}
	server, err := NewServer(*controlPath, *logPath)
	if err != nil {
		log.Fatalf("stubmodel: %v", err)
	}
	defer func() { _ = server.Close() }()

	port := listener.Addr().(*net.TCPAddr).Port
	if *portFile != "" {
		if err := os.WriteFile(*portFile, []byte(fmt.Sprintf("%d\n", port)), 0o644); err != nil {
			log.Fatalf("stubmodel: writing the port file: %v", err)
		}
	}
	server.Log(logLine{Kind: "listening", Address: listener.Addr().String(), Port: port})
	fmt.Printf("stubmodel listening on %s\n", listener.Addr())
	if err := http.Serve(listener, server); err != nil {
		log.Fatalf("stubmodel: serving: %v", err)
	}
}
