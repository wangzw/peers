// Command sysrole runs one helper role for the macOS system-level service
// tests. The role used to live in the suite's test binary, which a root suite
// cannot re-execute as an ordinary account, so it is a separate program the
// suite installs as /usr/local/libexec/peers-e2e.
package main

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"os"
	"time"

	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protodelim"

	"github.com/wangzw/peers/internal/broker/helper"
	"github.com/wangzw/peers/internal/broker/helperpb"
	"github.com/wangzw/peers/test/e2e/node"
)

const (
	systemSocketPath = "/var/run/peers/broker.sock"

	getConfigTimeout = 15 * time.Second
	eventTimeout     = 30 * time.Second

	usage = "usage: sysrole access-check-many-groups <path> | sysrole get-config | sysrole system-update-status"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, usage)
		os.Exit(2)
	}
	var code int
	switch os.Args[1] {
	case "access-check-many-groups":
		code = accessCheck()
	case "get-config":
		code = getConfig()
	case "system-update-status":
		code = updateStatus()
	default:
		fmt.Fprintf(os.Stderr, "sysrole: unknown role %q\n%s\n", os.Args[1], usage)
		code = 2
	}
	os.Exit(code)
}

func accessCheck() int {
	if len(os.Args) < 3 {
		fmt.Fprintln(os.Stderr, "access-check-many-groups: missing path")
		return 2
	}
	var in bytes.Buffer
	req := &helperpb.AccessCheckRequest{
		ProtocolVersion: helperpb.ProtocolVersion,
		Path:            os.Args[2],
		Access:          helperpb.Access_ACCESS_READ,
	}
	if _, err := protodelim.MarshalTo(&in, req); err != nil {
		fmt.Printf("RESULT error=%q\n", err.Error())
		return 1
	}
	var out bytes.Buffer
	if err := helper.RunAccessCheck(&in, &out); err != nil {
		fmt.Printf("RESULT error=%q\n", err.Error())
		return 1
	}
	var resp helperpb.AccessCheckResponse
	if err := (protodelim.UnmarshalOptions{MaxSize: 4 << 20}).UnmarshalFrom(bufio.NewReader(&out), &resp); err != nil {
		fmt.Printf("RESULT error=%q\n", err.Error())
		return 1
	}
	fmt.Printf("RESULT allowed=%t uid=%d error=%q\n", resp.GetAllowed(), resp.GetUid(), resp.GetError())
	return 0
}

func getConfig() int {
	oracle, err := node.DialOracle(systemSocketPath)
	if err != nil {
		fmt.Printf("RESULT error=%q\n", err.Error())
		return 1
	}
	defer func() { _ = oracle.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), getConfigTimeout)
	defer cancel()
	resp, err := oracle.GetConfig(ctx, "")
	if err != nil {
		fmt.Printf("RESULT code=%s error=%q\n", status.Code(err), err.Error())
		return 1
	}
	fmt.Printf("RESULT entries=%d\n", len(resp.GetEntries()))
	return 0
}

func updateStatus() int {
	oracle, err := node.DialOracle(systemSocketPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "system-update-status: %v\n", err)
		return 1
	}
	defer func() { _ = oracle.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), eventTimeout)
	defer cancel()
	resp, err := oracle.UpdateStatus(ctx)
	if err != nil {
		fmt.Fprintf(os.Stderr, "system-update-status: %v\n", err)
		return 1
	}
	fmt.Println(resp.GetCurrentVersion())
	return 0
}
