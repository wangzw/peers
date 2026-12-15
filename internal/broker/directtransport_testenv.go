//go:build peers_testenv

package broker

import (
	"os"
	"sync"

	"golang.org/x/sys/unix"
)

const testDirectDumpMax = 4 << 20

// testMaybeWrapDirectPair replaces the Brokers direct socketpair with a
// test-only proxy when PEERS_TEST_FILE_DIRECT_SOCKET_DUMP names a file, so a
// conformance scenario can inspect the bytes the adapters exchanged over the
// direct socket. The adapters receive the two returned descriptors; the proxy
// copies between their peer ends and records a bounded prefix of both
// directions to the dump file.
func testMaybeWrapDirectPair(fd0, fd1 int) (int, int, error) {
	path := os.Getenv("PEERS_TEST_FILE_DIRECT_SOCKET_DUMP")
	if path == "" {
		return fd0, fd1, nil
	}
	senderPair, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM, 0)
	if err != nil {
		return fd0, fd1, nil
	}
	receiverPair, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM, 0)
	if err != nil {
		_ = unix.Close(senderPair[0])
		_ = unix.Close(senderPair[1])
		return fd0, fd1, nil
	}
	for _, fd := range []int{senderPair[0], senderPair[1], receiverPair[0], receiverPair[1]} {
		unix.CloseOnExec(fd)
	}
	_ = unix.Close(fd0)
	_ = unix.Close(fd1)
	proxySender := os.NewFile(uintptr(senderPair[1]), "peers-direct-proxy-sender")
	proxyReceiver := os.NewFile(uintptr(receiverPair[1]), "peers-direct-proxy-receiver")
	go runDirectDumpProxy(path, proxySender, proxyReceiver)
	return senderPair[0], receiverPair[0], nil
}

func runDirectDumpProxy(path string, sender, receiver *os.File) {
	dump, _ := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	var mu sync.Mutex
	var total int64
	copyDir := func(dst, src *os.File) {
		buf := make([]byte, 32*1024)
		for {
			n, err := src.Read(buf)
			if n > 0 {
				if dump != nil {
					mu.Lock()
					if total < testDirectDumpMax {
						data := buf[:n]
						if remaining := testDirectDumpMax - total; int64(len(data)) > remaining {
							data = data[:remaining]
						}
						if written, _ := dump.Write(data); written > 0 {
							total += int64(written)
						}
					}
					mu.Unlock()
				}
				if _, werr := dst.Write(buf[:n]); werr != nil {
					return
				}
			}
			if err != nil {
				return
			}
		}
	}
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		copyDir(receiver, sender)
	}()
	go func() {
		defer wg.Done()
		copyDir(sender, receiver)
	}()
	wg.Wait()
	_ = sender.Close()
	_ = receiver.Close()
	if dump != nil {
		_ = dump.Close()
	}
}
