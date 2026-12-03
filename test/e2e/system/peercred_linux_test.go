//go:build e2e && linux

package e2e

import (
	"net"

	"golang.org/x/sys/unix"
)

func unixPeerUID(conn *net.UnixConn) (uint32, error) {
	cred, err := unixPeerCred(conn)
	if err != nil {
		return 0, err
	}
	return cred.Uid, nil
}

func unixPeerPID(conn *net.UnixConn) (int, error) {
	cred, err := unixPeerCred(conn)
	if err != nil {
		return 0, err
	}
	return int(cred.Pid), nil
}

func unixPeerCred(conn *net.UnixConn) (*unix.Ucred, error) {
	raw, err := conn.SyscallConn()
	if err != nil {
		return nil, err
	}
	var cred *unix.Ucred
	var credErr error
	if err := raw.Control(func(fd uintptr) {
		cred, credErr = unix.GetsockoptUcred(int(fd), unix.SOL_SOCKET, unix.SO_PEERCRED)
	}); err != nil {
		return nil, err
	}
	if credErr != nil {
		return nil, credErr
	}
	return cred, nil
}
