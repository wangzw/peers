package broker

import (
	"context"
	"fmt"
	"log/slog"
	"os"

	"github.com/wangzw/peers/internal/broker/helper"
	"github.com/wangzw/peers/internal/progname"
)

// helperAccess is the part of *helper.AccessChecker used by the system Broker.
type helperAccess interface {
	Check(ctx context.Context, uid uint32, path string, need helper.Access) (bool, error)
}

type systemChecker struct{ c helperAccess }

func (s systemChecker) Check(ctx context.Context, who Caller, path string, need Access) (bool, error) {
	switch need {
	case AccessRead:
		return s.c.Check(ctx, who.UID, path, helper.AccessRead)
	case AccessWrite:
		return s.c.Check(ctx, who.UID, path, helper.AccessWrite)
	case AccessNone:
		return true, nil
	default:
		return false, fmt.Errorf("unknown access level %d", need)
	}
}

// The system Broker allows this many permission checks at once, with at most
// accessChecksPerAccount for one account.
const (
	accessChecksConcurrent = 8
	accessChecksPerAccount = 2
)

// newSystemDeps builds the access checker of a system Broker.
func newSystemDeps(exe string, logger *slog.Logger) accessChecker {
	return systemChecker{c: &helper.AccessChecker{
		Exe:           exe,
		Logger:        logger,
		MaxConcurrent: accessChecksConcurrent,
		MaxPerAccount: accessChecksPerAccount,
	}}
}

// systemAssembler runs first when the run is in system mode, so asm.Access is
// filled before configWiring reads it.
type systemAssembler struct {
	executable func() (string, error)                              // nil: os.Executable
	newDeps    func(exe string, logger *slog.Logger) accessChecker // nil: newSystemDeps
}

var _ Assembler = systemAssembler{}

func (systemAssembler) Name() string { return "system" }

func (a systemAssembler) Assemble(_ context.Context, _ ConfigSource, deps *Deps, asm *Assembly) ([]Component, error) {
	executable := a.executable
	if executable == nil {
		executable = os.Executable
	}
	exe, err := executable()
	if err != nil {
		return nil, fmt.Errorf("locating the peers executable: %w", err)
	}
	client, err := progname.ClientBinary(exe)
	if err != nil {
		return nil, fmt.Errorf("locating the peers executable: %w", err)
	}
	newDeps := a.newDeps
	if newDeps == nil {
		newDeps = newSystemDeps
	}
	deps.AllowCaller = func(Caller) bool { return true }
	asm.Access = newDeps(client, deps.Logger)
	return nil, nil
}

// assemblersFor returns opts.Assemblers (DefaultAssemblers when nil) with a
// system assembler prepended when system is true, and does not modify
// opts.Assemblers.
func assemblersFor(opts RunOptions, system bool) []Assembler {
	list := opts.Assemblers
	if list == nil {
		list = DefaultAssemblers()
	}
	if system {
		return append([]Assembler{systemAssembler{}}, list...)
	}
	return list
}

var (
	_ helperAccess  = (*helper.AccessChecker)(nil)
	_ accessChecker = systemChecker{}
)
