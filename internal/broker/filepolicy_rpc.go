package broker

import (
	"context"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/pkg/peers/localpb"
)

// GetFilePolicy returns the files.* values an adapter enforces itself, for an
// agent of the caller's account. It reads them on every call and never returns
// files.accept_from, which the Broker evaluates, or files.bandwidth, which it
// enforces.
func (b *Broker) GetFilePolicy(ctx context.Context, req *localpb.FilePolicyRequest) (*localpb.FilePolicy, error) {
	if _, err := b.agentFor(ctx, req.GetAgentId()); err != nil {
		return nil, toStatus(err)
	}
	if filePolicyFails() {
		return nil, status.Error(codes.Unavailable, "the file policy is unavailable")
	}

	cfg := b.deps.Config
	receiveDir, err := filePolicyString(cfg, "files.receive_dir")
	if err != nil {
		return nil, err
	}
	receiveQuota, err := filePolicyUint(cfg, "files.receive_quota_mib")
	if err != nil {
		return nil, err
	}
	minFree, err := filePolicyUint(cfg, "files.min_free_mib")
	if err != nil {
		return nil, err
	}
	noWrite, err := filePolicyList(cfg, "files.no_write_dirs")
	if err != nil {
		return nil, err
	}
	neverSend, err := filePolicyList(cfg, "files.never_send")
	if err != nil {
		return nil, err
	}
	offerLifetime, err := filePolicyDuration(cfg, "files.offer_lifetime")
	if err != nil {
		return nil, err
	}
	resumeWindow, err := filePolicyDuration(cfg, "files.resume_window")
	if err != nil {
		return nil, err
	}
	stallTimeout, err := filePolicyDuration(cfg, "files.stall_timeout")
	if err != nil {
		return nil, err
	}

	return &localpb.FilePolicy{
		ReceiveDir:      receiveDir,
		ReceiveQuotaMib: receiveQuota,
		MinFreeMib:      minFree,
		NoWriteDirs:     noWrite,
		NeverSend:       neverSend,
		OfferLifetime:   durationpb.New(offerLifetime),
		ResumeWindow:    durationpb.New(resumeWindow),
		StallTimeout:    durationpb.New(stallTimeout),
	}, nil
}

// filePolicyReadError reports a configuration key the Broker could not read.
func filePolicyReadError(key string, err error) error {
	return toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_INTERNAL, "reading %s failed: %v", key, err))
}

func filePolicyValue(cfg ConfigSource, key string, kind config.ValueKind) (config.Value, error) {
	v, err := cfg.Get(key)
	if err != nil {
		return config.Value{}, filePolicyReadError(key, err)
	}
	if v.Kind != kind {
		return config.Value{}, toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_INTERNAL,
			"%s has type %v, want %v", key, v.Kind, kind))
	}
	return v, nil
}

func filePolicyString(cfg ConfigSource, key string) (string, error) {
	v, err := filePolicyValue(cfg, key, config.KindString)
	return v.String, err
}

func filePolicyUint(cfg ConfigSource, key string) (uint64, error) {
	v, err := filePolicyValue(cfg, key, config.KindInt)
	if err != nil {
		return 0, err
	}
	if v.Int < 0 {
		return 0, toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_INTERNAL, "%s is negative", key))
	}
	return uint64(v.Int), nil
}

func filePolicyList(cfg ConfigSource, key string) ([]string, error) {
	v, err := filePolicyValue(cfg, key, config.KindStringList)
	if err != nil {
		return nil, err
	}
	return append([]string(nil), v.Strings...), nil
}

func filePolicyDuration(cfg ConfigSource, key string) (time.Duration, error) {
	v, err := filePolicyValue(cfg, key, config.KindDuration)
	return v.Duration, err
}
