package broker

import (
	"context"
	"strings"
	"time"

	"golang.org/x/mod/semver"

	"github.com/wangzw/peers/internal/broker/localpb"
	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/update"
)

const updateCheckRequestTimeout = 30 * time.Second

// Called only after Run is ready and only for a formal release, so a
// non-release build never arms a check.
func (b *Broker) startUpdateChecks(ctx context.Context) {
	b.deps.Config.Subscribe("update.check", func(_, new config.Value) {
		if new.Kind == config.KindBool && !new.Bool {
			b.updateChecker.Clear()
		}
	})
	b.updateChecker.Start(ctx)
}

func (b *Broker) lookupLatestRelease(ctx context.Context) (update.Release, error) {
	latest := b.deps.LatestRelease
	if latest == nil {
		latest = update.Latest
	}
	lookupCtx, cancel := context.WithTimeout(ctx, updateCheckRequestTimeout)
	defer cancel()
	return latest(lookupCtx, b.deps.UpdateHTTPClient, b.deps.UpdateAPI)
}

func (b *Broker) updateCheckEnabled() bool {
	v, err := b.deps.Config.Get("update.check")
	if err != nil || v.Kind != config.KindBool {
		return true
	}
	return v.Bool
}

// updateCheckInterval returns the configured period, or zero when it is not
// readable as a duration; the checker applies the default.
func (b *Broker) updateCheckInterval() time.Duration {
	v, err := b.deps.Config.Get("update.check_interval")
	if err != nil || v.Kind != config.KindDuration {
		return 0
	}
	return v.Duration
}

// UpdateStatus reports the running version, the newer release the periodic
// check found and its release page. It needs no agent identity and no
// configuration-file permission, and answers empty availability for a
// non-release build.
func (b *Broker) UpdateStatus(context.Context, *localpb.UpdateStatusRequest) (*localpb.UpdateStatusResponse, error) {
	current := b.deps.Version
	available, releaseURL := b.updateChecker.Available()
	if !isReleaseVersion(current) {
		available, releaseURL = "", ""
	}
	return &localpb.UpdateStatusResponse{
		CurrentVersion:   current,
		AvailableVersion: available,
		ReleaseUrl:       releaseURL,
	}, nil
}

// isReleaseVersion reports whether v is a formal release: three numeric
// components without a leading v, no prerelease and no build metadata.
func isReleaseVersion(v string) bool {
	if v == "" || strings.HasPrefix(v, "v") {
		return false
	}
	tag := "v" + v
	if !semver.IsValid(tag) || semver.Canonical(tag) != tag {
		return false
	}
	return semver.Prerelease(tag) == ""
}
