package relay

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/relay/relayusers"
)

// TestUsersFileReloadNeverAdoptsPartialWrite checks that the relay's reload,
// which reads the users file with relayusers.Load, never adopts or rejects a
// half-written file while relayusers rewrites it in place.
func TestUsersFileReloadNeverAdoptsPartialWrite(t *testing.T) {
	const (
		name   = "probe-user"
		rounds = 50
	)
	note := strings.Repeat("n", 200)
	path := filepath.Join(t.TempDir(), "relay-users.yaml")
	if err := os.WriteFile(path, relayusers.Template(), 0o600); err != nil {
		t.Fatalf("write users file: %v", err)
	}

	done := make(chan struct{})
	var wg sync.WaitGroup
	var (
		reads, empty, withUser int
		notAdopted             []string
	)
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-done:
				return
			default:
			}
			f, err := relayusers.Load(path)
			reads++
			switch {
			case err != nil:
				notAdopted = append(notAdopted, fmt.Sprintf("read %d was not adopted: %v", reads, err))
			case len(f.Users) == 0:
				empty++
			case len(f.Users) == 1 && f.Users[0].Name == name && f.Users[0].Note == note &&
				!f.Users[0].Disabled && len(f.Users[0].Keys) == 0:
				withUser++
			default:
				notAdopted = append(notAdopted, fmt.Sprintf("read %d adopted a half-written file: %+v", reads, f))
			}
			// Pace the reader so the writer's exclusive lock is not starved
			// while it truncates, writes and syncs.
			time.Sleep(25 * time.Microsecond)
		}
	}()

	for i := 0; i < rounds; i++ {
		if _, err := relayusers.AddUser(path, name, note, nil); err != nil {
			close(done)
			wg.Wait()
			t.Fatalf("round %d: AddUser: %v", i, err)
		}
		if _, _, err := relayusers.RemoveUser(path, name); err != nil {
			close(done)
			wg.Wait()
			t.Fatalf("round %d: RemoveUser: %v", i, err)
		}
	}
	close(done)
	wg.Wait()

	for _, failure := range notAdopted {
		t.Error(failure)
	}
	t.Logf("%d reads: %d empty, %d with the user, %d not adopted", reads, empty, withUser, len(notAdopted))
}
