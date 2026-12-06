package sysfixture

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

// Build builds every fixture except TestBinary into out, which must be an
// absolute path, as the calling account, from the module whose go.mod the
// working directory lies in. Every source edit of a next release must match
// exactly once; the error names the fixture and, for a failed edit, the file.
func Build(out, goos, goarch string) error {
	if !filepath.IsAbs(out) {
		return fmt.Errorf("fixture directory %q is not an absolute path", out)
	}
	info, err := os.Stat(out)
	if err != nil {
		return fmt.Errorf("fixture directory: %w", err)
	}
	if !info.IsDir() {
		return fmt.Errorf("fixture directory %s is not a directory", out)
	}
	root, err := moduleRoot()
	if err != nil {
		return err
	}
	for _, fixture := range fixtures {
		if err := buildFixture(root, out, goos, goarch, fixture); err != nil {
			return err
		}
	}
	return nil
}

func buildFixture(root, out, goos, goarch string, fixture fixtureSpec) error {
	if err := checkEdits(root, fixture); err != nil {
		return err
	}
	args := []string{"build"}
	if fixture.version != "" {
		args = append(args, "-trimpath", "-ldflags", "-X main.version="+fixture.version)
	}
	if len(fixture.tags) > 0 {
		args = append(args, "-tags", strings.Join(fixture.tags, ","))
	}
	if len(fixture.edits) > 0 {
		overlay, cleanup, err := writeOverlay(root, fixture)
		if err != nil {
			return err
		}
		defer cleanup()
		args = append(args, "-overlay="+overlay)
	}
	args = append(args, "-o", filepath.Join(out, fixture.name), fixture.pkg)

	cmd := exec.Command("go", args...)
	cmd.Dir = root
	cmd.Env = append(os.Environ(), "CGO_ENABLED=0")
	if goos != "" {
		cmd.Env = append(cmd.Env, "GOOS="+goos)
	}
	if goarch != "" {
		cmd.Env = append(cmd.Env, "GOARCH="+goarch)
	}
	combined, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("build the %s fixture (%s): %w\n%s", fixture.name, fixture.pkg, err, strings.TrimSpace(string(combined)))
	}
	return nil
}

// checkEdits verifies every edit of fixture before a build writes anything, so
// an edit that no longer matches fails with the fixture and the file instead of
// an opaque go build error.
func checkEdits(root string, fixture fixtureSpec) error {
	for _, edit := range fixture.edits {
		data, err := os.ReadFile(filepath.Join(root, edit.path))
		if err != nil {
			return fmt.Errorf("%s: reading %s: %w", fixture.name, edit.path, err)
		}
		if got := strings.Count(string(data), edit.original); got != 1 {
			return fmt.Errorf("%s: %s has %d matches of the text the release build replaces, want exactly 1", fixture.name, edit.path, got)
		}
	}
	return nil
}

// writeOverlay writes the edited copies of the fixture's sources and the go
// build overlay that substitutes them. Edits naming the same file apply in
// order to one copy.
func writeOverlay(root string, fixture fixtureSpec) (string, func(), error) {
	dir, err := os.MkdirTemp("", "sysfixture-overlay-")
	if err != nil {
		return "", nil, fmt.Errorf("%s: creating the overlay directory: %w", fixture.name, err)
	}
	cleanup := func() { _ = os.RemoveAll(dir) }

	contents := make(map[string]string, len(fixture.edits))
	order := make([]string, 0, len(fixture.edits))
	for _, edit := range fixture.edits {
		source := filepath.Join(root, edit.path)
		content, ok := contents[source]
		if !ok {
			data, err := os.ReadFile(source)
			if err != nil {
				cleanup()
				return "", nil, fmt.Errorf("%s: reading %s: %w", fixture.name, edit.path, err)
			}
			content = string(data)
			order = append(order, source)
		}
		if got := strings.Count(content, edit.original); got != 1 {
			cleanup()
			return "", nil, fmt.Errorf("%s: %s has %d matches of the text the release build replaces, want exactly 1", fixture.name, edit.path, got)
		}
		contents[source] = strings.Replace(content, edit.original, edit.replacement, 1)
	}

	replace := make(map[string]string, len(order))
	for i, source := range order {
		modified := filepath.Join(dir, fmt.Sprintf("%d-%s", i, filepath.Base(source)))
		if err := os.WriteFile(modified, []byte(contents[source]), 0o644); err != nil {
			cleanup()
			return "", nil, fmt.Errorf("%s: writing the overlaid %s: %w", fixture.name, source, err)
		}
		replace[source] = modified
	}
	overlay := filepath.Join(dir, "overlay.json")
	data, err := json.Marshal(struct {
		Replace map[string]string `json:"Replace"`
	}{Replace: replace})
	if err != nil {
		cleanup()
		return "", nil, fmt.Errorf("%s: encoding the build overlay: %w", fixture.name, err)
	}
	if err := os.WriteFile(overlay, data, 0o644); err != nil {
		cleanup()
		return "", nil, fmt.Errorf("%s: writing the build overlay: %w", fixture.name, err)
	}
	return overlay, cleanup, nil
}

// moduleRoot returns the root directory of the Go module the working directory
// lies in.
func moduleRoot() (string, error) {
	out, err := exec.Command("go", "env", "GOMOD").Output()
	if err != nil {
		return "", fmt.Errorf("go env GOMOD: %w", err)
	}
	gomod := strings.TrimSpace(string(out))
	if gomod == "" || gomod == os.DevNull {
		return "", errors.New("the working directory is not inside a Go module")
	}
	return filepath.Dir(gomod), nil
}
