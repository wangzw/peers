//go:build conformance

package conformance

import (
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/wangzw/peers/test/realagent/driver"
)

// The two modes the suite runs in.
const (
	modeContainer = "container"
	modeHost      = "host"
)

// settings is the run's selection, made once in TestMain.
type settings struct {
	mode      string
	languages []*language
}

var run settings

// TestMain reads the run's two variables before any scenario runs. It needs no
// Docker and builds nothing: the image and each language's artifacts are built
// lazily by the first scenario that needs them.
func TestMain(m *testing.M) {
	selected, err := loadSettings()
	if err != nil {
		fmt.Fprintf(os.Stderr, "conformance: %v\n", err)
		os.Exit(1)
	}
	run = selected
	code := m.Run()
	removeRunDirectories()
	os.Exit(code)
}

// loadSettings reads CONFORMANCE_MODE and CONFORMANCE_LANGUAGES.
func loadSettings() (settings, error) {
	mode, err := selectMode(os.Getenv("CONFORMANCE_MODE"), driver.DockerAvailable() == nil)
	if err != nil {
		return settings{}, err
	}
	languages, err := selectLanguages(os.Getenv("CONFORMANCE_LANGUAGES"), registeredLanguages)
	if err != nil {
		return settings{}, err
	}
	if err := checkPrebuiltWheel(os.Getenv("CONFORMANCE_PYTHON_WHEEL")); err != nil {
		return settings{}, err
	}
	if err := checkPrebuiltTarball(os.Getenv("CONFORMANCE_TYPESCRIPT_TARBALL")); err != nil {
		return settings{}, err
	}
	return settings{mode: mode, languages: languages}, nil
}

// selectMode picks the mode: container when Docker is available and host
// otherwise; CONFORMANCE_MODE forces one, and container without Docker is an
// error.
func selectMode(value string, dockerAvailable bool) (string, error) {
	switch value {
	case "":
		if dockerAvailable {
			return modeContainer, nil
		}
		return modeHost, nil
	case modeContainer:
		if !dockerAvailable {
			return "", fmt.Errorf("CONFORMANCE_MODE=container requires Docker, and no Docker daemon is reachable")
		}
		return modeContainer, nil
	case modeHost:
		return modeHost, nil
	default:
		return "", fmt.Errorf("CONFORMANCE_MODE=%q is neither %q nor %q", value, modeHost, modeContainer)
	}
}

// selectLanguages limits the run to the languages value names, every registered
// language when it is empty. A name that is not registered fails the run before
// any scenario.
func selectLanguages(value string, registry []*language) ([]*language, error) {
	if strings.TrimSpace(value) == "" {
		return append([]*language(nil), registry...), nil
	}
	seen := map[string]bool{}
	var selected []*language
	for _, name := range strings.Split(value, ",") {
		name = strings.TrimSpace(name)
		if name == "" {
			return nil, fmt.Errorf("CONFORMANCE_LANGUAGES holds an empty language name")
		}
		if seen[name] {
			return nil, fmt.Errorf("CONFORMANCE_LANGUAGES names %q twice", name)
		}
		lang := findLanguage(registry, name)
		if lang == nil {
			return nil, fmt.Errorf("CONFORMANCE_LANGUAGES names %q, which is not a registered language; registered: %s", name, languageNames(registry))
		}
		seen[name] = true
		selected = append(selected, lang)
	}
	return selected, nil
}

func findLanguage(registry []*language, name string) *language {
	for _, lang := range registry {
		if lang.name == name {
			return lang
		}
	}
	return nil
}

func languageNames(registry []*language) string {
	names := make([]string, len(registry))
	for i, lang := range registry {
		names[i] = lang.name
	}
	return strings.Join(names, ", ")
}
