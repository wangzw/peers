//go:build conformance

package conformance

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

// The Python language entry and the paths its build step uses. The program
// directory is created at the fixed container path, so the virtual
// environment's absolute paths hold in every scenario container it is copied
// into.
const (
	containerPythonSource     = "/opt/conformance/sdk/python"
	containerPythonWheelhouse = "/opt/conformance/wheelhouse"
	containerPythonWheels     = "/opt/conformance/wheels"
	containerPythonBuild      = "/opt/conformance/build"
	containerPythonProgram    = programRoot + "/python"
)

// pipEnv keeps pip offline and from writing bytecode or a cache.
var pipEnv = []string{
	"PIP_DISABLE_PIP_VERSION_CHECK=1",
	"PYTHONDONTWRITEBYTECODE=1",
}

// pythonSourceDir returns the Python SDK source directory the build steps
// package. The runner's own test points it at a copy holding a planted error.
var pythonSourceDir = func() (string, error) {
	root, err := moduleRoot()
	if err != nil {
		return "", err
	}
	return filepath.Join(root, "sdk/python"), nil
}

// pythonLanguage is the suite's Python entry: a virtual environment built from
// the SDK's lock file, its interpreter running driver.py from the program
// directory with an isolated sys.path, and bin on the search path.
var pythonLanguage = &language{
	name:          "python",
	driverCommand: "bin/python",
	driverArgs:    []string{"-I", programPlaceholder + "/driver.py"},
	pathEntries:   []string{"bin"},
	build:         buildPython,
}

// checkPrebuiltWheel refuses a CONFORMANCE_PYTHON_WHEEL value that is not an
// absolute path to a peers_sdk wheel, before any scenario runs.
func checkPrebuiltWheel(value string) error {
	if value == "" {
		return nil
	}
	if !filepath.IsAbs(value) {
		return fmt.Errorf("CONFORMANCE_PYTHON_WHEEL=%q is not an absolute path", value)
	}
	info, err := os.Stat(value)
	if err != nil {
		return fmt.Errorf("CONFORMANCE_PYTHON_WHEEL=%q: %w", value, err)
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("CONFORMANCE_PYTHON_WHEEL=%q is not a regular file", value)
	}
	name := filepath.Base(value)
	if !strings.HasPrefix(name, "peers_sdk-") || !strings.HasSuffix(name, ".whl") {
		return fmt.Errorf("CONFORMANCE_PYTHON_WHEEL=%q is not a peers_sdk-*.whl file", value)
	}
	return nil
}

// buildPython produces the Python program directory in the run's mode.
func buildPython(tb testing.TB, b buildRequest) (string, error) {
	if b.mode == modeHost {
		return buildPythonHost(tb)
	}
	return buildPythonContainer(tb)
}

// buildPythonContainer builds the artifacts once in a build container started
// from the run's image, with no network, and copies the program directory out.
func buildPythonContainer(tb testing.TB) (string, error) {
	image := conformanceImage(tb)
	dir, err := newRunDir("conformance-python-")
	if err != nil {
		return "", err
	}
	containerID, err := startPythonBuildContainer(tb, image)
	if err != nil {
		return "", err
	}
	tb.Cleanup(func() { removePythonBuildContainer(tb, containerID) })

	root, err := moduleRoot()
	if err != nil {
		return "", err
	}
	source, err := pythonSourceDir()
	if err != nil {
		return "", err
	}
	sourceDir, err := newRunDir("conformance-python-src-")
	if err != nil {
		return "", err
	}
	if err := stagePythonSources(source, sourceDir); err != nil {
		return "", err
	}
	if out, err := pythonExec(containerID, nil, "mkdir", "-p", containerPythonSource); err != nil {
		return "", fmt.Errorf("creating the Python source directory: %w\n%s", err, out)
	}
	if out, err := exec.Command("docker", "cp", sourceDir+"/.", containerID+":"+containerPythonSource).CombinedOutput(); err != nil {
		return "", fmt.Errorf("copying the Python SDK's sources into the build container: %w\n%s", err, out)
	}

	wheel := os.Getenv("CONFORMANCE_PYTHON_WHEEL")
	if wheel == "" {
		wheel, err = buildPythonWheelInContainer(tb, containerID)
	} else {
		if out, err := pythonExec(containerID, nil, "mkdir", "-p", containerPythonWheels); err != nil {
			return "", fmt.Errorf("creating the wheel directory: %w\n%s", err, out)
		}
		dst := containerPythonWheels + "/" + filepath.Base(wheel)
		if out, err := exec.Command("docker", "cp", wheel, containerID+":"+dst).CombinedOutput(); err != nil {
			return "", fmt.Errorf("copying the prebuilt wheel into the build container: %w\n%s", err, out)
		}
		wheel = dst
	}
	if err != nil {
		return "", err
	}
	logWheelHashInContainer(tb, containerID, wheel)

	if out, err := pythonExec(containerID, nil, "python3", "-m", "venv", "--clear", containerPythonProgram); err != nil {
		return "", fmt.Errorf("creating the Python program directory: %w\n%s", err, out)
	}
	programPython := containerPythonProgram + "/bin/python"
	tb.Logf("python: %s -m pip install --no-index --find-links %s --disable-pip-version-check %s", programPython, containerPythonWheelhouse, wheel)
	if out, err := pythonExec(containerID, pipEnv, programPython, "-m", "pip", "install", "--no-index", "--find-links", containerPythonWheelhouse, "--disable-pip-version-check", wheel); err != nil {
		return "", fmt.Errorf("installing the Python SDK into the program directory: %w\n%s", err, out)
	}
	if out, err := pythonExec(containerID, pipEnv, programPython, "-c", "import peers"); err != nil {
		return "", fmt.Errorf("importing the installed Python SDK: %w\n%s", err, out)
	}
	if out, err := exec.Command("docker", "cp", pythonDriverSource(root), containerID+":"+containerPythonProgram+"/driver.py").CombinedOutput(); err != nil {
		return "", fmt.Errorf("copying the driver into the program directory: %w\n%s", err, out)
	}
	if out, err := exec.Command("docker", "cp", containerID+":"+containerPythonProgram+"/.", dir).CombinedOutput(); err != nil {
		return "", fmt.Errorf("copying the program directory out: %w\n%s", err, out)
	}
	if err := checkNoGoBuildInfo("the Python SDK's program directory", dir); err != nil {
		return "", err
	}
	return dir, nil
}

// buildPythonWheelInContainer builds the SDK's wheel offline from the image's
// wheelhouse and returns its container path.
func buildPythonWheelInContainer(tb testing.TB, containerID string) (string, error) {
	if out, err := pythonExec(containerID, nil, "mkdir", "-p", containerPythonWheels); err != nil {
		return "", fmt.Errorf("creating the wheel directory: %w\n%s", err, out)
	}
	if out, err := pythonExec(containerID, nil, "python3", "-m", "venv", "--clear", containerPythonBuild); err != nil {
		return "", fmt.Errorf("creating the Python build directory: %w\n%s", err, out)
	}
	buildPython := containerPythonBuild + "/bin/python"
	tb.Logf("python: %s -m pip install --no-index --find-links %s --disable-pip-version-check hatchling", buildPython, containerPythonWheelhouse)
	if out, err := pythonExec(containerID, pipEnv, buildPython, "-m", "pip", "install", "--no-index", "--find-links", containerPythonWheelhouse, "--disable-pip-version-check", "hatchling"); err != nil {
		return "", fmt.Errorf("installing the build backend from the wheelhouse: %w\n%s", err, out)
	}
	tb.Logf("python: %s -m pip wheel --no-deps --no-build-isolation --no-index --wheel-dir %s %s", buildPython, containerPythonWheels, containerPythonSource)
	if out, err := pythonExec(containerID, pipEnv, buildPython, "-m", "pip", "wheel", "--no-deps", "--no-build-isolation", "--no-index", "--wheel-dir", containerPythonWheels, containerPythonSource); err != nil {
		return "", fmt.Errorf("building the Python SDK's wheel: %w\n%s", err, out)
	}
	return containerWheelPath(containerID)
}

// buildPythonHost fills a wheelhouse under the run's temporary directory,
// builds the wheel there and creates the program directory with --no-index.
func buildPythonHost(tb testing.TB) (string, error) {
	python, err := findHostPython()
	if err != nil {
		return "", err
	}
	root, err := moduleRoot()
	if err != nil {
		return "", err
	}
	source, err := pythonSourceDir()
	if err != nil {
		return "", err
	}
	dir, err := newRunDir("conformance-python-")
	if err != nil {
		return "", err
	}
	wheelhouse := filepath.Join(dir, "wheelhouse")
	lock := filepath.Join(root, "sdk/python/requirements-dev.txt")
	tb.Logf("python: %s -m pip download --no-cache-dir --require-hashes -r %s -d %s", python, lock, wheelhouse)
	if out, err := runHostPython(15*time.Minute, python, "-m", "pip", "download", "--no-cache-dir", "--require-hashes", "-r", lock, "-d", wheelhouse); err != nil {
		return "", fmt.Errorf("filling the Python wheelhouse from the lock file: %w\n%s", err, out)
	}

	wheel := os.Getenv("CONFORMANCE_PYTHON_WHEEL")
	if wheel == "" {
		wheels := filepath.Join(dir, "wheels")
		build := filepath.Join(dir, "build")
		if out, err := runHostPython(2*time.Minute, python, "-m", "venv", build); err != nil {
			return "", fmt.Errorf("creating the Python build directory: %w\n%s", err, out)
		}
		buildPython := filepath.Join(build, "bin", "python")
		tb.Logf("python: %s -m pip install --no-index --find-links %s --disable-pip-version-check hatchling", buildPython, wheelhouse)
		if out, err := runHostPython(5*time.Minute, buildPython, "-m", "pip", "install", "--no-index", "--find-links", wheelhouse, "--disable-pip-version-check", "hatchling"); err != nil {
			return "", fmt.Errorf("installing the build backend from the wheelhouse: %w\n%s", err, out)
		}
		tb.Logf("python: %s -m pip wheel --no-deps --no-build-isolation --no-index --wheel-dir %s %s", buildPython, wheels, source)
		if out, err := runHostPython(10*time.Minute, buildPython, "-m", "pip", "wheel", "--no-deps", "--no-build-isolation", "--no-index", "--wheel-dir", wheels, source); err != nil {
			return "", fmt.Errorf("building the Python SDK's wheel: %w\n%s", err, out)
		}
		wheel, err = findWheel(wheels)
		if err != nil {
			return "", err
		}
	}
	if err := logWheelHash(tb, wheel); err != nil {
		return "", err
	}

	program := filepath.Join(dir, "python")
	if out, err := runHostPython(2*time.Minute, python, "-m", "venv", program); err != nil {
		return "", fmt.Errorf("creating the Python program directory: %w\n%s", err, out)
	}
	programPython := filepath.Join(program, "bin", "python")
	tb.Logf("python: %s -m pip install --no-index --find-links %s --disable-pip-version-check %s", programPython, wheelhouse, wheel)
	if out, err := runHostPython(5*time.Minute, programPython, "-m", "pip", "install", "--no-index", "--find-links", wheelhouse, "--disable-pip-version-check", wheel); err != nil {
		return "", fmt.Errorf("installing the Python SDK into the program directory: %w\n%s", err, out)
	}
	if out, err := runHostPython(2*time.Minute, programPython, "-c", "import peers"); err != nil {
		return "", fmt.Errorf("importing the installed Python SDK: %w\n%s", err, out)
	}
	if err := copyFile(pythonDriverSource(root), filepath.Join(program, "driver.py")); err != nil {
		return "", fmt.Errorf("copying the driver into the program directory: %w", err)
	}
	if err := checkNoGoBuildInfo("the Python SDK's program directory", program); err != nil {
		return "", err
	}
	return program, nil
}

// pythonDriverSource returns the path of the Python driver in the tree.
func pythonDriverSource(root string) string {
	return filepath.Join(root, "test/conformance/drivers/python/driver.py")
}

// stagePythonSources copies source's files into dir, leaving out the virtual
// environments, caches and build outputs the SDK's .gitignore names.
func stagePythonSources(source, dir string) error {
	return filepath.WalkDir(source, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			if path != source && pythonSourceSkipDir(entry.Name()) {
				return filepath.SkipDir
			}
			return nil
		}
		name := entry.Name()
		if name == ".coverage" || strings.HasSuffix(name, ".pyc") || strings.HasSuffix(name, ".pyo") {
			return nil
		}
		rel, err := filepath.Rel(source, path)
		if err != nil {
			return err
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return fmt.Errorf("reading %s: %w", path, err)
		}
		dst := filepath.Join(dir, rel)
		if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
			return fmt.Errorf("creating %s: %w", filepath.Dir(dst), err)
		}
		if err := os.WriteFile(dst, data, 0o644); err != nil {
			return fmt.Errorf("writing %s: %w", dst, err)
		}
		return nil
	})
}

// pythonSourceSkipDir reports whether a directory in the SDK's tree holds only
// a virtual environment, a cache or a build output.
func pythonSourceSkipDir(name string) bool {
	switch name {
	case ".venv", ".mypy_cache", ".pytest_cache", ".ruff_cache", "__pycache__", "dist", "build", "htmlcov":
		return true
	}
	return false
}

// startPythonBuildContainer starts the build container from image, with no
// network, as the image's ordinary account. Its main process ends when the
// test binary's deadline passes, so a killed run's container removes itself.
func startPythonBuildContainer(tb testing.TB, image string) (string, error) {
	seconds := int64(3600)
	if deadline, ok := deadlineOf(tb); ok {
		seconds = int64(time.Until(deadline).Seconds()) + 60
		if seconds < 60 {
			seconds = 60
		}
	}
	name := "peers-conformance-python-build-" + runID() + "-" + strconv.FormatInt(time.Now().UnixNano(), 10)
	args := []string{
		"run", "-d", "--rm", "--init",
		"--network", "none", "--cap-drop", "NET_RAW",
		"--name", name,
		"--label", "peers-conformance-run=" + runID(),
		image, "sleep", strconv.FormatInt(seconds, 10),
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	out, err := exec.CommandContext(ctx, "docker", args...).Output()
	if err != nil {
		return "", fmt.Errorf("starting the Python build container: %w\n%s", err, out)
	}
	return strings.TrimSpace(string(out)), nil
}

// deadlineOf returns the test's deadline when the value carries one.
func deadlineOf(tb testing.TB) (time.Time, bool) {
	if d, ok := tb.(interface{ Deadline() (time.Time, bool) }); ok {
		return d.Deadline()
	}
	return time.Time{}, false
}

// removePythonBuildContainer removes the build container by its recorded id.
func removePythonBuildContainer(tb testing.TB, id string) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	if out, err := exec.CommandContext(ctx, "docker", "rm", "-f", id).CombinedOutput(); err != nil {
		tb.Logf("removing the Python build container %s: %v\n%s", id, err, out)
	}
}

// pythonExec runs argv as the image's ordinary account in the build container.
func pythonExec(containerID string, env []string, argv ...string) (string, error) {
	args := []string{"exec", "-u", "conformance"}
	for _, e := range env {
		args = append(args, "-e", e)
	}
	args = append(args, containerID)
	args = append(args, argv...)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	out, err := exec.CommandContext(ctx, "docker", args...).CombinedOutput()
	return string(out), err
}

// containerWheelPath returns the one peers_sdk wheel the build wrote.
func containerWheelPath(containerID string) (string, error) {
	out, err := pythonExec(containerID, nil, "ls", containerPythonWheels)
	if err != nil {
		return "", fmt.Errorf("listing the wheel directory: %w\n%s", err, out)
	}
	for _, name := range nonEmptyLines(out) {
		if strings.HasPrefix(name, "peers_sdk-") && strings.HasSuffix(name, ".whl") {
			return containerPythonWheels + "/" + name, nil
		}
	}
	return "", fmt.Errorf("the wheel build wrote no peers_sdk-*.whl in %s:\n%s", containerPythonWheels, out)
}

// logWheelHashInContainer logs the wheel's sha256 from inside the container.
func logWheelHashInContainer(tb testing.TB, containerID, path string) {
	out, err := pythonExec(containerID, nil, "python3", "-c",
		`import hashlib, sys; print(hashlib.sha256(open(sys.argv[1], "rb").read()).hexdigest())`, path)
	if err != nil {
		tb.Logf("python: hashing %s: %v\n%s", path, err, out)
		return
	}
	tb.Logf("python: wheel %s sha256 %s", path, strings.TrimSpace(out))
}

// logWheelHash logs the wheel's sha256 on the host.
func logWheelHash(tb testing.TB, path string) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("reading the wheel %s: %w", path, err)
	}
	sum := sha256.Sum256(data)
	tb.Logf("python: wheel %s sha256 %s", path, hex.EncodeToString(sum[:]))
	return nil
}

// findHostPython returns python3 when it is 3.11 or later.
func findHostPython() (string, error) {
	path, err := exec.LookPath("python3")
	if err != nil {
		return "", fmt.Errorf("the host mode needs Python 3.11 or later as python3 on the search path: %w", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	out, err := exec.CommandContext(ctx, path, "-c", "import sys; raise SystemExit(0 if sys.version_info >= (3, 11) else 1)").CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("the host mode needs Python 3.11 or later as python3 on the search path; %s is not: %w\n%s", path, err, out)
	}
	return path, nil
}

// runHostPython runs one command of the host-mode build with pip offline
// settings, returning its combined output.
func runHostPython(timeout time.Duration, python string, args ...string) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, python, args...)
	cmd.Env = append(os.Environ(), pipEnv...)
	out, err := cmd.CombinedOutput()
	return string(out), err
}

// findWheel returns the one peers_sdk wheel in dir.
func findWheel(dir string) (string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return "", fmt.Errorf("listing %s: %w", dir, err)
	}
	for _, entry := range entries {
		name := entry.Name()
		if strings.HasPrefix(name, "peers_sdk-") && strings.HasSuffix(name, ".whl") {
			return filepath.Join(dir, name), nil
		}
	}
	return "", fmt.Errorf("the wheel build wrote no peers_sdk-*.whl in %s", dir)
}

// copyFile copies one file, creating its parent directory.
func copyFile(src, dst string) error {
	data, err := os.ReadFile(src)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		return err
	}
	return os.WriteFile(dst, data, 0o644)
}

// TestConformancePythonBuildFailure checks the language entry's failure path:
// with a planted error in the sources, the Python program directory comes back
// with the build's output, and the Go entry still builds.
func TestConformancePythonBuildFailure(t *testing.T) {
	if run.mode != modeContainer {
		t.Skip("the Python build's failure path is shown in the container mode, whose build needs no network")
	}
	if findLanguage(run.languages, "python") == nil {
		t.Skip("CONFORMANCE_LANGUAGES does not include python, so this check is skipped")
	}
	if wheel := os.Getenv("CONFORMANCE_PYTHON_WHEEL"); wheel != "" {
		t.Skipf("CONFORMANCE_PYTHON_WHEEL=%q installs a prebuilt wheel, so the broken sources are never built; unset it to exercise the build's failure path", wheel)
	}
	root, err := moduleRoot()
	if err != nil {
		t.Fatalf("locating the module root: %v", err)
	}
	source := t.TempDir()
	if err := stagePythonSources(filepath.Join(root, "sdk/python"), source); err != nil {
		t.Fatalf("staging the Python SDK's sources: %v", err)
	}
	initPath := filepath.Join(source, "src", "peers", "__init__.py")
	data, err := os.ReadFile(initPath)
	if err != nil {
		t.Fatalf("reading %s: %v", initPath, err)
	}
	if err := os.WriteFile(initPath, append(data, "\ndef planted(:\n"...), 0o644); err != nil {
		t.Fatalf("planting an error in the Python SDK's sources: %v", err)
	}
	original := pythonSourceDir
	pythonSourceDir = func() (string, error) { return source, nil }
	t.Cleanup(func() { pythonSourceDir = original })

	broken := &language{
		name:          pythonLanguage.name,
		driverCommand: pythonLanguage.driverCommand,
		driverArgs:    pythonLanguage.driverArgs,
		pathEntries:   pythonLanguage.pathEntries,
		build:         pythonLanguage.build,
	}
	_, err = broken.programDir(t, run.mode)
	if err == nil {
		t.Fatal("the Python build against broken sources succeeded, want an error carrying the build output")
	}
	if !strings.Contains(err.Error(), "SyntaxError") {
		t.Errorf("the Python build's error = %q, want the build output with its SyntaxError", err)
	}
	t.Logf("the Python build failed with its output:\n%s", err)
	goLang := findLanguage(registeredLanguages, "go")
	if goLang == nil {
		t.Fatal("the Go language is not registered")
	}
	if _, err := goLang.programDir(t, run.mode); err != nil {
		t.Fatalf("the Go entry's program directory failed while the Python entry failed: %v", err)
	}
}
