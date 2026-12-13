//go:build conformance

package conformance

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/test/conformance/lineproto"
	"github.com/wangzw/peers/test/realagent/driver"
)

// The TypeScript entry's fixed paths. The image unpacks Node.js 22 and 24
// under /opt, and the build container's source copy and program directory sit
// under the program root, which the image gives the conformance account. A
// scenario container receives the program directory at containerTypeScriptProgram.
const (
	containerTypeScriptSource   = programRoot + "/typescript-src"
	containerTypeScriptProgram  = programRoot + "/typescript"
	containerTypeScriptTarballs = programRoot + "/tarballs"
	containerNode22             = "/opt/node22"
	containerNode24             = "/opt/node24"
)

// typeScriptProgramManifest is the package.json the suite writes into the
// program directory before it installs the SDK's tarball there. The private
// package and the module type let the compiled driver run as an ES module.
const typeScriptProgramManifest = `{
  "name": "conformance-typescript",
  "version": "0.0.0",
  "private": true,
  "type": "module"
}
`

// typeScriptSourceDir returns the TypeScript SDK source directory the entry
// packages. The build functions take the source as an argument, so a check can
// hand them a copy holding a planted error.
var typeScriptSourceDir = func() (string, error) {
	root, err := moduleRoot()
	if err != nil {
		return "", err
	}
	return filepath.Join(root, "sdk/typescript"), nil
}

// typeScriptLanguage is the suite's TypeScript entry: the node of the
// selection's runtime line running driver.js from the program directory, with
// that line's bin directory on the search path.
var typeScriptLanguage = &language{
	name:          "typescript",
	driverCommand: "node",
	driverOnPath:  true,
	driverArgs:    []string{programPlaceholder + "/driver.js"},
	lines:         typeScriptLines,
	build:         buildTypeScript,
}

// typeScriptLines returns the entry's runtime lines: the image's Node.js
// release lines in the container mode, and the host's node in the host mode,
// where a missing node fails with the command's output.
func typeScriptLines(mode string) ([]runtimeLine, error) {
	if mode == modeHost {
		line, err := hostNodeLine()
		if err != nil {
			return nil, err
		}
		return []runtimeLine{line}, nil
	}
	return []runtimeLine{
		{name: "node22", pathEntries: []string{containerNode22 + "/bin"}},
		{name: "node24", pathEntries: []string{containerNode24 + "/bin"}},
	}, nil
}

// buildTypeScript produces the TypeScript program directory in the run's mode
// from the SDK's sources.
func buildTypeScript(tb testing.TB, b buildRequest) (string, error) {
	source, err := typeScriptSourceDir()
	if err != nil {
		return "", err
	}
	if b.mode == modeHost {
		return buildTypeScriptHost(tb, source)
	}
	return buildTypeScriptContainer(tb, source)
}

// checkPrebuiltTarball refuses a CONFORMANCE_TYPESCRIPT_TARBALL value that is
// not an absolute path to a wangzw85-peers npm tarball, before any scenario runs.
func checkPrebuiltTarball(value string) error {
	if value == "" {
		return nil
	}
	if !filepath.IsAbs(value) {
		return fmt.Errorf("CONFORMANCE_TYPESCRIPT_TARBALL=%q is not an absolute path", value)
	}
	info, err := os.Stat(value)
	if err != nil {
		return fmt.Errorf("CONFORMANCE_TYPESCRIPT_TARBALL=%q: %w", value, err)
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("CONFORMANCE_TYPESCRIPT_TARBALL=%q is not a regular file", value)
	}
	name := filepath.Base(value)
	if !strings.HasPrefix(name, "wangzw85-peers-") || !strings.HasSuffix(name, ".tgz") {
		return fmt.Errorf("CONFORMANCE_TYPESCRIPT_TARBALL=%q is not a wangzw85-peers-*.tgz file", value)
	}
	return nil
}

// prebuiltTypeScriptTarball returns the CONFORMANCE_TYPESCRIPT_TARBALL path,
// empty when it is unset, after checking that its archive holds no test hook.
func prebuiltTypeScriptTarball() (string, error) {
	value := os.Getenv("CONFORMANCE_TYPESCRIPT_TARBALL")
	if value == "" {
		return "", nil
	}
	data, err := os.ReadFile(value)
	if err != nil {
		return "", fmt.Errorf("reading CONFORMANCE_TYPESCRIPT_TARBALL=%q: %w", value, err)
	}
	if err := checkTypeScriptTarball(filepath.Base(value), data); err != nil {
		return "", err
	}
	return value, nil
}

// buildTypeScriptContainer builds the addon once and the npm tarball in a
// build container started from the run's image, with no network, installs the
// tarball into a program directory there, compiles the driver against the
// installed declarations, and copies the program directory out. With
// CONFORMANCE_TYPESCRIPT_TARBALL set it installs that tarball instead of
// building and packing one.
func buildTypeScriptContainer(tb testing.TB, source string) (string, error) {
	prebuilt, err := prebuiltTypeScriptTarball()
	if err != nil {
		return "", err
	}
	image := conformanceImage(tb)
	dir, err := newRunDir("conformance-typescript-")
	if err != nil {
		return "", err
	}
	containerID, err := startTypeScriptBuildContainer(tb, image)
	if err != nil {
		return "", err
	}
	tb.Cleanup(func() { removeTypeScriptBuildContainer(tb, containerID) })

	stage, err := newRunDir("conformance-typescript-src-")
	if err != nil {
		return "", err
	}
	if err := stageTypeScriptSources(source, stage); err != nil {
		return "", err
	}
	if out, err := typeScriptExec(containerID, "", nil, "mkdir", "-p", containerTypeScriptSource); err != nil {
		return "", fmt.Errorf("creating the TypeScript source directory: %w\n%s", err, out)
	}
	if out, err := exec.Command("docker", "cp", stage+"/.", containerID+":"+containerTypeScriptSource).CombinedOutput(); err != nil {
		return "", fmt.Errorf("copying the TypeScript SDK's sources into the build container: %w\n%s", err, out)
	}

	env := []string{"PATH=" + containerNode22 + "/bin:/usr/local/bin:/usr/bin:/bin"}
	tb.Logf("typescript: npm ci --offline --ignore-scripts")
	if out, err := typeScriptExec(containerID, containerTypeScriptSource, env, "npm", "ci", "--offline", "--ignore-scripts"); err != nil {
		return "", fmt.Errorf("npm ci of the TypeScript SDK: %w\n%s", err, out)
	}
	var tarball string
	if prebuilt == "" {
		tb.Logf("typescript: npm run build:addon with npm_config_nodedir=%s", containerNode22)
		addonEnv := append(append([]string(nil), env...), "npm_config_nodedir="+containerNode22)
		if out, err := typeScriptExec(containerID, containerTypeScriptSource, addonEnv, "npm", "run", "build:addon"); err != nil {
			return "", fmt.Errorf("building the TypeScript SDK's addon: %w\n%s", err, out)
		}
		tb.Logf("typescript: npm pack")
		if out, err := typeScriptExec(containerID, containerTypeScriptSource, env, "npm", "pack"); err != nil {
			return "", fmt.Errorf("packing the TypeScript SDK: %w\n%s", err, out)
		}
		tarball, err = findTypeScriptTarballInContainer(containerID)
		if err != nil {
			return "", err
		}
		outTarball := filepath.Join(dir, filepath.Base(tarball))
		if out, err := exec.Command("docker", "cp", containerID+":"+tarball, outTarball).CombinedOutput(); err != nil {
			return "", fmt.Errorf("copying the TypeScript tarball out: %w\n%s", err, out)
		}
		data, err := os.ReadFile(outTarball)
		if err != nil {
			return "", fmt.Errorf("reading the TypeScript tarball: %w", err)
		}
		if err := checkTypeScriptTarball(filepath.Base(outTarball), data); err != nil {
			return "", err
		}
	} else {
		if out, err := typeScriptExec(containerID, "", nil, "mkdir", "-p", containerTypeScriptTarballs); err != nil {
			return "", fmt.Errorf("creating the TypeScript tarball directory: %w\n%s", err, out)
		}
		tarball = containerTypeScriptTarballs + "/" + filepath.Base(prebuilt)
		if out, err := exec.Command("docker", "cp", prebuilt, containerID+":"+tarball).CombinedOutput(); err != nil {
			return "", fmt.Errorf("copying the prebuilt TypeScript tarball into the build container: %w\n%s", err, out)
		}
	}

	if out, err := typeScriptExec(containerID, "", nil, "mkdir", "-p", containerTypeScriptProgram); err != nil {
		return "", fmt.Errorf("creating the TypeScript program directory: %w\n%s", err, out)
	}
	if err := writeFileInContainer(containerID, containerTypeScriptProgram+"/package.json", []byte(typeScriptProgramManifest)); err != nil {
		return "", err
	}
	// The program directory's node_modules starts from the build copy's, so
	// npm resolves the tarball's dependency versions offline; the install then
	// prunes it to the tarball's runtime dependencies.
	if out, err := typeScriptExec(containerID, "", nil, "cp", "-a", containerTypeScriptSource+"/node_modules", containerTypeScriptProgram+"/node_modules"); err != nil {
		return "", fmt.Errorf("seeding the TypeScript program directory's node_modules: %w\n%s", err, out)
	}
	tb.Logf("typescript: npm install --offline %s", tarball)
	if out, err := typeScriptExec(containerID, containerTypeScriptProgram, env, "npm", "install", "--offline", tarball); err != nil {
		return "", fmt.Errorf("installing the TypeScript SDK's tarball into the program directory: %w\n%s", err, out)
	}
	if out, err := typeScriptExec(containerID, "", nil, "test", "!", "-e", containerTypeScriptProgram+"/node_modules/typescript"); err != nil {
		return "", fmt.Errorf("the offline install left node_modules/typescript in the program directory, so the prefilled development dependencies were not pruned: %w\n%s", err, out)
	}

	root, err := moduleRoot()
	if err != nil {
		return "", err
	}
	driverDir := filepath.Join(root, "test/conformance/drivers/typescript")
	for _, name := range []string{"driver.ts", "tsconfig.json"} {
		if out, err := exec.Command("docker", "cp", filepath.Join(driverDir, name), containerID+":"+containerTypeScriptProgram+"/"+name).CombinedOutput(); err != nil {
			return "", fmt.Errorf("copying %s into the program directory: %w\n%s", name, err, out)
		}
	}
	typeRoots := containerTypeScriptSource + "/node_modules/@types"
	tb.Logf("typescript: tsc -p tsconfig.json --typeRoots %s", typeRoots)
	if out, err := typeScriptExec(containerID, containerTypeScriptProgram, env, containerTypeScriptSource+"/node_modules/.bin/tsc", "-p", "tsconfig.json", "--typeRoots", typeRoots); err != nil {
		return "", fmt.Errorf("compiling the TypeScript driver: %w\n%s", err, out)
	}
	if out, err := exec.Command("docker", "cp", containerID+":"+containerTypeScriptProgram+"/.", dir).CombinedOutput(); err != nil {
		return "", fmt.Errorf("copying the TypeScript program directory out: %w\n%s", err, out)
	}
	if err := checkNoGoBuildInfo("the TypeScript SDK's program directory", dir); err != nil {
		return "", err
	}
	return dir, nil
}

// buildTypeScriptHost runs the container build's steps on the host, offline
// from the npm cache make sdk-deps fills, with the host's node and its own
// headers. A step that needs the network fails the TypeScript scenarios with
// its output. With CONFORMANCE_TYPESCRIPT_TARBALL set it installs that tarball
// instead of building and packing one, and the program directory is scanned
// for Go's build-info magic as in the container mode.
func buildTypeScriptHost(tb testing.TB, source string) (string, error) {
	prebuilt, err := prebuiltTypeScriptTarball()
	if err != nil {
		return "", err
	}
	node, err := exec.LookPath("node")
	if err != nil {
		return "", fmt.Errorf("the host mode needs Node.js as node on the search path: %w", err)
	}
	nodeDir := filepath.Dir(node)
	npm := filepath.Join(nodeDir, "npm")
	if _, err := os.Stat(npm); err != nil {
		return "", fmt.Errorf("the host mode needs npm beside node at %s: %w", npm, err)
	}
	nodedir, err := hostNodePrefix(node)
	if err != nil {
		return "", err
	}
	dir, err := newRunDir("conformance-typescript-")
	if err != nil {
		return "", err
	}
	stage := filepath.Join(dir, "src")
	if err := stageTypeScriptSources(source, stage); err != nil {
		return "", err
	}
	env := []string{"PATH=" + nodeDir + ":" + os.Getenv("PATH")}
	tb.Logf("typescript: %s ci --offline --ignore-scripts", npm)
	if out, err := runHostTypeScript(15*time.Minute, stage, env, npm, "ci", "--offline", "--ignore-scripts"); err != nil {
		return "", fmt.Errorf("npm ci of the TypeScript SDK: %w\n%s", err, out)
	}
	tarball := prebuilt
	if prebuilt == "" {
		tb.Logf("typescript: %s run build:addon with npm_config_nodedir=%s", npm, nodedir)
		addonEnv := append(append([]string(nil), env...), "npm_config_nodedir="+nodedir)
		if out, err := runHostTypeScript(15*time.Minute, stage, addonEnv, npm, "run", "build:addon"); err != nil {
			return "", fmt.Errorf("building the TypeScript SDK's addon: %w\n%s", err, out)
		}
		tb.Logf("typescript: %s pack", npm)
		if out, err := runHostTypeScript(10*time.Minute, stage, env, npm, "pack"); err != nil {
			return "", fmt.Errorf("packing the TypeScript SDK: %w\n%s", err, out)
		}
		tarball, err = findTypeScriptTarball(stage)
		if err != nil {
			return "", err
		}
		data, err := os.ReadFile(tarball)
		if err != nil {
			return "", fmt.Errorf("reading the TypeScript tarball: %w", err)
		}
		if err := checkTypeScriptTarball(filepath.Base(tarball), data); err != nil {
			return "", err
		}
	}

	program := filepath.Join(dir, "typescript")
	if err := os.MkdirAll(program, 0o755); err != nil {
		return "", fmt.Errorf("creating the TypeScript program directory: %w", err)
	}
	if err := os.WriteFile(filepath.Join(program, "package.json"), []byte(typeScriptProgramManifest), 0o644); err != nil {
		return "", fmt.Errorf("writing the program directory's package.json: %w", err)
	}
	if out, err := exec.Command("cp", "-a", filepath.Join(stage, "node_modules"), filepath.Join(program, "node_modules")).CombinedOutput(); err != nil {
		return "", fmt.Errorf("seeding the TypeScript program directory's node_modules: %w\n%s", err, out)
	}
	tb.Logf("typescript: %s install --offline %s", npm, tarball)
	if out, err := runHostTypeScript(10*time.Minute, program, env, npm, "install", "--offline", tarball); err != nil {
		return "", fmt.Errorf("installing the TypeScript SDK's tarball into the program directory: %w\n%s", err, out)
	}
	if _, err := os.Stat(filepath.Join(program, "node_modules", "typescript")); err == nil {
		return "", fmt.Errorf("the offline install left node_modules/typescript in the program directory, so the prefilled development dependencies were not pruned")
	} else if !errors.Is(err, fs.ErrNotExist) {
		return "", fmt.Errorf("checking the program directory's node_modules/typescript: %w", err)
	}

	root, err := moduleRoot()
	if err != nil {
		return "", err
	}
	driverDir := filepath.Join(root, "test/conformance/drivers/typescript")
	for _, name := range []string{"driver.ts", "tsconfig.json"} {
		if err := copyFile(filepath.Join(driverDir, name), filepath.Join(program, name)); err != nil {
			return "", fmt.Errorf("copying %s into the program directory: %w", name, err)
		}
	}
	typeRoots := filepath.Join(stage, "node_modules", "@types")
	tb.Logf("typescript: tsc -p tsconfig.json --typeRoots %s", typeRoots)
	if out, err := runHostTypeScript(10*time.Minute, program, env, filepath.Join(stage, "node_modules", ".bin", "tsc"), "-p", "tsconfig.json", "--typeRoots", typeRoots); err != nil {
		return "", fmt.Errorf("compiling the TypeScript driver: %w\n%s", err, out)
	}
	if err := checkNoGoBuildInfo("the TypeScript SDK's program directory", program); err != nil {
		return "", err
	}
	return program, nil
}

// hostNodePrefix returns the Node.js installation prefix the addon builds its
// headers against, as the installed node reports it; the SDK's build:addon
// script defaults to the same directory.
func hostNodePrefix(node string) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	out, err := exec.CommandContext(ctx, node, "-p", `require("node:path").resolve(process.execPath,"../../")`).Output()
	if err != nil {
		return "", fmt.Errorf("%s -p ...: %w", node, err)
	}
	prefix := strings.TrimSpace(string(out))
	if prefix == "" || !filepath.IsAbs(prefix) {
		return "", fmt.Errorf("%s reported the prefix %q, want an absolute path", node, prefix)
	}
	return prefix, nil
}

// checkTypeScriptTarball refuses a tarball in which any file holds the test
// hook marker, as it refuses such binaries.
func checkTypeScriptTarball(name string, data []byte) error {
	gz, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		return fmt.Errorf("%s is not a gzip stream: %w", name, err)
	}
	defer func() { _ = gz.Close() }()
	reader := tar.NewReader(gz)
	for {
		header, err := reader.Next()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("%s is not a tar stream: %w", name, err)
		}
		if header.Typeflag != tar.TypeReg {
			continue
		}
		content, err := io.ReadAll(reader)
		if err != nil {
			return fmt.Errorf("reading %s's %s: %w", name, header.Name, err)
		}
		if bytes.Contains(content, []byte("PEERS_TEST_")) {
			return fmt.Errorf("%s holds %s, which contains PEERS_TEST_, so it is not a release package", name, header.Name)
		}
	}
}

// stageTypeScriptSources copies source's regular files into dir, leaving out
// the installed and build directories npm ci recreates.
func stageTypeScriptSources(source, dir string) error {
	return filepath.WalkDir(source, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			if path != source && typeScriptSourceSkipDir(entry.Name()) {
				return filepath.SkipDir
			}
			return nil
		}
		if !entry.Type().IsRegular() {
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

// startTypeScriptBuildContainer starts the build container from image, with no
// network, as the image's ordinary account. Its main process ends when the
// test binary's deadline passes, so a killed run's container removes itself.
func startTypeScriptBuildContainer(tb testing.TB, image string) (string, error) {
	seconds := int64(3600)
	if deadline, ok := deadlineOf(tb); ok {
		seconds = int64(time.Until(deadline).Seconds()) + 60
		if seconds < 60 {
			seconds = 60
		}
	}
	name := "peers-conformance-typescript-build-" + runID() + "-" + strconv.FormatInt(time.Now().UnixNano(), 10)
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
		return "", fmt.Errorf("starting the TypeScript build container: %w\n%s", err, out)
	}
	return strings.TrimSpace(string(out)), nil
}

// removeTypeScriptBuildContainer removes the build container by its recorded
// id.
func removeTypeScriptBuildContainer(tb testing.TB, id string) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	if out, err := exec.CommandContext(ctx, "docker", "rm", "-f", id).CombinedOutput(); err != nil {
		tb.Logf("removing the TypeScript build container %s: %v\n%s", id, err, out)
	}
}

// typeScriptExec runs argv as the image's ordinary account in the build
// container, in work when it is not empty.
func typeScriptExec(containerID, work string, env []string, argv ...string) (string, error) {
	args := []string{"exec", "-u", "conformance"}
	if work != "" {
		args = append(args, "-w", work)
	}
	for _, e := range env {
		args = append(args, "-e", e)
	}
	args = append(args, containerID)
	args = append(args, argv...)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	defer cancel()
	out, err := exec.CommandContext(ctx, "docker", args...).CombinedOutput()
	return string(out), err
}

// writeFileInContainer writes data to path as the image's ordinary account.
func writeFileInContainer(containerID, path string, data []byte) error {
	cmd := exec.Command("docker", "exec", "-i", "-u", "conformance", containerID, "sh", "-c", `cat > "$1"`, "sh", path)
	cmd.Stdin = bytes.NewReader(data)
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("writing %s in the build container: %w: %s", path, err, strings.TrimSpace(string(out)))
	}
	return nil
}

// findTypeScriptTarballInContainer returns the one npm tarball in the build
// container's source copy.
func findTypeScriptTarballInContainer(containerID string) (string, error) {
	out, err := typeScriptExec(containerID, "", nil, "ls", containerTypeScriptSource)
	if err != nil {
		return "", fmt.Errorf("listing the TypeScript SDK's source copy: %w\n%s", err, out)
	}
	for _, name := range nonEmptyLines(out) {
		if strings.HasSuffix(name, ".tgz") {
			return containerTypeScriptSource + "/" + name, nil
		}
	}
	return "", fmt.Errorf("npm pack wrote no .tgz in %s:\n%s", containerTypeScriptSource, out)
}

// findTypeScriptTarball returns the one npm tarball in dir.
func findTypeScriptTarball(dir string) (string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return "", fmt.Errorf("listing %s: %w", dir, err)
	}
	for _, entry := range entries {
		if strings.HasSuffix(entry.Name(), ".tgz") {
			return filepath.Join(dir, entry.Name()), nil
		}
	}
	return "", fmt.Errorf("npm pack wrote no .tgz in %s", dir)
}

// runHostTypeScript runs one command of the host-mode build in work with env
// added to the caller's environment, returning its combined output.
func runHostTypeScript(timeout time.Duration, work string, env []string, argv ...string) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, argv[0], argv[1:]...)
	cmd.Dir = work
	cmd.Env = append(os.Environ(), env...)
	out, err := cmd.CombinedOutput()
	return string(out), err
}

// testTypeScriptEntry checks the TypeScript entry's registration, its
// container-mode runtime lines and the driver command and search path each line
// gives, and in the host mode the host's line, without Docker.
func testTypeScriptEntry(t *testing.T) {
	lang := findLanguage(registeredLanguages, "typescript")
	if lang == nil {
		t.Fatal("the typescript language is not registered")
	}
	if lang.driverCommand != "node" || !lang.driverOnPath {
		t.Errorf("the typescript entry's driver command = %q on path = %v, want node resolved by the search path", lang.driverCommand, lang.driverOnPath)
	}
	if len(lang.driverArgs) != 1 || lang.driverArgs[0] != programPlaceholder+"/driver.js" {
		t.Errorf("the typescript entry's driver arguments = %v, want the program directory's driver.js", lang.driverArgs)
	}
	lines, err := typeScriptLines(modeContainer)
	if err != nil {
		t.Fatalf("typeScriptLines(%q) = %v", modeContainer, err)
	}
	want := []struct{ name, path string }{
		{"node22", containerNode22 + "/bin"},
		{"node24", containerNode24 + "/bin"},
	}
	if len(lines) != len(want) {
		t.Fatalf("the container mode's lines = %v, want node22 and node24", lines)
	}
	for i, w := range want {
		if lines[i].name != w.name || len(lines[i].pathEntries) != 1 || lines[i].pathEntries[0] != w.path {
			t.Errorf("container line %d = %+v, want %s on %s", i, lines[i], w.name, w.path)
		}
		selection := lang.onLine(lines[i])
		if got := driverPath(selection, "/program", "/runtime"); got != w.path+":/runtime" {
			t.Errorf("the %s driver's search path = %q, want %q", w.name, got, w.path+":/runtime")
		}
		if got := languageSubtestName("scenario", selection, lines[i]); got != "scenario/typescript/"+w.name {
			t.Errorf("the %s subtest name = %q, want scenario/typescript/%s", w.name, got, w.name)
		}
	}

	if run.mode == modeHost {
		hostLines, hostErr := typeScriptLines(modeHost)
		if _, err := exec.LookPath("node"); err != nil {
			if hostErr == nil {
				t.Errorf("typeScriptLines(%q) = %v without node on the search path, want the command's error", modeHost, hostLines)
			}
			return
		}
		if hostErr != nil {
			t.Errorf("typeScriptLines(%q) with node on the search path = %v", modeHost, hostErr)
			return
		}
		if len(hostLines) != 1 || !strings.HasPrefix(hostLines[0].name, "node") || len(hostLines[0].pathEntries) != 1 {
			t.Errorf("the host mode's lines = %+v, want one node<major> line with one search path entry", hostLines)
		}
	}

	for _, name := range []string{"node_modules", "dist", "prebuilds", "build", "coverage"} {
		if !typeScriptSourceSkipDir(name) {
			t.Errorf("typeScriptSourceSkipDir(%q) = false, want true", name)
		}
	}
	if typeScriptSourceSkipDir("src") {
		t.Errorf("typeScriptSourceSkipDir(\"src\") = true, want false")
	}
}

// testTypeScriptHostNodeFloor shows the host mode refusing a Node.js below the
// SDK's minimum release line, naming the floor.
func testTypeScriptHostNodeFloor(t *testing.T) {
	fake := filepath.Join(t.TempDir(), "node")
	if err := os.WriteFile(fake, []byte("#!/bin/sh\necho v20.0.0\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	_, err := nodeLineAt(fake)
	if err == nil {
		t.Fatal("nodeLineAt accepted Node.js 20, want the floor's refusal")
	}
	if !strings.Contains(err.Error(), "22 or later") || !strings.Contains(err.Error(), "v20.0.0") {
		t.Errorf("nodeLineAt's error = %q, want it to name the Node.js 22 floor and the version it found", err)
	}
	t.Logf("the host mode refused the old Node.js: %v", err)
}

// testTypeScriptOldHostNode checks that a Node.js below the SDK's floor on the
// caller's search path fails no container-mode check, because the container
// mode never runs the host's node, while the host mode still refuses it. Each
// child run forces its mode, so the result does not depend on how this run was
// started.
func testTypeScriptOldHostNode(t *testing.T) {
	if err := driver.DockerAvailable(); err != nil {
		t.Skipf("the container mode needs Docker: %v", err)
	}
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("locating the test binary: %v", err)
	}
	fake := t.TempDir()
	if err := os.WriteFile(filepath.Join(fake, "node"), []byte("#!/bin/sh\necho v20.0.0\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	run := func(mode, testName string) (string, error) {
		cmd := exec.Command(exe, "-test.run="+testName, "-test.v", "-test.timeout=2m")
		environ := make([]string, 0, len(os.Environ())+2)
		for _, entry := range os.Environ() {
			if strings.HasPrefix(entry, "CONFORMANCE_MODE=") || strings.HasPrefix(entry, "PATH=") {
				continue
			}
			environ = append(environ, entry)
		}
		cmd.Env = append(environ, "CONFORMANCE_MODE="+mode, "PATH="+fake+":"+os.Getenv("PATH"))
		out, err := cmd.CombinedOutput()
		return string(out), err
	}

	for _, name := range []string{
		"TestConformanceRunner/typescript_entry",
		"TestConformanceRunner/runtime_lines/host_node_line",
	} {
		out, err := run(modeContainer, name)
		if err != nil {
			t.Errorf("%s failed in the container mode with Node.js 20 on the search path: %v\n%s", name, err, out)
		}
	}

	out, err := run(modeHost, "TestConformanceRunner/typescript_entry")
	if err == nil {
		t.Fatalf("the typescript entry accepted Node.js 20 in the host mode; output:\n%s", out)
	}
	if !strings.Contains(out, "22 or later") {
		t.Errorf("the host mode's refusal does not name the Node.js 22 floor; output:\n%s", out)
	}
}

// testPrebuiltTarball checks that a CONFORMANCE_TYPESCRIPT_TARBALL value is
// refused before any scenario unless it names an absolute wangzw85-peers tarball,
// with the path in every message.
func testPrebuiltTarball(t *testing.T) {
	if err := checkPrebuiltTarball(""); err != nil {
		t.Errorf("checkPrebuiltTarball(\"\") = %v, want no error", err)
	}
	relative := "wangzw85-peers-0.0.0-dev.tgz"
	err := checkPrebuiltTarball(relative)
	if err == nil {
		t.Error("checkPrebuiltTarball accepted a relative path")
	} else if !strings.Contains(err.Error(), relative) {
		t.Errorf("checkPrebuiltTarball(%q) = %q, want the path in the message", relative, err)
	}
	missing := filepath.Join(t.TempDir(), "wangzw85-peers-0.0.0-dev.tgz")
	err = checkPrebuiltTarball(missing)
	if err == nil {
		t.Error("checkPrebuiltTarball accepted a missing file")
	} else if !strings.Contains(err.Error(), missing) {
		t.Errorf("checkPrebuiltTarball(%q) = %q, want the path in the message", missing, err)
	}
	dir := t.TempDir()
	wrongName := filepath.Join(dir, "peers-0.0.0-dev.tgz")
	if err := os.WriteFile(wrongName, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	err = checkPrebuiltTarball(wrongName)
	if err == nil {
		t.Error("checkPrebuiltTarball accepted a file that is not a wangzw85-peers tarball")
	} else if !strings.Contains(err.Error(), wrongName) {
		t.Errorf("checkPrebuiltTarball(%q) = %q, want the path in the message", wrongName, err)
	}
	tarball := filepath.Join(dir, "wangzw85-peers-0.0.0-dev.tgz")
	if err := os.WriteFile(tarball, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := checkPrebuiltTarball(tarball); err != nil {
		t.Errorf("checkPrebuiltTarball(%q) = %v, want no error", tarball, err)
	}
}

// testTypeScriptTarballCheck checks that a tarball holding a test hook marker
// is refused and a clean one accepted, without Docker.
func testTypeScriptTarballCheck(t *testing.T) {
	clean := typeScriptTarballForTest(t, map[string]string{
		"package/package.json":  `{"name":"@wangzw85/peers"}`,
		"package/dist/index.js": "export const value = 1;\n",
	})
	if err := checkTypeScriptTarball("clean.tgz", clean); err != nil {
		t.Errorf("checkTypeScriptTarball refused a clean tarball: %v", err)
	}
	bad := typeScriptTarballForTest(t, map[string]string{
		"package/dist/index.js": "export const hook = \"PEERS_TEST_SOCKET\";\n",
	})
	err := checkTypeScriptTarball("bad.tgz", bad)
	if err == nil {
		t.Fatal("checkTypeScriptTarball accepted a tarball holding PEERS_TEST_")
	}
	if !strings.Contains(err.Error(), "PEERS_TEST_") || !strings.Contains(err.Error(), "package/dist/index.js") {
		t.Errorf("checkTypeScriptTarball's error = %q, want it to name the marker and the file", err)
	}
}

// typeScriptTarballForTest returns a gzipped tarball holding files, for the
// tarball check's test.
func typeScriptTarballForTest(t *testing.T, files map[string]string) []byte {
	t.Helper()
	var buffer bytes.Buffer
	gz := gzip.NewWriter(&buffer)
	writer := tar.NewWriter(gz)
	for name, content := range files {
		header := &tar.Header{Name: name, Mode: 0o644, Size: int64(len(content)), Typeflag: tar.TypeReg}
		if err := writer.WriteHeader(header); err != nil {
			t.Fatalf("writing %s's header: %v", name, err)
		}
		if _, err := writer.Write([]byte(content)); err != nil {
			t.Fatalf("writing %s: %v", name, err)
		}
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("closing the tarball: %v", err)
	}
	if err := gz.Close(); err != nil {
		t.Fatalf("closing the gzip stream: %v", err)
	}
	return buffer.Bytes()
}

// testTypeScriptNonJSON checks that a driver on a TypeScript runtime line that
// writes a line that is not one JSON object fails its scenario with the
// runner's log. Its entry shares the TypeScript entry's lines but builds
// nothing, so it does not need the SDK's package.
func testTypeScriptNonJSON(t *testing.T) {
	if run.mode != modeContainer {
		t.Skip("the TypeScript driver's non-JSON line is checked in the container mode, whose image carries the Node.js lines")
	}
	if findLanguage(run.languages, "typescript") == nil {
		t.Skip("CONFORMANCE_LANGUAGES does not include typescript, so this check is skipped")
	}
	lang := &language{
		name:  "typescript",
		lines: func(string) ([]runtimeLine, error) { return typeScriptLines(modeContainer) },
		build: func(testing.TB, buildRequest) (string, error) {
			return newRunDir("conformance-typescript-nonjson-")
		},
	}
	forEachLanguageIn(t, []*language{lang}, "non-json", func(t *testing.T, selection *language) {
		s := newScenario(t, selection)
		node := selection.pathEntries[0] + "/node"
		raw := s.StartRawDriver([]string{node, "-e", `process.stdout.write("not json\n")`}, nil)
		_, err := raw.do(lineproto.Command{Cmd: "state", ID: "1"})
		if err == nil {
			t.Fatalf("a TypeScript driver that wrote a non-JSON line produced no error; it brought:\n%s", raw.log())
		}
		if !strings.Contains(err.Error(), "not one JSON object") {
			t.Errorf("the runner's error = %q, want it to name the non-JSON line", err)
		}
	})
}

// testTypeScriptBuildFailure checks the entry's failure path: with a planted
// error in the sources, the TypeScript build comes back with the compiler's
// output, and the Go entry still builds.
func testTypeScriptBuildFailure(t *testing.T) {
	if run.mode != modeContainer {
		t.Skip("the TypeScript build's failure path is shown in the container mode, whose build needs no network")
	}
	if findLanguage(run.languages, "typescript") == nil {
		t.Skip("CONFORMANCE_LANGUAGES does not include typescript, so this check is skipped")
	}
	if tarball := os.Getenv("CONFORMANCE_TYPESCRIPT_TARBALL"); tarball != "" {
		t.Skipf("CONFORMANCE_TYPESCRIPT_TARBALL=%q installs a prebuilt tarball, so the broken sources are never built; unset it to exercise the build's failure path", tarball)
	}
	root, err := moduleRoot()
	if err != nil {
		t.Fatalf("locating the module root: %v", err)
	}
	source := t.TempDir()
	if err := stageTypeScriptSources(filepath.Join(root, "sdk/typescript"), source); err != nil {
		t.Fatalf("staging the TypeScript SDK's sources: %v", err)
	}
	index := filepath.Join(source, "src", "index.ts")
	data, err := os.ReadFile(index)
	if err != nil {
		t.Fatalf("reading %s: %v", index, err)
	}
	if err := os.WriteFile(index, append(data, "\nexport const planted(:\n"...), 0o644); err != nil {
		t.Fatalf("planting an error in the TypeScript SDK's sources: %v", err)
	}
	original := typeScriptSourceDir
	typeScriptSourceDir = func() (string, error) { return source, nil }
	t.Cleanup(func() { typeScriptSourceDir = original })

	// The fresh value shares no state with the registered entry, so its
	// programDir runs the build once against the planted sources.
	broken := &language{
		name:          typeScriptLanguage.name,
		driverCommand: typeScriptLanguage.driverCommand,
		driverOnPath:  typeScriptLanguage.driverOnPath,
		driverArgs:    typeScriptLanguage.driverArgs,
		lines:         typeScriptLanguage.lines,
		build:         typeScriptLanguage.build,
	}
	_, err = broken.programDir(t, run.mode)
	if err == nil {
		t.Fatal("the TypeScript build against broken sources succeeded, want an error carrying the build output")
	}
	if !strings.Contains(err.Error(), "error TS") {
		t.Errorf("the TypeScript build's error = %q, want the compiler's output", err)
	}
	t.Logf("the TypeScript build failed with its output:\n%s", err)
	goLang := findLanguage(registeredLanguages, "go")
	if goLang == nil {
		t.Fatal("the Go language is not registered")
	}
	if _, err := goLang.programDir(t, run.mode); err != nil {
		t.Fatalf("the Go entry's program directory failed while the TypeScript entry failed: %v", err)
	}
}

// testTypeScriptTarballRefused checks that a tarball holding a test hook
// marker fails the TypeScript build.
func testTypeScriptTarballRefused(t *testing.T) {
	if run.mode != modeContainer {
		t.Skip("the TypeScript build is checked in the container mode, whose build needs no network")
	}
	if findLanguage(run.languages, "typescript") == nil {
		t.Skip("CONFORMANCE_LANGUAGES does not include typescript, so this check is skipped")
	}
	if tarball := os.Getenv("CONFORMANCE_TYPESCRIPT_TARBALL"); tarball != "" {
		t.Skipf("CONFORMANCE_TYPESCRIPT_TARBALL=%q installs a prebuilt tarball, so the planted source is never packed; unset it to exercise the packing check", tarball)
	}
	root, err := moduleRoot()
	if err != nil {
		t.Fatalf("locating the module root: %v", err)
	}
	source := t.TempDir()
	if err := stageTypeScriptSources(filepath.Join(root, "sdk/typescript"), source); err != nil {
		t.Fatalf("staging the TypeScript SDK's sources: %v", err)
	}
	license := filepath.Join(source, "LICENSE")
	data, err := os.ReadFile(license)
	if err != nil {
		t.Fatalf("reading %s: %v", license, err)
	}
	if err := os.WriteFile(license, append(data, "\nPEERS_TEST_HOOK\n"...), 0o644); err != nil {
		t.Fatalf("planting the test hook in the TypeScript SDK's sources: %v", err)
	}
	_, err = buildTypeScriptContainer(t, source)
	if err == nil {
		t.Fatal("the TypeScript build accepted a tarball holding PEERS_TEST_")
	}
	if !strings.Contains(err.Error(), "PEERS_TEST_") || !strings.Contains(err.Error(), "LICENSE") {
		t.Errorf("the TypeScript build's error = %q, want it to name the marker and the tarball file", err)
	}
	t.Logf("the TypeScript build refused the tarball:\n%s", err)
}

// testTypeScriptPrebuiltTarballRefused checks that a
// CONFORMANCE_TYPESCRIPT_TARBALL holding a test hook marker fails the
// TypeScript build before it starts one.
func testTypeScriptPrebuiltTarballRefused(t *testing.T) {
	if run.mode != modeContainer {
		t.Skip("the TypeScript build is checked in the container mode, whose build needs no network")
	}
	if findLanguage(run.languages, "typescript") == nil {
		t.Skip("CONFORMANCE_LANGUAGES does not include typescript, so this check is skipped")
	}
	tarball := filepath.Join(t.TempDir(), "wangzw85-peers-1.2.3.tgz")
	data := typeScriptTarballForTest(t, map[string]string{
		"package/dist/index.js": "export const hook = \"PEERS_TEST_SOCKET\";\n",
	})
	if err := os.WriteFile(tarball, data, 0o644); err != nil {
		t.Fatalf("writing the prebuilt tarball: %v", err)
	}
	t.Setenv("CONFORMANCE_TYPESCRIPT_TARBALL", tarball)
	_, err := buildTypeScriptContainer(t, t.TempDir())
	if err == nil {
		t.Fatal("the TypeScript build accepted a prebuilt tarball holding PEERS_TEST_")
	}
	if !strings.Contains(err.Error(), "PEERS_TEST_") || !strings.Contains(err.Error(), filepath.Base(tarball)) {
		t.Errorf("the TypeScript build's error = %q, want it to name the marker and the tarball", err)
	}
}
