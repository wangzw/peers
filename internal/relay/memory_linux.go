//go:build linux

package relay

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

// memoryRoot is the directory every file the Linux reading opens lies under;
// tests replace it and production keeps "/".
var memoryRoot = "/"

// memoryMount is one line of /proc/self/mountinfo.
type memoryMount struct {
	root   string
	point  string
	fstype string
	opts   string
	super  string
}

// platformMemory reads the memory available to the relay on Linux: a cgroup
// limit from v2 or v1, otherwise the system's MemTotal.
func platformMemory() (int64, string, error) {
	if limit, ok, err := cgroupV2Limit(); err != nil {
		return 0, "", err
	} else if ok {
		return limit, "cgroup", nil
	}
	if limit, ok, err := cgroupV1Limit(); err != nil {
		return 0, "", err
	} else if ok {
		return limit, "cgroup", nil
	}
	total, err := memTotal()
	if err != nil {
		return 0, "", err
	}
	return total, "system", nil
}

// memoryPath maps an absolute system path under the root the reading uses.
func memoryPath(path string) string {
	return filepath.Join(memoryRoot, path)
}

// readSelfCgroup returns the cgroup path of the line whose controller list
// match accepts.
func readSelfCgroup(match func(controllers string) bool) (string, bool, error) {
	path := memoryPath("/proc/self/cgroup")
	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return "", false, nil
		}
		return "", false, fmt.Errorf("cannot read %s: %w", path, err)
	}
	for _, line := range strings.Split(string(data), "\n") {
		parts := strings.SplitN(strings.TrimSpace(line), ":", 3)
		if len(parts) != 3 {
			continue
		}
		if match(parts[1]) {
			return parts[2], true, nil
		}
	}
	return "", false, nil
}

// readMemoryMounts parses the cgroup mounts of /proc/self/mountinfo.
func readMemoryMounts() ([]memoryMount, error) {
	path := memoryPath("/proc/self/mountinfo")
	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil, nil
		}
		return nil, fmt.Errorf("cannot read %s: %w", path, err)
	}
	var mounts []memoryMount
	for _, line := range strings.Split(string(data), "\n") {
		left, right, ok := strings.Cut(line, " - ")
		if !ok {
			continue
		}
		leftFields := strings.Fields(left)
		rightFields := strings.Fields(right)
		if len(leftFields) < 6 || len(rightFields) < 3 {
			continue
		}
		mounts = append(mounts, memoryMount{
			root:   leftFields[3],
			point:  leftFields[4],
			opts:   leftFields[5],
			fstype: rightFields[0],
			super:  rightFields[2],
		})
	}
	return mounts, nil
}

// resolveCgroup returns the on-disk directory of cgroupPath under mount.
func resolveCgroup(mount memoryMount, cgroupPath string) (string, bool) {
	cgroupPath = filepath.Clean("/" + cgroupPath)
	root := filepath.Clean(mount.root)
	if root != "/" {
		switch {
		case cgroupPath == root:
			cgroupPath = "/"
		case strings.HasPrefix(cgroupPath, root+"/"):
			cgroupPath = strings.TrimPrefix(cgroupPath, root)
		default:
			return "", false
		}
	}
	return filepath.Join(memoryPath(mount.point), cgroupPath), true
}

// cgroupV2Limit returns the smallest memory.max between the cgroup and its
// ancestors up to the mount point.
func cgroupV2Limit() (int64, bool, error) {
	cgroupPath, ok, err := readSelfCgroup(func(controllers string) bool {
		return controllers == ""
	})
	if err != nil || !ok {
		return 0, false, err
	}
	mounts, err := readMemoryMounts()
	if err != nil {
		return 0, false, err
	}
	for _, mount := range mounts {
		if mount.fstype != "cgroup2" {
			continue
		}
		dir, ok := resolveCgroup(mount, cgroupPath)
		if !ok {
			continue
		}
		return smallestMemoryMax(dir, memoryPath(mount.point))
	}
	return 0, false, nil
}

// smallestMemoryMax reads memory.max from dir and each ancestor up to stop.
func smallestMemoryMax(dir, stop string) (int64, bool, error) {
	best := int64(-1)
	for _, dir := range ancestorsTo(dir, stop) {
		path := filepath.Join(dir, "memory.max")
		data, err := os.ReadFile(path)
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				continue
			}
			return 0, false, fmt.Errorf("cannot read %s: %w", path, err)
		}
		value, limited, err := parseMemoryMax(strings.TrimSpace(string(data)))
		if err != nil {
			return 0, false, fmt.Errorf("%s: %w", path, err)
		}
		if limited && (best < 0 || value < best) {
			best = value
		}
	}
	if best < 0 {
		return 0, false, nil
	}
	return best, true, nil
}

// ancestorsTo returns dir and its ancestors up to stop, or nil when dir is not
// under stop.
func ancestorsTo(dir, stop string) []string {
	dir = filepath.Clean(dir)
	stop = filepath.Clean(stop)
	var dirs []string
	for cur := dir; ; cur = filepath.Dir(cur) {
		if cur != stop && !strings.HasPrefix(cur, stop+string(filepath.Separator)) {
			return nil
		}
		dirs = append(dirs, cur)
		if cur == stop {
			return dirs
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			return nil
		}
	}
}

// parseMemoryMax parses one memory.max value; max reports no limit.
func parseMemoryMax(value string) (int64, bool, error) {
	if value == "max" {
		return 0, false, nil
	}
	n, err := strconv.ParseInt(value, 10, 64)
	if err != nil || n < 0 {
		return 0, false, errors.New("is not max or a byte count")
	}
	return n, true, nil
}

// cgroupV1Limit returns the memory controller's memory.limit_in_bytes.
func cgroupV1Limit() (int64, bool, error) {
	cgroupPath, ok, err := readSelfCgroup(func(controllers string) bool {
		for _, name := range strings.Split(controllers, ",") {
			if name == "memory" {
				return true
			}
		}
		return false
	})
	if err != nil || !ok {
		return 0, false, err
	}
	mounts, err := readMemoryMounts()
	if err != nil {
		return 0, false, err
	}
	for _, mount := range mounts {
		if mount.fstype != "cgroup" {
			continue
		}
		if !hasOption(mount.opts, "memory") && !hasOption(mount.super, "memory") {
			continue
		}
		dir, ok := resolveCgroup(mount, cgroupPath)
		if !ok {
			continue
		}
		path := filepath.Join(dir, "memory.limit_in_bytes")
		data, err := os.ReadFile(path)
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				return 0, false, nil
			}
			return 0, false, fmt.Errorf("cannot read %s: %w", path, err)
		}
		value, err := strconv.ParseInt(strings.TrimSpace(string(data)), 10, 64)
		if err != nil || value < 0 {
			return 0, false, fmt.Errorf("%s is not a byte count", path)
		}
		if value >= 1<<62 {
			return 0, false, nil
		}
		return value, true, nil
	}
	return 0, false, nil
}

// hasOption reports whether a comma-separated option list holds name.
func hasOption(list, name string) bool {
	for _, option := range strings.Split(list, ",") {
		if option == name {
			return true
		}
	}
	return false
}

// memTotal returns MemTotal of /proc/meminfo in bytes.
func memTotal() (int64, error) {
	path := memoryPath("/proc/meminfo")
	data, err := os.ReadFile(path)
	if err != nil {
		return 0, fmt.Errorf("cannot read %s: %w", path, err)
	}
	for _, line := range strings.Split(string(data), "\n") {
		if !strings.HasPrefix(line, "MemTotal:") {
			continue
		}
		fields := strings.Fields(strings.TrimPrefix(line, "MemTotal:"))
		if len(fields) == 0 {
			break
		}
		kilobytes, err := strconv.ParseInt(fields[0], 10, 64)
		if err != nil || kilobytes < 0 {
			break
		}
		return kilobytes * 1024, nil
	}
	return 0, fmt.Errorf("%s has no MemTotal in kB", path)
}
