package manifest

import (
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
)

func validatePath(name string, directory bool) error {
	drive := len(name) >= 2 && name[1] == ':' &&
		(('A' <= name[0] && name[0] <= 'Z') || ('a' <= name[0] && name[0] <= 'z'))
	if !fs.ValidPath(name) || len(name) > 4096 || (name == "." && !directory) || drive {
		return fmt.Errorf("invalid_path: %q", name)
	}
	for _, r := range name {
		if r < 32 || r == 127 || r == '\\' || r == '\u2028' || r == '\u2029' {
			return fmt.Errorf("invalid_path: forbidden character in %q", name)
		}
	}
	for segment := range strings.SplitSeq(name, "/") {
		if len(segment) > 255 {
			return fmt.Errorf("invalid_path: segment too long in %q", name)
		}
	}
	return nil
}

type location struct {
	path string
	info fs.FileInfo
}

func locate(path string) (location, error) {
	info, err := os.Lstat(path)
	return location{path, info}, err
}

func (root location) resolve(logical string) (location, error) {
	current := root
	if logical == "." {
		return current, nil
	}
	ancestors := map[string]bool{root.path: true}
	hops := 0
	for segment := range strings.SplitSeq(logical, "/") {
		next, err := root.step(current, segment, &hops)
		if err != nil {
			return location{}, fmt.Errorf("%s: %w", logical, err)
		}
		if ancestors[next.path] {
			return location{}, fmt.Errorf("directory cycle at %q", logical)
		}
		ancestors[next.path] = true
		current = next
	}
	return current, nil
}

func (root location) step(parent location, part string, hops *int) (location, error) {
	if !parent.info.IsDir() {
		return location{}, fmt.Errorf("%s is not a directory", parent.path)
	}
	switch part {
	case "", ".":
		return parent, nil
	case "..":
		if parent.path == root.path {
			return location{}, fmt.Errorf("symlink leaves input root")
		}
		return locate(filepath.Dir(parent.path))
	}
	next, err := locate(filepath.Join(parent.path, part))
	if err != nil || next.info.Mode()&fs.ModeSymlink == 0 {
		return next, err
	}
	*hops++
	if *hops > 40 {
		return location{}, fmt.Errorf("too many symlinks at %q", next.path)
	}
	target, err := os.Readlink(next.path)
	if err != nil {
		return location{}, err
	}
	if filepath.IsAbs(target) {
		if target == root.path {
			return root, nil
		}
		prefix := strings.TrimSuffix(root.path, string(os.PathSeparator)) + string(os.PathSeparator)
		var inside bool
		target, inside = strings.CutPrefix(target, prefix)
		if !inside {
			return location{}, fmt.Errorf("symlink %s leaves input root", next.path)
		}
		parent = root
	}
	for component := range strings.SplitSeq(filepath.ToSlash(target), "/") {
		parent, err = root.step(parent, component, hops)
		if err != nil {
			return location{}, err
		}
	}
	return parent, nil
}
