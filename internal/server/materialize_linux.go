package server

import (
	"errors"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"strings"
	"syscall"
)

const dirFlags = syscall.O_RDONLY | syscall.O_DIRECTORY | syscall.O_NOFOLLOW | syscall.O_CLOEXEC

func openDirs(root *os.File, rel string) (*os.File, error) {
	fd, err := syscall.Openat(int(root.Fd()), ".", dirFlags, 0)
	if err != nil {
		return nil, err
	}
	if rel != "." {
		for name := range strings.SplitSeq(rel, "/") {
			err := syscall.Mkdirat(fd, name, 0755)
			if err != nil && err != syscall.EEXIST {
				syscall.Close(fd)
				return nil, err
			}
			next, err := syscall.Openat(fd, name, dirFlags, 0)
			syscall.Close(fd)
			if err != nil {
				return nil, err
			}
			fd = next
		}
	}
	return os.NewFile(uintptr(fd), rel), nil
}

func (a *actor) writeEntry(root *os.File, e entry) error {
	if e.Type == "dir" {
		dir, err := openDirs(root, e.Path)
		if err != nil {
			return err
		}
		return dir.Close()
	}
	dir, err := openDirs(root, path.Dir(e.Path))
	if err != nil {
		return err
	}
	fd, err := syscall.Openat(int(dir.Fd()), path.Base(e.Path),
		syscall.O_WRONLY|syscall.O_CREAT|syscall.O_EXCL|syscall.O_NOFOLLOW|syscall.O_CLOEXEC, 0600)
	dir.Close()
	if err != nil {
		return err
	}
	out := os.NewFile(uintptr(fd), e.Path)
	err = a.copyVerified(out, e.ID, *e.Size)
	if err == nil {
		mode := fs.FileMode(0644)
		if e.Exec {
			mode = 0755
		}
		err = out.Chmod(mode)
	}
	closeErr := out.Close()
	if err != nil {
		return err
	}
	return closeErr
}

func (a *actor) build(d *delivery, m *manifest) error {
	stage, err := os.MkdirTemp(a.server.stage, "build-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(stage)
	root, err := os.OpenFile(stage, dirFlags, 0)
	if err != nil {
		return err
	}
	defer root.Close()
	for _, e := range m.Entries {
		if err := a.writeEntry(root, e); err != nil {
			if errors.Is(err, errMissingBlob) {
				set, err := a.missing(m)
				if err != nil {
					return err
				}
				return missingError(set)
			}
			return err
		}
	}
	return os.Rename(stage, filepath.Join(a.server.envs, d.Result.EnvID))
}
