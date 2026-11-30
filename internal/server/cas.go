package server

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"syscall"
)

var errMissingBlob = errors.New("CAS object unavailable")

func (a *actor) blobPath(id string) string {
	return filepath.Join(a.dir, "blobs", id[len("sha256:"):])
}

func (a *actor) has(id string, size int64) (bool, error) {
	if id == emptyID {
		return true, nil
	}
	info, err := os.Lstat(a.blobPath(id))
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if !info.Mode().IsRegular() {
		return false, errors.New("invalid CAS file type")
	}
	if info.Size() == size {
		return true, nil
	}
	err = a.copyVerified(io.Discard, id, size)
	if errors.Is(err, errMissingBlob) {
		return false, nil
	}
	return err == nil, err
}

func (a *actor) openBlob(id string) (io.ReadCloser, error) {
	if id == emptyID {
		return io.NopCloser(strings.NewReader("")), nil
	}
	in, err := os.OpenFile(a.blobPath(id), os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, errMissingBlob
	}
	if err != nil {
		return nil, err
	}
	info, err := in.Stat()
	if err != nil {
		in.Close()
		return nil, err
	}
	if !info.Mode().IsRegular() {
		in.Close()
		return nil, errors.New("invalid CAS file type")
	}
	return in, nil
}

func (a *actor) copyVerified(dst io.Writer, id string, size int64) error {
	in, err := a.openBlob(id)
	if err != nil {
		return err
	}
	defer in.Close()
	h := sha256.New()
	n, err := io.Copy(io.MultiWriter(dst, h), in)
	if err != nil {
		return err
	}
	if "sha256:"+hex.EncodeToString(h.Sum(nil)) != id {
		if err := os.Remove(a.blobPath(id)); err != nil {
			return err
		}
		return errMissingBlob
	}
	if n != size {
		return problem(400, "size_mismatch")
	}
	return nil
}

func (a *actor) checkLease(uuid string) error {
	d, err := a.lookup(uuid)
	if err != nil {
		return err
	}
	return a.active(d)
}

func (a *actor) put(uuid string, m *manifest, id string, body io.Reader) error {
	size, ok := m.sizes[id]
	if !ok || id == emptyID {
		a.mu.Lock()
		defer a.mu.Unlock()
		if err := a.checkLease(uuid); err != nil {
			return err
		}
		return problem(409, "unexpected_blob")
	}
	f, err := os.CreateTemp(a.server.stage, "upload-")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	hash := sha256.New()
	n, err := io.Copy(io.MultiWriter(f, hash), body)
	closeErr := f.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if err := a.checkLease(uuid); err != nil {
		return err
	}
	if n != size {
		return problem(409, "size_mismatch")
	}
	if "sha256:"+hex.EncodeToString(hash.Sum(nil)) != id {
		return problem(409, "digest_mismatch")
	}
	target := a.blobPath(id)
	if err := os.Link(f.Name(), target); !errors.Is(err, fs.ErrExist) {
		return err
	}
	err = a.copyVerified(io.Discard, id, size)
	if err != nil && !errors.Is(err, errMissingBlob) {
		return err
	}
	if leaseErr := a.checkLease(uuid); leaseErr != nil {
		return leaseErr
	}
	if err != nil {
		return os.Rename(f.Name(), target)
	}
	return nil
}
