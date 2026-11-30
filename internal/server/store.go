package server

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"
)

type capabilities struct {
	HashAlgs         []string `json:"hash_algs"`
	ContentEncodings []string `json:"content_encodings"`
	LeaseSeconds     int64    `json:"lease_seconds"`
	MaxManifestBytes int64    `json:"max_manifest_bytes"`
	MaxEntries       int      `json:"max_entries"`
	MaxBlobBytes     int64    `json:"max_blob_bytes"`
	MaxBatchBytes    int64    `json:"max_batch_bytes"`
}

var defaults = capabilities{
	HashAlgs: []string{"sha256"}, ContentEncodings: []string{"identity"}, LeaseSeconds: 3600,
	MaxManifestBytes: 16 << 20, MaxEntries: 100_000, MaxBlobBytes: 1 << 30, MaxBatchBytes: 4 << 20,
}

type Server struct {
	mux    *http.ServeMux
	actors map[[32]byte]*actor
	lock   *os.File
	stage  string
	envs   string
	limits capabilities
	now    func() time.Time
}

type actor struct {
	server *Server
	dir    string
	mu     sync.Mutex
	latest *delivery
	last   *manifest
}

type publication struct {
	EnvID string `json:"env_id"`
	Files int    `json:"files"`
	Bytes int64  `json:"bytes"`
}

type delivery struct {
	uuid       string
	ManifestID string      `json:"manifest_id"`
	Expires    time.Time   `json:"expires"`
	Result     publication `json:"result"`
}

type missingSet struct {
	ManifestID string   `json:"manifest_id"`
	Lease      int64    `json:"lease_seconds"`
	Missing    []string `json:"missing"`
	Bytes      int64    `json:"missing_bytes"`
	EnvID      string   `json:"env_id,omitempty"`
}

func Open(root string, tokens map[string]string) (*Server, error) {
	if root == "" || len(tokens) == 0 {
		return nil, errors.New("a data directory and at least one user token are required")
	}
	s := &Server{mux: http.NewServeMux(), limits: defaults, now: time.Now, actors: make(map[[32]byte]*actor),
		stage: filepath.Join(root, "staging"), envs: filepath.Join(root, "environments")}
	for user, token := range tokens {
		key := sha256.Sum256([]byte(token))
		if user == "" || token == "" || strings.ContainsAny(token, " \r\n\t") || s.actors[key] != nil {
			return nil, errors.New("user names and tokens must be nonempty, with distinct whitespace-free tokens")
		}
		scope := fmt.Sprintf("%x", sha256.Sum256([]byte(user)))
		s.actors[key] = &actor{server: s, dir: filepath.Join(root, "actors", scope)}
	}
	if err := os.MkdirAll(root, 0700); err != nil {
		return nil, err
	}
	lock, err := os.Open(root)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		lock.Close()
		return nil, fmt.Errorf("lock data directory: %w", err)
	}
	s.lock = lock
	if err := s.prepareDirs(); err != nil {
		s.Close()
		return nil, err
	}
	s.routes()
	return s, nil
}

func (s *Server) Close() error { return s.lock.Close() }

func (s *Server) prepareDirs() error {
	dirs := []string{s.stage, s.envs, filepath.Join(filepath.Dir(s.stage), "actors")}
	for _, a := range s.actors {
		dirs = append(dirs, a.dir)
		for _, sub := range []string{"blobs", "manifests", "deliveries"} {
			dirs = append(dirs, filepath.Join(a.dir, sub))
		}
	}
	for _, dir := range dirs {
		if err := os.Mkdir(dir, 0700); err != nil && !errors.Is(err, fs.ErrExist) {
			return err
		}
		info, err := os.Lstat(dir)
		if err != nil {
			return err
		}
		if !info.IsDir() {
			return fmt.Errorf("state path %q must be a directory", dir)
		}
	}
	leftovers, err := os.ReadDir(s.stage)
	if err != nil {
		return err
	}
	for _, item := range leftovers {
		name := item.Name()
		if !strings.HasPrefix(name, "build-") && !strings.HasPrefix(name, "upload-") && !strings.HasPrefix(name, "metadata-") {
			continue
		}
		if err := os.RemoveAll(filepath.Join(s.stage, name)); err != nil {
			return err
		}
	}
	return nil
}

func (s *Server) writeMetadata(target string, data []byte) error {
	f, err := os.CreateTemp(s.stage, "metadata-")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	_, err = f.Write(data)
	closeErr := f.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	return os.Rename(f.Name(), target)
}

func (a *actor) manifestPath(mid string) string {
	return filepath.Join(a.dir, "manifests", mid[len("sha256:"):])
}

func (a *actor) lookup(uuid string) (*delivery, error) {
	if d := a.latest; d != nil && d.uuid == uuid {
		return d, nil
	}
	data, err := os.ReadFile(filepath.Join(a.dir, "deliveries", uuid))
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var d delivery
	if err := json.Unmarshal(data, &d); err != nil {
		return nil, err
	}
	if !validID(d.ManifestID) || !envPattern.MatchString(d.Result.EnvID) {
		return nil, errors.New("invalid saved delivery")
	}
	d.uuid = uuid
	a.latest = &d
	return &d, nil
}

func (a *actor) active(d *delivery) error {
	if d == nil || !a.server.now().Before(d.Expires) {
		return problem(410, "lease_expired")
	}
	return nil
}

func (a *actor) known(mid string) (*manifest, error) {
	if a.last != nil && a.last.id == mid {
		return a.last, nil
	}
	data, err := os.ReadFile(a.manifestPath(mid))
	if errors.Is(err, fs.ErrNotExist) {
		return nil, problem(404, "manifest_unknown")
	}
	if err != nil {
		return nil, err
	}
	if contentID(data) != mid {
		return nil, errors.New("stored manifest digest mismatch")
	}
	m, err := parseManifest(data, a.server.limits)
	if err == nil {
		a.last = m
	}
	return m, err
}

func (a *actor) missing(m *manifest) (missingSet, error) {
	set := missingSet{ManifestID: m.id, Lease: a.server.limits.LeaseSeconds, Missing: []string{}}
	for id, size := range m.sizes {
		ok, err := a.has(id, size)
		if err != nil {
			return set, err
		}
		if !ok {
			set.Missing = append(set.Missing, id)
			set.Bytes += size
		}
	}
	slices.Sort(set.Missing)
	return set, nil
}

func (a *actor) published(d *delivery) (bool, error) {
	info, err := os.Lstat(filepath.Join(a.server.envs, d.Result.EnvID))
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if !info.IsDir() {
		return false, errors.New("invalid published environment")
	}
	return true, nil
}

func (a *actor) negotiate(uuid, mid string, m *manifest, body []byte, auto bool) (missingSet, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	set := missingSet{ManifestID: mid, Lease: a.server.limits.LeaseSeconds, Missing: []string{}}
	d, err := a.lookup(uuid)
	if err != nil {
		return set, err
	}
	if d != nil {
		if d.ManifestID != mid {
			return set, problem(409, "delivery_conflict")
		}
		if auto {
			ready, err := a.published(d)
			if err != nil || ready {
				set.EnvID = d.Result.EnvID
				return set, err
			}
		}
		if err := a.active(d); err != nil {
			return set, err
		}
	}
	if m == nil {
		m, err = a.known(mid)
		if err != nil {
			return set, err
		}
	}
	set, err = a.missing(m)
	if err != nil {
		return set, err
	}
	if body != nil && (a.last == nil || a.last.id != mid) {
		if err := a.server.writeMetadata(a.manifestPath(mid), body); err != nil {
			return set, err
		}
		a.last = m
	}
	if d == nil {
		var nonce [16]byte
		rand.Read(nonce[:])
		d = &delivery{uuid: uuid, ManifestID: mid, Result: publication{"env-" + hex.EncodeToString(nonce[:]), m.files, m.bytes}}
	}
	renewed := *d
	renewed.Expires = a.server.now().Add(time.Duration(set.Lease) * time.Second)
	record, err := json.Marshal(renewed)
	if err != nil {
		return set, err
	}
	if err := a.server.writeMetadata(filepath.Join(a.dir, "deliveries", uuid), record); err != nil {
		return set, err
	}
	a.latest = &renewed
	if auto && len(set.Missing) == 0 {
		if err := a.build(&renewed, m); err != nil {
			var fail *failure
			if errors.As(err, &fail) && fail.Code == "blobs_missing" {
				return a.missing(m)
			}
			return set, err
		}
		set.EnvID = renewed.Result.EnvID
	}
	return set, nil
}

func (a *actor) uploadManifest(uuid string) (*manifest, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	d, err := a.lookup(uuid)
	if err != nil {
		return nil, err
	}
	if err := a.active(d); err != nil {
		return nil, err
	}
	return a.known(d.ManifestID)
}

func (a *actor) materialize(uuid, mid string) (publication, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	var result publication
	d, err := a.lookup(uuid)
	if err != nil {
		return result, err
	}
	if d != nil {
		if d.ManifestID != mid {
			return result, problem(409, "delivery_conflict")
		}
		ready, err := a.published(d)
		if err != nil || ready {
			return d.Result, err
		}
	}
	if err := a.active(d); err != nil {
		return result, err
	}
	m, err := a.known(mid)
	if err != nil {
		return result, err
	}
	set, err := a.missing(m)
	if err != nil {
		return result, err
	}
	if len(set.Missing) != 0 {
		return result, missingError(set)
	}
	return d.Result, a.build(d, m)
}
