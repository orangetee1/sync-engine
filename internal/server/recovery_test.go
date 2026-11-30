package server

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"io"
	"io/fs"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestLeaseRenewalAndPartialBatchExpiry(t *testing.T) {
	s := newServer(t)
	now := time.Unix(1000, 0)
	s.now = func() time.Time { return now }
	s.limits.LeaseSeconds = 10
	doc := document(file("a", "A"), file("b", "B"))
	set := negotiateFor(t, s, first, doc)
	now = now.Add(9 * time.Second)
	expect(t, send(s, "alice-key", first, "POST", knownURL(set.ManifestID), "", nil), 200, "")
	now = now.Add(5 * time.Second)
	a := s.actors[sha256.Sum256([]byte("alice-key"))]
	s.now = func() time.Time {
		if _, err := os.Stat(a.blobPath(set.Missing[0])); err == nil {
			return now.Add(5 * time.Second)
		}
		return now
	}
	objects := map[string]string{idOf("A"): "A", idOf("B"): "B"}
	w := send(s, "alice-key", first, "POST", batchURL, batchMedia, frames(set.Missing, objects))
	expect(t, w, 410, "lease_expired")
	now = now.Add(5 * time.Second)
	s.now = func() time.Time { return now }
	expect(t, send(s, "alice-key", first, "POST", knownURL(set.ManifestID), "", nil), 410, "lease_expired")
	expect(t, send(s, "alice-key", first, "POST", envURL, jsonMedia, wantEnv(set.ManifestID)), 410, "lease_expired")
	w = send(s, "alice-key", second, "POST", knownURL(set.ManifestID), "", nil)
	expect(t, w, 200, "")
	remaining := decode[missingSet](t, w)
	if !slices.Equal(remaining.Missing, set.Missing[1:]) || len(dirNames(t, s.stage)) != 0 {
		t.Fatal("incorrect cache after expiry", remaining)
	}
	id := remaining.Missing[0]
	expect(t, send(s, "alice-key", second, "PUT", blobURL(id), blobMedia, []byte(objects[id])), 204, "")
	expect(t, send(s, "alice-key", second, "POST", envURL, jsonMedia, wantEnv(set.ManifestID)), 201, "")
}

func TestLeaseRenewedDuringStreamingPut(t *testing.T) {
	s := newServer(t)
	var seconds atomic.Int64
	s.now = func() time.Time { return time.Unix(1000+seconds.Load(), 0) }
	s.limits.LeaseSeconds = 10
	doc := document(file("x", "abcd"))
	mid := negotiateFor(t, s, first, doc).ManifestID
	reader, writer := io.Pipe()
	defer writer.Close()
	r := httptest.NewRequest("PUT", blobURL(idOf("abcd")), reader)
	r.Header.Set("Delivery-Id", first)
	r.Header.Set("Content-Type", blobMedia)
	r.Header.Set("Authorization", "Bearer alice-key")
	done := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		defer reader.Close()
		w := httptest.NewRecorder()
		s.ServeHTTP(w, r)
		done <- w
	}()
	if _, err := writer.Write([]byte("ab")); err != nil {
		t.Fatal(err)
	}
	seconds.Store(8)
	expect(t, send(s, "alice-key", first, "POST", knownURL(mid), "", nil), 200, "")
	negotiateFor(t, s, second, document())
	seconds.Store(12)
	if _, err := writer.Write([]byte("cd")); err != nil {
		t.Fatal(err)
	}
	writer.Close()
	expect(t, <-done, 204, "")
	expect(t, send(s, "alice-key", first, "POST", envURL, jsonMedia, wantEnv(mid)), 201, "")
}

func TestConcurrentPublicationAndRestart(t *testing.T) {
	dir := t.TempDir()
	s, err := Open(dir, testTokens)
	if err != nil {
		t.Fatal(err)
	}
	if other, err := Open(dir, testTokens); err == nil {
		other.Close()
		t.Fatal("two servers own the same staging directory")
	}
	doc := document(file("one", "data"))
	mid := negotiateFor(t, s, first, doc).ManifestID
	expect(t, send(s, "alice-key", first, "PUT", blobURL(idOf("data")), blobMedia, []byte("data")), 204, "")
	if err := os.WriteFile(filepath.Join(s.stage, "upload-abandoned"), []byte("part"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(s.stage, "build-abandoned"), 0700); err != nil {
		t.Fatal(err)
	}
	s.Close()
	s, err = Open(dir, testTokens)
	if err != nil {
		t.Fatal(err)
	}
	if len(dirNames(t, s.stage)) != 0 || len(dirNames(t, s.envs)) != 0 {
		t.Fatal("unfinished tree visible after restart")
	}
	results := make([]*httptest.ResponseRecorder, 12)
	var workers sync.WaitGroup
	for i := range results {
		workers.Go(func() {
			if i%2 == 0 {
				results[i] = send(s, "alice-key", first, "POST", envURL, jsonMedia, wantEnv(mid))
			} else {
				results[i] = send(s, "alice-key", first, "POST", knownURL(mid)+autoQuery, "", nil)
			}
		})
	}
	workers.Wait()
	names := dirNames(t, s.envs)
	if len(names) != 1 {
		t.Fatalf("published %v for one UUID", names)
	}
	for _, w := range results {
		expect(t, w, 201, "")
		if decode[publication](t, w).EnvID != names[0] {
			t.Fatal("replay changed environment", w.Body)
		}
	}
	s.Close()
	s, err = Open(dir, map[string]string{"alice": "new-key"})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	s.now = func() time.Time { return time.Now().Add(24 * time.Hour) }
	for _, url := range []string{envURL, knownURL(mid) + autoQuery, manifestsURL + autoQuery} {
		var media string
		var body []byte
		switch url {
		case envURL:
			media, body = jsonMedia, wantEnv(mid)
		case manifestsURL + autoQuery:
			media, body = manifestMedia, doc
		}
		w := send(s, "new-key", first, "POST", url, media, body)
		expect(t, w, 201, "")
		if decode[publication](t, w).EnvID != names[0] {
			t.Fatal("lost publication", w.Body)
		}
	}
	w := send(s, "new-key", second, "POST", knownURL(mid)+autoQuery, "", nil)
	expect(t, w, 201, "")
	if decode[publication](t, w).EnvID == names[0] {
		t.Fatal("new run reused a previous instance")
	}
}

type interrupted struct{ io.Reader }

func (r interrupted) Read(p []byte) (int, error) {
	n, err := r.Reader.Read(p)
	if err == io.EOF {
		return n, io.ErrUnexpectedEOF
	}
	return n, err
}

func TestRollbackAndObjectRepair(t *testing.T) {
	s := newServer(t)
	doc := document(file("data", "abcd"))
	mid := negotiateFor(t, s, first, doc).ManifestID
	id := idOf("abcd")
	r := httptest.NewRequest("PUT", blobURL(id), interrupted{bytes.NewReader([]byte("ab"))})
	r.Header.Set("Authorization", "Bearer alice-key")
	r.Header.Set("Delivery-Id", first)
	r.Header.Set("Content-Type", blobMedia)
	w := httptest.NewRecorder()
	s.ServeHTTP(w, r)
	expect(t, w, 400, "invalid_request")
	if names := dirNames(t, s.stage); len(names) != 0 {
		t.Fatal("left interrupted upload", names)
	}
	if missing := negotiateFor(t, s, first, doc).Missing; !slices.Equal(missing, []string{id}) {
		t.Fatalf("partial object available: %v", missing)
	}
	a := s.actors[sha256.Sum256([]byte("alice-key"))]
	upload := func() {
		expect(t, send(s, "alice-key", first, "PUT", blobURL(id), blobMedia, []byte("abcd")), 204, "")
	}
	damage := func() {
		if err := os.WriteFile(a.blobPath(id), []byte("bad!"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	upload()
	damage()
	w = send(s, "alice-key", first, "POST", envURL, jsonMedia, wantEnv(mid))
	expect(t, w, 409, "blobs_missing")
	if !slices.Equal(decode[failure](t, w).Missing, []string{id}) || len(dirNames(t, s.stage)) != 0 || len(dirNames(t, s.envs)) != 0 {
		t.Fatal("corrupt object published or left in staging")
	}
	upload()
	damage()
	w = send(s, "alice-key", first, "POST", knownURL(mid)+autoQuery, "", nil)
	expect(t, w, 200, "")
	if !slices.Equal(decode[missingSet](t, w).Missing, []string{id}) {
		t.Fatal("automatic publication lost repair information")
	}
	upload()
	if err := os.Truncate(a.blobPath(id), 2); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(negotiateFor(t, s, first, doc).Missing, []string{id}) {
		t.Fatal("truncated CAS file acknowledged as present")
	}
	upload()
	damage()
	upload()
	expect(t, send(s, "alice-key", first, "POST", envURL, jsonMedia, wantEnv(mid)), 201, "")
}

func TestBuilderRefusesLinksAndExistingFiles(t *testing.T) {
	s := newServer(t)
	a := s.actors[sha256.Sum256([]byte("alice-key"))]
	staging, outside := t.TempDir(), t.TempDir()
	root, err := os.Open(staging)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	if err := os.Mkdir(filepath.Join(staging, "db"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(staging, "db", "changes")); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(staging, "existing"), []byte("keep"), 0600); err != nil {
		t.Fatal(err)
	}
	var zero int64
	for _, name := range []string{"db/changes/deep/input", "db/changes", "existing", "existing/sub"} {
		err := a.writeEntry(root, entry{Path: name, Type: "file", ID: emptyID, Size: &zero})
		if err == nil {
			t.Fatalf("unexpected write at %s", name)
		}
	}
	if names := dirNames(t, outside); len(names) != 0 {
		t.Fatal("wrote through link", names)
	}
	data, err := os.ReadFile(filepath.Join(staging, "existing"))
	if err != nil || string(data) != "keep" {
		t.Fatal("clobbered an existing file")
	}
	if _, err := os.Stat(filepath.Join(outside, "deep")); !errors.Is(err, fs.ErrNotExist) {
		t.Fatal(err)
	}
}
