package server

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"io"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
)

const (
	first        = "11111111-1111-4111-a111-111111111111"
	second       = "22222222-2222-4222-a222-222222222222"
	third        = "33333333-3333-4333-a333-333333333333"
	manifestsURL = "/v1/source-manifests"
	batchURL     = "/v1/source-blobs/batch"
	envURL       = "/v1/source-environments"
	autoQuery    = "?materialize=if_complete"
)

var testTokens = map[string]string{"alice": "alice-key", "bob": "bob-key"}

func newServer(t *testing.T) *Server {
	t.Helper()
	s, err := Open(t.TempDir(), testTokens)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func knownURL(mid string) string { return manifestsURL + "/sha256/" + mid[7:] + "/negotiate" }
func blobURL(id string) string   { return "/v1/source-blobs/sha256/" + id[7:] }
func wantEnv(mid string) []byte  { return wire(row{"manifest_id": mid}) }

func send(s *Server, token, uuid, method, url, media string, body []byte) *httptest.ResponseRecorder {
	r := httptest.NewRequest(method, url, bytes.NewReader(body))
	r.Header.Set("Authorization", "Bearer "+token)
	if uuid != "" {
		r.Header.Set("Delivery-Id", uuid)
	}
	if media != "" {
		r.Header.Set("Content-Type", media)
	}
	w := httptest.NewRecorder()
	s.ServeHTTP(w, r)
	return w
}

func expect(t *testing.T, w *httptest.ResponseRecorder, status int, code string) {
	t.Helper()
	if w.Code != status {
		t.Fatalf("HTTP %d, want %d: %s", w.Code, status, w.Body.Bytes())
	}
	if code != "" {
		var f failure
		if err := json.Unmarshal(w.Body.Bytes(), &f); err != nil || f.Code != code {
			t.Fatalf("response %s, want %s", w.Body.Bytes(), code)
		}
	}
}

func decode[T any](t *testing.T, w *httptest.ResponseRecorder) T {
	t.Helper()
	var v T
	if err := json.Unmarshal(w.Body.Bytes(), &v); err != nil {
		t.Fatal(err)
	}
	return v
}

func negotiateFor(t *testing.T, s *Server, uuid string, doc []byte) missingSet {
	t.Helper()
	w := send(s, "alice-key", uuid, "POST", manifestsURL, manifestMedia, doc)
	expect(t, w, 200, "")
	return decode[missingSet](t, w)
}

func frame(id, body string) []byte {
	digest, err := hex.DecodeString(id[7:])
	if err != nil {
		panic(err)
	}
	buf := binary.BigEndian.AppendUint64(digest, uint64(len(body)))
	return append(buf, body...)
}

func frames(ids []string, objects map[string]string) []byte {
	var buf []byte
	for _, id := range ids {
		buf = append(buf, frame(id, objects[id])...)
	}
	return buf
}

func dirNames(t *testing.T, dir string) []string {
	t.Helper()
	list, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	names := []string{}
	for _, item := range list {
		names = append(names, item.Name())
	}
	return names
}

func TestScenarioColdWarmAndEdited(t *testing.T) {
	s := newServer(t)
	const script = "#!/bin/sh\ncat db/in/value\n"
	const value = "ready\n"
	run := file("run.sh", script)
	run["exec"] = true
	doc := document(file("copy", value), row{"path": "db/in", "type": "dir", "complete": true},
		file("db/in/value", value), file("empty", ""), row{"path": "out", "type": "dir"}, run)
	mid := idOf(string(doc))
	expect(t, send(s, "alice-key", first, "POST", knownURL(mid)+autoQuery, "", nil), 404, "manifest_unknown")
	w := send(s, "alice-key", first, "POST", manifestsURL+autoQuery, manifestMedia, doc)
	expect(t, w, 200, "")
	set := decode[missingSet](t, w)
	ids := []string{idOf(script), idOf(value)}
	slices.Sort(ids)
	if set.ManifestID != mid || set.Lease != 3600 || !slices.Equal(set.Missing, ids) || set.Bytes != int64(len(script)+len(value)) {
		t.Fatalf("cold missing set: %+v", set)
	}
	w = send(s, "alice-key", first, "POST", envURL, jsonMedia, wantEnv(mid))
	expect(t, w, 409, "blobs_missing")
	fail := decode[failure](t, w)
	if fail.ManifestID != mid || !slices.Equal(fail.Missing, ids) || len(dirNames(t, s.envs)) != 0 {
		t.Fatal("incomplete publication", fail)
	}
	body := frames(ids, map[string]string{idOf(script): script, idOf(value): value})
	for range 2 {
		w = send(s, "alice-key", first, "POST", batchURL, batchMedia, body)
		expect(t, w, 200, "")
		if got := w.Body.String(); got != `{"stored":2}` {
			t.Fatal(got)
		}
	}
	w = send(s, "alice-key", first, "POST", envURL, jsonMedia, wantEnv(mid))
	expect(t, w, 201, "")
	env := decode[publication](t, w)
	if env.Files != 4 || env.Bytes != int64(2*len(value)+len(script)) {
		t.Fatalf("published counts: %+v", env)
	}
	root := filepath.Join(s.envs, env.EnvID)
	wantModes := map[string]fs.FileMode{".": 0700 | fs.ModeDir, "copy": 0644, "db": fs.ModeDir, "db/in": fs.ModeDir,
		"db/in/value": 0644, "empty": 0644, "out": fs.ModeDir, "run.sh": 0755}
	seen := map[string]fs.FileMode{}
	err := filepath.WalkDir(root, func(name string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(root, name)
		if err != nil {
			return err
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		mode := info.Mode()
		if rel != "." && mode.IsDir() {
			mode = fs.ModeDir
		}
		seen[rel] = mode
		return nil
	})
	if err != nil || !reflect.DeepEqual(seen, wantModes) {
		t.Fatalf("tree = %v, err = %v", seen, err)
	}
	if err := os.WriteFile(filepath.Join(root, "copy"), []byte("runner edit"), 0600); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(filepath.Join(root, "run.sh"))
	cmd.Dir = root
	if out, err := cmd.CombinedOutput(); err != nil || string(out) != value {
		t.Fatalf("scenario: %q, %v", out, err)
	}
	w = send(s, "alice-key", second, "POST", knownURL(mid)+autoQuery, "", nil)
	expect(t, w, 201, "")
	warm := decode[missingSet](t, w)
	if warm.EnvID == "" || warm.EnvID == env.EnvID || warm.Missing == nil || len(warm.Missing) != 0 || warm.Bytes != 0 {
		t.Fatalf("warm negotiation: %+v", warm)
	}
	got, err := os.ReadFile(filepath.Join(s.envs, warm.EnvID, "copy"))
	if err != nil || string(got) != value {
		t.Fatalf("runner changed shared content: %q, %v", got, err)
	}
	edited := document(file("db/in/value", "edited"), file("renamed", value), run)
	set = negotiateFor(t, s, third, edited)
	if !slices.Equal(set.Missing, []string{idOf("edited")}) || set.Bytes != 6 {
		t.Fatalf("edited missing set: %+v", set)
	}
	expect(t, send(s, "alice-key", third, "PUT", blobURL(idOf("edited")), blobMedia, []byte("edited")), 204, "")
	w = send(s, "alice-key", third, "POST", envURL, jsonMedia, wantEnv(set.ManifestID))
	expect(t, w, 201, "")
	fresh := filepath.Join(s.envs, decode[publication](t, w).EnvID)
	if names := dirNames(t, fresh); !slices.Equal(names, []string{"db", "renamed", "run.sh"}) {
		t.Fatalf("old paths in new tree: %v", names)
	}
}

func TestBatchFramingAndVerifiedReplays(t *testing.T) {
	s := newServer(t)
	set := negotiateFor(t, s, first, document(file("a", "A"), file("b", "B")))
	ids := set.Missing
	objects := map[string]string{idOf("A"): "A", idOf("B"): "B"}
	valid := frames(ids, objects)
	one := frame(ids[0], objects[ids[0]])
	impossibleLength := bytes.Clone(one)
	binary.BigEndian.PutUint64(impossibleLength[32:40], ^uint64(0))
	for _, invalid := range [][]byte{nil, {1}, valid[:len(valid)-1], append(bytes.Clone(valid), 0),
		append(bytes.Clone(one), one...), frames([]string{ids[1], ids[0]}, objects), impossibleLength} {
		expect(t, send(s, "alice-key", first, "POST", batchURL, batchMedia, invalid), 400, "invalid_batch")
	}
	again := negotiateFor(t, s, first, document(file("a", "A"), file("b", "B")))
	if !slices.Equal(again.Missing, ids) {
		t.Fatal("malformed batch stored a prefix")
	}
	w := send(s, "alice-key", first, "POST", batchURL, batchMedia, append(frame(ids[0], "!"), frame(ids[1], objects[ids[1]])...))
	expect(t, w, 200, "")
	result := decode[batchResult](t, w)
	if result.Stored != 1 || !slices.Equal(result.Failed, []rejected{{ids[0], "digest_mismatch"}}) {
		t.Fatal(result)
	}
	w = send(s, "alice-key", first, "POST", batchURL, batchMedia, append(frame(ids[0], ""), frame(ids[1], "!")...))
	expect(t, w, 200, "")
	result = decode[batchResult](t, w)
	if result.Stored != 0 || !slices.Equal(result.Failed, []rejected{{ids[0], "size_mismatch"}, {ids[1], "digest_mismatch"}}) {
		t.Fatal(result)
	}
	for _, tc := range []struct{ id, content, code string }{
		{ids[1], "!", "digest_mismatch"}, {ids[1], "", "size_mismatch"},
		{idOf("other"), "other", "unexpected_blob"}, {emptyID, "", "unexpected_blob"},
	} {
		expect(t, send(s, "alice-key", first, "PUT", blobURL(tc.id), blobMedia, []byte(tc.content)), 409, tc.code)
	}
	if names := dirNames(t, s.stage); len(names) != 0 {
		t.Fatalf("leftover temporary objects: %v", names)
	}
}

func TestAuthenticationLimitsAndIsolation(t *testing.T) {
	s := newServer(t)
	const caps = "/v1/source-capabilities"
	expect(t, send(s, "", "", "GET", caps, "", nil), 401, "unauthorized")
	w := send(s, "alice-key", "", "GET", caps, "", nil)
	expect(t, w, 200, "")
	if got := decode[capabilities](t, w); !reflect.DeepEqual(got, defaults) {
		t.Fatal(got)
	}
	doc := document(file("x", "ab"))
	mid := idOf(string(doc))
	expect(t, send(s, "alice-key", "bad", "POST", manifestsURL, manifestMedia, doc), 400, "invalid_delivery_id")
	expect(t, send(s, "alice-key", first, "POST", manifestsURL, jsonMedia, doc), 415, "unsupported_media_type")
	expect(t, send(s, "alice-key", first, "POST", knownURL(mid), "", []byte("x")), 400, "invalid_request")
	expect(t, send(s, "alice-key", first, "POST", manifestsURL+"?materialize=yes", manifestMedia, doc), 400, "invalid_request")
	expect(t, send(s, "alice-key", first, "POST", envURL, jsonMedia, []byte(`{"manifest_id":null}`)), 400, "invalid_request")
	expect(t, send(s, "alice-key", first, "PUT", "/v1/source-blobs/sha256/UPPER", blobMedia, nil), 400, "invalid_digest")
	negotiateFor(t, s, first, doc)
	expect(t, send(s, "alice-key", first, "POST", manifestsURL, manifestMedia, document()), 409, "delivery_conflict")
	expect(t, send(s, "alice-key", first, "POST", envURL, jsonMedia, wantEnv(idOf("other"))), 409, "delivery_conflict")
	expect(t, send(s, "bob-key", first, "POST", knownURL(mid), "", nil), 404, "manifest_unknown")
	expect(t, send(s, "bob-key", first, "PUT", blobURL(idOf("ab")), blobMedia, []byte("ab")), 410, "lease_expired")
	expect(t, send(s, "alice-key", first, "PUT", blobURL(idOf("ab")), blobMedia, []byte("ab")), 204, "")
	w = send(s, "bob-key", first, "POST", manifestsURL+autoQuery, manifestMedia, doc)
	expect(t, w, 200, "")
	if got := decode[missingSet](t, w); !slices.Equal(got.Missing, []string{idOf("ab")}) {
		t.Fatalf("cross-user cache hit: %+v", got)
	}
	badSize := document(row{"path": "x", "type": "file", "id": idOf("ab"), "size": 1})
	expect(t, send(s, "alice-key", third, "POST", manifestsURL, manifestMedia, badSize), 400, "size_mismatch")

	s.limits.MaxBatchBytes = 41
	s.limits.MaxBlobBytes = 2
	s.limits.MaxManifestBytes = int64(len(doc) - 1)
	for _, tc := range []struct{ method, url, media, body, code string }{
		{"POST", batchURL, batchMedia, string(frame(idOf("ab"), "ab")), "batch_too_large"},
		{"PUT", blobURL(idOf("ab")), blobMedia, "abc", "blob_too_large"},
		{"POST", manifestsURL, manifestMedia, string(doc), "manifest_too_large"},
	} {
		expect(t, send(s, "alice-key", first, tc.method, tc.url, tc.media, []byte(tc.body)), 413, tc.code)
		r := httptest.NewRequest(tc.method, tc.url, io.NopCloser(strings.NewReader(tc.body)))
		r.Header.Set("Authorization", "Bearer alice-key")
		r.Header.Set("Delivery-Id", first)
		r.Header.Set("Content-Type", tc.media)
		w := httptest.NewRecorder()
		s.ServeHTTP(w, r)
		expect(t, w, 413, tc.code)
	}
	r := httptest.NewRequest(http.MethodPost, batchURL, bytes.NewReader(frame(idOf("ab"), "ab")))
	r.Header.Set("Authorization", "Bearer alice-key")
	r.Header.Set("Delivery-Id", first)
	r.Header.Set("Content-Encoding", "gzip")
	w = httptest.NewRecorder()
	s.ServeHTTP(w, r)
	expect(t, w, 415, "unsupported_content_encoding")
}
