package manifest

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"syscall"
	"testing"
)

const baseMID = "sha256:6a30209b7df363cd51c8ccffe9c09683829e27c8503d56ffbf8b8f1a795052f6"
const editedMID = "sha256:0ff0601c81afdd3e9dd2484789a73f884678bc57a1a11fc717a1c13dd0c16461"

func vectorTree(t *testing.T) (string, Required) {
	t.Helper()
	root := t.TempDir()
	change := func(num, sql string) string {
		return fmt.Sprintf("<databaseChangeLog>\n  <changeSet id=\"%s\" author=\"dev\">\n    <sqlFile path=\"../sql/%s\" relativeToChangelogFile=\"true\"/>\n  </changeSet>\n</databaseChangeLog>\n", num, sql)
	}
	files := map[string]string{
		"db/master.xml":             "<databaseChangeLog>\n  <includeAll path=\"changes/\" relativeToChangelogFile=\"true\"/>\n</databaseChangeLog>\n",
		"db/changes/001-init.xml":   change("1", "001-init.sql"),
		"db/changes/002-данные.xml": change("2", "R&amp;D.sql"),
		"db/sql/001-init.sql":       "CREATE TABLE t (id int);\n",
		"db/sql/copy-of-init.sql":   "CREATE TABLE t (id int);\n",
		"db/sql/R&D.sql":            "INSERT INTO t VALUES (1);\n",
		"db/empty.sql":              "",
		"scripts/run.sh":            "#!/bin/sh\nsqlrs prepare:lb -- update\n",
	}
	required := Required{Dirs: []string{"db/out"}, CompleteDirs: []string{"db/changes"}}
	for name, body := range files {
		putFile(t, root, name, body)
		required.Files = append(required.Files, name)
	}
	if err := os.Chmod(filepath.Join(root, "scripts/run.sh"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(root, "db/out"), 0755); err != nil {
		t.Fatal(err)
	}
	return root, required
}

func digest(data []byte) string { return fmt.Sprintf("sha256:%x", sha256.Sum256(data)) }

func TestReferenceDeliveryOverHTTP(t *testing.T) {
	root, required := vectorTree(t)
	golden, err := os.ReadFile("testdata/vector-manifest.json")
	if err != nil {
		t.Fatal(err)
	}
	var previousDelivery string
	cas := map[string][]byte{digest(nil): {}}
	for i, want := range []struct {
		mid                   string
		count, payload, batch int
	}{
		{baseMID, 6, 517, 757}, {baseMID, 0, 0, 0}, {editedMID, 1, 26, 66},
	} {
		if i == 2 {
			putFile(t, root, "db/sql/R&D.sql", "INSERT INTO t VALUES (2);\n")
		}
		run := i + 1
		env := fmt.Sprintf("env-%d", run)
		runID := ""
		var routes []string
		var entries []struct {
			Path string
			Type string
			ID   string
			Size int
		}
		if err := json.Unmarshal(golden, &struct {
			Entries any `json:"entries"`
		}{Entries: &entries}); err != nil {
			t.Fatal(err)
		}
		if run == 3 {
			for n, e := range entries {
				if e.Path == "db/sql/R&D.sql" {
					entries[n].ID = digest([]byte("INSERT INTO t VALUES (2);\n"))
				}
			}
		}
		var requested []string
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			action := r.URL.Path
			routes = append(routes, action)
			body, readErr := io.ReadAll(r.Body)
			if readErr != nil {
				t.Error(readErr)
				w.WriteHeader(500)
				return
			}
			if r.Header.Get("Authorization") != "Bearer bench" {
				t.Error("missing bearer token")
			}
			if action == "/v1/source-capabilities" {
				if r.Method != "GET" {
					t.Error(r.Method)
				}
				fmt.Fprint(w, standardCaps)
				return
			}
			id := r.Header.Get("Delivery-Id")
			if !uuidPattern.MatchString(id) || (runID != "" && runID != id) || previousDelivery == id {
				t.Error("delivery UUID", id)
			}
			runID = id
			if r.Method != "POST" {
				t.Error(r.Method)
			}
			switch {
			case strings.HasPrefix(action, "/v1/source-manifests"):
				if r.URL.RawQuery != "materialize=if_complete" {
					t.Error(r.URL)
				}
				if run == 2 {
					if len(body) != 0 || action != "/v1/source-manifests/sha256/"+baseMID[7:]+"/negotiate" {
						t.Error("warm negotiation", action)
					}
				} else if len(body) != 1236 || digest(body) != want.mid || (run == 1 && !bytes.Equal(body, golden)) || r.Header.Get("Content-Type") != "application/vnd.sqlrs.manifest.v1+json" {
					t.Errorf("manifest mismatch %d bytes, %s", len(body), digest(body))
				}
				sizes := map[string]int{}
				for _, e := range entries {
					if e.Type == "file" {
						sizes[e.ID] = e.Size
					}
				}
				missing := []string{}
				total := 0
				for k, n := range sizes {
					if _, ok := cas[k]; !ok {
						missing = append(missing, k)
						total += n
					}
				}
				sort.Strings(missing)
				if len(missing) != want.count || total != want.payload {
					t.Errorf("missing %v, %d bytes", missing, total)
				}
				requested = missing
				ans := map[string]any{"manifest_id": want.mid, "lease_seconds": 3600, "missing": missing, "missing_bytes": total}
				if len(missing) == 0 {
					ans["env_id"] = env
					w.WriteHeader(201)
				}
				json.NewEncoder(w).Encode(ans)
			case action == "/v1/source-blobs/batch":
				if len(body) != want.batch || r.Header.Get("Content-Type") != "application/vnd.sqlrs.blob-batch.v1" {
					t.Error("bad batch size or type", len(body))
				}
				for _, wantID := range requested {
					if len(body) < 40 {
						t.Error("truncated header")
						break
					}
					key := "sha256:" + hex.EncodeToString(body[:32])
					n := binary.BigEndian.Uint64(body[32:40])
					if n > uint64(len(body)-40) {
						t.Error("truncated body")
						break
					}
					data := body[40 : 40+n]
					if key != wantID || digest(data) != key {
						t.Error("bad object", key)
					}
					cas[key] = data
					body = body[40+n:]
				}
				if len(body) != 0 {
					t.Error("extra batch bytes")
				}
				fmt.Fprintf(w, `{"stored":%d}`, len(requested))
			case action == "/v1/source-environments":
				if string(body) != `{"manifest_id":"`+want.mid+`"}` || r.Header.Get("Content-Type") != "application/json" {
					t.Error("materialize", string(body))
				}
				for _, e := range entries {
					if e.Type == "file" {
						data, ok := cas[e.ID]
						local, err := os.ReadFile(filepath.Join(root, e.Path))
						if !ok || err != nil || !bytes.Equal(data, local) {
							t.Errorf("wrong bytes for %s", e.Path)
						}
					}
				}
				w.WriteHeader(201)
				fmt.Fprintf(w, `{"env_id":%q,"files":8,"bytes":542}`, env)
			default:
				t.Error(action)
				http.NotFound(w, r)
			}
		}))
		client, err := NewClient(srv.URL, "bench")
		if err != nil {
			t.Fatal(err)
		}
		known := ""
		if run > 1 {
			known = baseMID
		}
		got, err := client.Deliver(t.Context(), root, required, known)
		srv.Close()
		if err != nil || got.ManifestID != want.mid || got.EnvID != env {
			t.Fatalf("run %d: %+v, %v", run, got, err)
		}
		wantRoutes := []string{"/v1/source-capabilities", "/v1/source-manifests", "/v1/source-blobs/batch", "/v1/source-environments"}
		if run == 2 {
			wantRoutes = []string{wantRoutes[0], "/v1/source-manifests/sha256/" + baseMID[7:] + "/negotiate"}
		}
		if !reflect.DeepEqual(routes, wantRoutes) {
			t.Fatal(routes)
		}
		previousDelivery = runID
	}
}

func TestConfinedLinksAndSpecialFiles(t *testing.T) {
	root := t.TempDir()
	putFile(t, root, "sub/real", "bytes")
	outside := t.TempDir()
	link := func(target, name string) {
		t.Helper()
		if err := os.Symlink(target, name); err != nil {
			t.Fatal(err)
		}
	}
	link(filepath.Join(root, "sub"), filepath.Join(root, "absolute"))
	link("absolute/real", filepath.Join(root, "alias"))
	link("../alias", filepath.Join(root, "sub", "back"))
	link("..", filepath.Join(root, "sub", "parent"))
	link(filepath.Join(root, "sub", "real"), filepath.Join(outside, "return"))
	link(filepath.Join(outside, "return"), filepath.Join(root, "escape"))
	link("missing", filepath.Join(root, "dangling"))
	link("loop", filepath.Join(root, "loop"))
	if err := syscall.Mkfifo(filepath.Join(root, "pipe"), 0600); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"alias", "absolute/real", "sub/back"} {
		snap, err := Capture(root, Required{Files: []string{name}}, fixtureLimits)
		if err != nil || !bytes.Contains(snap.body, []byte(name)) || string(snap.objects[digest([]byte("bytes"))]) != "bytes" {
			t.Fatalf("%s: %v", name, err)
		}
	}
	for _, spec := range []Required{
		{Files: []string{"escape"}}, {Files: []string{"dangling"}}, {Files: []string{"loop"}},
		{Files: []string{"pipe"}}, {CompleteDirs: []string{"sub"}}, {Dirs: []string{"sub/parent"}},
		{Files: []string{"sub"}}, {Dirs: []string{"sub/real"}}, {Files: []string{"missing"}},
	} {
		if _, err := Capture(root, spec, fixtureLimits); err == nil {
			t.Errorf("accepted %+v", spec)
		}
	}
}

func TestRootListingAndPathEncoding(t *testing.T) {
	root := t.TempDir()
	putFile(t, root, "<A&\"é", "data")
	putFile(t, root, "e\u0301", "data")
	putFile(t, root, "é", "data")
	if err := os.Chmod(filepath.Join(root, "é"), 0655); err != nil {
		t.Fatal(err)
	}
	snap, err := Capture(root, Required{CompleteDirs: []string{"."}}, fixtureLimits)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{`"complete":true,"path":"."`, `"path":"<A&\"é"`, `"path":"é"`, `"path":"é"`} {
		if !bytes.Contains(snap.body, []byte(want)) {
			t.Error(string(snap.body))
		}
	}
	if bytes.Contains(snap.body, []byte(`"exec"`)) {
		t.Error("group execute leaked into manifest")
	}
}
