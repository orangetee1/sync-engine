package manifest

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

var fixtureLimits = Limits{MaxBlobBytes: 1 << 20, MaxBatchBytes: 4 << 20, MaxManifestBytes: 16 << 20, MaxEntries: 100000}

func putFile(t *testing.T, root, name, content string) {
	t.Helper()
	filename := filepath.Join(root, filepath.FromSlash(name))
	if err := os.MkdirAll(filepath.Dir(filename), 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filename, []byte(content), 0644); err != nil {
		t.Fatal(err)
	}
}

func TestRequiredFile(t *testing.T) {
	root := t.TempDir()
	name := filepath.Join(root, "required.json")
	if _, err := LoadRequired(name); err == nil {
		t.Fatal("accepted missing input")
	}
	putFile(t, root, "required.json", `{"files":["\ud83d\ude00.sql","a\/b","�"],"dirs":[],"complete_dirs":["."]}`)
	required, err := LoadRequired(name)
	if err != nil || strings.Join(required.Files, ",") != "😀.sql,a/b,�" || len(required.CompleteDirs) != 1 {
		t.Fatalf("required = %+v, %v", required, err)
	}
	for _, body := range []string{
		`{`, `null`, `[]`, `{}{}`, `{"file":["x"]}`, `{"files":"x"}`, `{"files":null}`,
		`{"files":["x"],"files":[]}`, `{"files":["\ud800"]}`, `{"files":["\udc00"]}`,
		"{\"files\":[\"\xff\"]}",
	} {
		putFile(t, root, "required.json", body)
		if _, err := LoadRequired(name); err == nil {
			t.Errorf("accepted %q", body)
		}
	}
}

func TestSelectiveListingsAndDeduplication(t *testing.T) {
	root := t.TempDir()
	putFile(t, root, "listed/file", "data")
	putFile(t, root, "listed/nested/unused", "unused")
	putFile(t, root, "unlisted/copy", "data")
	putFile(t, root, "unlisted/excluded", "SECRET")
	putFile(t, root, "raw", "a\r\nb")
	putFile(t, root, "lf", "a\nb")
	selected := Required{Files: []string{"raw", "lf", "unlisted/copy", "listed/file"}, Dirs: []string{"listed"}, CompleteDirs: []string{"listed"}}
	snap, err := Capture(root, selected, fixtureLimits)
	if err != nil {
		t.Fatal(err)
	}
	var doc struct {
		Entries []struct {
			Path     string
			Type     string
			ID       string
			Complete bool
		}
	}
	if err := json.Unmarshal(snap.body, &doc); err != nil {
		t.Fatal(err)
	}
	var names []string
	ids := map[string]string{}
	for _, e := range doc.Entries {
		names = append(names, e.Path)
		ids[e.Path] = e.ID
		if e.Complete != (e.Path == "listed") {
			t.Fatalf("bad completeness on %s", e.Path)
		}
	}
	if strings.Join(names, ",") != "lf,listed,listed/file,listed/nested,raw,unlisted/copy" || ids["listed/file"] != ids["unlisted/copy"] || ids["lf"] == ids["raw"] || len(snap.objects) != 3 {
		t.Fatalf("entries = %s", snap.body)
	}
	putFile(t, root, "unlisted/copy", "changed")
	if got := string(snap.objects[ids["unlisted/copy"]]); got != "data" {
		t.Fatal(got)
	}
}

func TestCaptureLimitsAndInputErrors(t *testing.T) {
	root := t.TempDir()
	putFile(t, root, "x", "abc")
	for _, name := range []string{"", ".", "/x", "x/", "a//b", "a/./b", "a/../b", "../escape", "C:x", "z:/x", `dir\x`, "a\x00b", "a\x1fb", "a\x7f", "a\u2028", "a\u2029", "\xff", strings.Repeat("a", 256), strings.Repeat("ab/", 1366) + "e"} {
		if _, err := Capture(root, Required{Files: []string{name}}, fixtureLimits); err == nil || !strings.Contains(err.Error(), "invalid_path") {
			t.Errorf("invalid path %q: %v", name, err)
		}
	}
	for _, r := range []Required{{Files: []string{"absent"}}, {Dirs: []string{"x"}}, {CompleteDirs: []string{"x"}}, {Files: []string{"x/child"}}} {
		if _, err := Capture(root, r, fixtureLimits); err == nil {
			t.Errorf("accepted %+v", r)
		}
	}
	for _, badRoot := range []string{filepath.Join(root, "absent"), filepath.Join(root, "x")} {
		if _, err := Capture(badRoot, Required{}, fixtureLimits); err == nil {
			t.Errorf("accepted root %s", badRoot)
		}
	}
	for _, limit := range []string{"blob", "entries", "manifest"} {
		limits := fixtureLimits
		switch limit {
		case "blob":
			limits.MaxBlobBytes = 2
		case "entries":
			limits.MaxEntries = 0
		case "manifest":
			limits.MaxManifestBytes = 1
		}
		if _, err := Capture(root, Required{Files: []string{"x"}}, limits); err == nil {
			t.Error(limit)
		}
	}
	snap, err := Capture(root, Required{}, fixtureLimits)
	if err != nil || !bytes.Contains(snap.body, []byte(`"entries":[]`)) {
		t.Fatalf("empty manifest: %v, %s", err, snap.body)
	}
}
