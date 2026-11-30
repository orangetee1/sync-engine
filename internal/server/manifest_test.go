package server

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
)

type row = map[string]any

func idOf(data string) string { return fmt.Sprintf("sha256:%x", sha256.Sum256([]byte(data))) }

func file(name, data string) row {
	return row{"path": name, "type": "file", "id": idOf(data), "size": len(data)}
}

func wire(value any) []byte {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(value); err != nil {
		panic(err)
	}
	return bytes.TrimSuffix(buf.Bytes(), []byte{'\n'})
}

func document(entries ...row) []byte {
	if entries == nil {
		entries = []row{}
	}
	return wire(row{"entries": entries, "format": "sqlrs-manifest", "hash_alg": "sha256", "version": 1})
}

func TestManifestValidation(t *testing.T) {
	regular := file("a", "x")
	good := string(document(regular))
	repl := func(old, new string) string { return strings.Replace(good, old, new, 1) }
	cases := []struct{ name, raw, code string }{
		{"malformed", "{", "manifest_invalid"},
		{"utf8", repl(`"a"`, "\"\xff\""), "manifest_invalid"},
		{"duplicate key", repl(`"path":`, `"path":"a","path":`), "manifest_invalid"},
		{"trailing", good + "{}", "manifest_invalid"},
		{"null entries", string(wire(row{"entries": nil, "format": "sqlrs-manifest", "hash_alg": "sha256", "version": 1})), "manifest_invalid"},
		{"whitespace", good + "\n", "manifest_not_canonical"},
		{"escaped path", repl(`"a"`, `"\u0061"`), "manifest_not_canonical"},
		{"unknown field", repl(`"format":`, `"root":null,"format":`), "manifest_invalid"},
		{"missing field", repl(`,"version":1`, ""), "manifest_invalid"},
		{"version", repl(`"version":1`, `"version":2`), "unsupported_manifest_version"},
		{"algorithm", repl(`"hash_alg":"sha256"`, `"hash_alg":"other"`), "unsupported_hash_alg"},
		{"type", repl(`"type":"file"`, `"type":"link"`), "invalid_entry"},
		{"flag false", repl(`"path":`, `"exec":false,"path":`), "invalid_entry"},
		{"wrong flag", repl(`"path":`, `"complete":true,"path":`), "invalid_entry"},
		{"missing path", repl(`"path":"a",`, ""), "invalid_entry"},
		{"missing size", repl(`"size":1,`, ""), "invalid_entry"},
		{"oversized integer", repl(`"size":1`, `"size":9007199254740992`), "invalid_entry"},
		{"floating size", repl(`"size":1`, `"size":1.5`), "invalid_entry"},
		{"null size", repl(`"size":1`, `"size":null`), "invalid_entry"},
		{"uppercase ID", repl(idOf("x"), strings.ToUpper(idOf("x"))), "invalid_entry"},
		{"unexpected directory field", string(document(row{"path": "d", "type": "dir", "id": ""})), "invalid_entry"},
		{"wrong empty size", repl(`"size":1`, `"size":0`), "size_mismatch"},
		{"wrong empty digest", repl(idOf("x"), idOf("")), "size_mismatch"},
		{"inconsistent sizes", string(document(regular, row{"path": "b", "type": "file", "id": idOf("x"), "size": 2})), "size_mismatch"},
		{"unordered", string(document(file("b", ""), regular)), "unsorted_entries"},
		{"duplicate path", string(document(regular, regular)), "duplicate_path"},
		{"file ancestor", string(document(regular, file("a!", ""), file("a/b/c", ""))), "path_conflict"},
		{"root file", string(document(file(".", ""))), "invalid_path"},
	}
	for _, bad := range []string{"", "../a", "a/./b", "/a", "a//b", "a/", "a\\b", "C:x", "x\x00b", "x\n", "x\x7f", "a\u2028", "b\u2029", strings.Repeat("я", 128), strings.Repeat("a/", 2048) + "b"} {
		cases = append(cases, struct{ name, raw, code string }{fmt.Sprintf("path %q", bad[:min(12, len(bad))]), string(document(file(bad, "x"))), "invalid_path"})
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := parseManifest([]byte(tc.raw), defaults)
			var f *failure
			if !errors.As(err, &f) || f.Status != 400 || f.Code != tc.code {
				t.Fatalf("got %v, want HTTP 400 %s", err, tc.code)
			}
		})
	}
	valid := document(row{"path": ".", "type": "dir", "complete": true}, file("a/<&>", "x"), file("ёж", ""))
	m, err := parseManifest(valid, defaults)
	if err != nil || m.files != 2 || m.bytes != 1 || m.id != idOf(string(valid)) {
		t.Fatalf("valid manifest: %+v, %v", m, err)
	}
	for _, tc := range []struct {
		limit func(*capabilities)
		code  string
	}{
		{func(c *capabilities) { c.MaxManifestBytes = 1 }, "manifest_too_large"},
		{func(c *capabilities) { c.MaxEntries = 0 }, "manifest_too_large"},
		{func(c *capabilities) { c.MaxBlobBytes = 0 }, "blob_too_large"},
	} {
		limits := defaults
		tc.limit(&limits)
		_, err := parseManifest(valid, limits)
		var f *failure
		if !errors.As(err, &f) || f.Status != 413 || f.Code != tc.code {
			t.Fatalf("got %v, want HTTP 413 %s", err, tc.code)
		}
	}
}
