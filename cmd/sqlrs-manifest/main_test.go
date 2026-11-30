package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestCommand(t *testing.T) {
	root := t.TempDir()
	required := filepath.Join(root, "input.json")
	if err := os.WriteFile(required, []byte(`{"files":[],"dirs":[],"complete_dirs":[]}`), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("SQLRS_TOKEN", "example")
	var mid string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer example" {
			t.Error("token missing")
		}
		switch r.URL.Path {
		case "/bench/v1/source-capabilities":
			fmt.Fprint(w, `{"hash_algs":["sha256"],"content_encodings":["identity"],"lease_seconds":1,"max_manifest_bytes":4096,"max_entries":0,"max_blob_bytes":0,"max_batch_bytes":0}`)
		case "/bench/v1/source-manifests":
			b, _ := io.ReadAll(r.Body)
			mid = fmt.Sprintf("sha256:%x", sha256.Sum256(b))
			w.WriteHeader(201)
			fmt.Fprintf(w, `{"env_id":"e","manifest_id":%q,"missing":[],"missing_bytes":0,"lease_seconds":1}`, mid)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	args := []string{"--server", srv.URL + "/bench/", "--root", root, "--required", required}
	var out, diagnostic bytes.Buffer
	if code := run(context.Background(), args, &out, &diagnostic); code != 0 {
		t.Fatalf("exit %d: %s", code, &diagnostic)
	}
	var result map[string]string
	if err := json.Unmarshal(out.Bytes(), &result); err != nil || len(result) != 2 || result["env_id"] != "e" || result["manifest_id"] != mid || diagnostic.Len() != 0 {
		t.Error(out.String(), diagnostic.String())
	}
	for _, bad := range [][]string{
		nil, {"--unknown"}, append(append([]string{}, args...), "excess"),
		{"--root", root, "--server", "http://host", "--required", required + "-absent"},
		{"--root", root, "--server", "bad", "--required", required}, append(args, "--known-mid", "invalid"),
	} {
		out.Reset()
		diagnostic.Reset()
		if code := run(t.Context(), bad, &out, &diagnostic); code == 0 || out.Len() != 0 || diagnostic.Len() == 0 {
			t.Errorf("%v: %d, %s, %s", bad, code, &out, &diagnostic)
		}
	}
	out.Reset()
	diagnostic.Reset()
	if code := run(t.Context(), []string{"--help"}, &out, &diagnostic); code != 0 || !strings.Contains(diagnostic.String()+out.String(), "--required") {
		t.Errorf("help: %d %s %s", code, &out, &diagnostic)
	}
}

func TestProcessExit(t *testing.T) {
	if os.Getenv("SQLRS_MANIFEST_TEST_ENTRY") == "1" {
		os.Args = []string{"sqlrs-manifest"}
		main()
		return
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestProcessExit$")
	cmd.Env = append(os.Environ(), "SQLRS_MANIFEST_TEST_ENTRY=1")
	output, err := cmd.CombinedOutput()
	if err == nil || !strings.Contains(string(output), "--server") {
		t.Fatalf("process exit %v: %s", err, output)
	}
}
