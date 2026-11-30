package main

import (
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func TestServerCredentials(t *testing.T) {
	t.Setenv("SQLRS_TOKEN", "")
	if _, err := credentials(""); err == nil {
		t.Fatal("configured no authenticated user")
	}
	t.Setenv("SQLRS_TOKEN", "local-token")
	got, err := credentials("")
	if err != nil || !reflect.DeepEqual(got, map[string]string{"local": "local-token"}) {
		t.Fatal("failed to configure local user", err)
	}
	file := filepath.Join(t.TempDir(), "users.json")
	if _, err := credentials(file); err == nil {
		t.Fatal("missing user file accepted")
	}
	if err := os.WriteFile(file, []byte("invalid"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := credentials(file); err == nil {
		t.Fatal("invalid user file accepted")
	}
	if err := os.WriteFile(file, []byte(`{"one":"token-1","two":"token-2"}`), 0600); err != nil {
		t.Fatal(err)
	}
	got, err = credentials(file)
	if err != nil || !reflect.DeepEqual(got, map[string]string{"one": "token-1", "two": "token-2"}) {
		t.Fatal("failed to load named users", err)
	}
}
