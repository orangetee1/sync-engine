package main

import (
	"bytes"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestIndependentVerifier(t *testing.T) {
	root := t.TempDir()
	write := func(name, value string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(root, name), []byte(value), 0644); err != nil {
			t.Fatal(err)
		}
	}
	write("query.sql", "select 1")
	want, err := inspect(root)
	if err != nil {
		t.Fatal(err)
	}
	check := func(contains string) {
		t.Helper()
		got, err := inspect(root)
		if err == nil {
			err = compare(want, got)
		}
		if err == nil || !strings.Contains(err.Error(), contains) {
			t.Fatalf("expected a difference at %s, got %v", contains, err)
		}
	}
	write("query.sql", "select 2")
	check("query.sql")
	write("query.sql", "select 1")
	write("extra", "")
	check("extra")
	if err := os.Remove(filepath.Join(root, "extra")); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(filepath.Join(root, "query.sql"), 0755); err != nil {
		t.Fatal(err)
	}
	check("query.sql")
	if err := os.Remove(filepath.Join(root, "query.sql")); err != nil {
		t.Fatal(err)
	}
	check("query.sql")
	if err := os.Symlink("absent", filepath.Join(root, "query.sql")); err != nil {
		t.Fatal(err)
	}
	check("query.sql")
}

func TestPilotMatrix(t *testing.T) {
	var out bytes.Buffer
	if err := run(&out, "unix", 1); err != nil {
		t.Fatal(err)
	}
	d := json.NewDecoder(&out)
	var meta map[string]any
	if err := d.Decode(&meta); err != nil || meta["transport"] != "unix" {
		t.Fatal(meta, err)
	}
	type expected struct {
		rounds int
		bytes  int64
	}
	want := map[string]map[string]expected{
		"full":     {"cold": {1, 1409660}, "unchanged": {1, 1409660}, "edited": {1, 1409661}},
		"demand":   {"cold": {409, 1409660}, "unchanged": {5, 0}, "edited": {7, 5025}},
		"manifest": {"cold": {4, 1409660}, "unchanged": {2, 0}, "edited": {4, 5025}},
	}
	for i := 0; i < 9; i++ {
		var r result
		if err := d.Decode(&r); err != nil {
			t.Fatal(err)
		}
		e, ok := want[r.Strategy][r.Scenario]
		if !ok || r.Check != "PASS" || r.InputID != r.OutputID || r.Rounds != e.rounds || r.Payload != e.bytes || r.Ready <= 0 {
			t.Fatalf("%s/%s: %v, rounds %d, file bytes %d", r.Strategy, r.Scenario, r.Check, r.Rounds, r.Payload)
		}
		delete(want[r.Strategy], r.Scenario)
		if r.Strategy == "manifest" {
			c := r.Trace[0]
			if c.Path != capabilitiesPath || c.Method != "GET" || c.Status != 200 || c.Elapsed <= 0 || c.Elapsed >= r.Ready || c.Up <= 0 || c.Down <= 0 {
				t.Fatal(c)
			}
			if r.Scenario == "unchanged" && (!strings.Contains(r.Trace[1].Path, "/negotiate?") || r.Trace[1].RequestBody != 0) {
				t.Fatal(r.Trace[1])
			}
		}
	}
	var extra json.RawMessage
	if err := d.Decode(&extra); err != io.EOF {
		t.Fatalf("extra row: %s (%v)", extra, err)
	}
}
