package main

import (
	"bytes"
	"crypto/sha256"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
)

const editPath = "db/sql/0100-seed-orders_100.sql"

//go:embed gen_liquibase.py
var generator string

type node struct {
	Dir    bool   `json:"dir,omitempty"`
	Exec   bool   `json:"exec,omitempty"`
	Bytes  int64  `json:"size,omitempty"`
	Digest string `json:"sha256,omitempty"`
}
type tree map[string]node

func inspect(root string) (tree, error) {
	info, err := os.Lstat(root)
	if err != nil {
		return nil, err
	}
	if !info.IsDir() {
		return nil, fmt.Errorf("%s is not a directory", root)
	}
	state := make(tree)
	err = fs.WalkDir(os.DirFS(root), ".", func(name string, d fs.DirEntry, err error) error {
		if err != nil || name == "." {
			return err
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		switch {
		case info.IsDir():
			state[name] = node{Dir: true}
		case info.Mode().IsRegular():
			b, err := os.ReadFile(filepath.Join(root, name))
			if err != nil {
				return err
			}
			state[name] = node{Exec: info.Mode()&0100 != 0, Bytes: int64(len(b)), Digest: fmt.Sprintf("%x", sha256.Sum256(b))}
		default:
			return fmt.Errorf("unsupported entry %s (%s)", name, info.Mode().Type())
		}
		return nil
	})
	return state, err
}

func compare(want, got tree) error {
	for name, n := range want {
		m, ok := got[name]
		if !ok {
			return fmt.Errorf("missing path %s", name)
		}
		if n != m {
			return fmt.Errorf("mismatch at %s: expected %+v, got %+v", name, n, m)
		}
	}
	for name := range got {
		if _, ok := want[name]; !ok {
			return fmt.Errorf("extra path %s", name)
		}
	}
	return nil
}

func (t tree) id() string {
	data, err := json.Marshal(t)
	if err != nil {
		panic(err)
	}
	return fmt.Sprintf("sha256:%x", sha256.Sum256(data))
}

type fixture struct {
	path     string
	expected tree
	id       string
}

func fixtures(work string) ([2]fixture, error) {
	var pair [2]fixture
	base, edit := filepath.Join(work, "base"), filepath.Join(work, "edit")
	if out, err := exec.Command("python3", "-I", "-c", generator, base).CombinedOutput(); err != nil {
		return pair, fmt.Errorf("E2 generator: %w: %s", err, out)
	}
	if err := os.CopyFS(edit, os.DirFS(base)); err != nil {
		return pair, err
	}
	name := filepath.Join(edit, editPath)
	data, err := os.ReadFile(name)
	if err != nil {
		return pair, err
	}
	lines := bytes.Split(data, []byte("\n"))
	if len(lines) < 10 || !bytes.HasPrefix(lines[9], []byte("INSERT INTO")) {
		return pair, errors.New("unexpected E2 edit target")
	}
	lines[9] = bytes.Replace(lines[9], []byte("INSERT INTO"), []byte("INSERT  INTO"), 1)
	if err := os.WriteFile(name, bytes.Join(lines, []byte("\n")), 0644); err != nil {
		return pair, err
	}
	for i, root := range []string{base, edit} {
		t, err := inspect(root)
		if err != nil {
			return pair, err
		}
		files := 0
		var size int64
		for _, n := range t {
			if !n.Dir {
				files++
				size += n.Bytes
			}
		}
		if files != 401 || size != 1409660+int64(i) {
			return pair, fmt.Errorf("unexpected E2 input: %d files, %d bytes", files, size)
		}
		pair[i] = fixture{root, t, t.id()}
	}
	expectedEdit := maps.Clone(pair[0].expected)
	original, edited := expectedEdit[editPath], pair[1].expected[editPath]
	if edited.Bytes != original.Bytes+1 || edited.Digest == original.Digest || edited.Exec != original.Exec {
		return pair, errors.New("E2 edit must change exactly one SQL file by one byte")
	}
	expectedEdit[editPath] = edited
	if err := compare(expectedEdit, pair[1].expected); err != nil {
		return pair, fmt.Errorf("unexpected E2 differences: %w", err)
	}
	return pair, nil
}

func verify(f fixture, published string) (string, error) {
	src, err := inspect(f.path)
	if err != nil {
		return "", err
	}
	if err := compare(f.expected, src); err != nil {
		return "", fmt.Errorf("source changed: %w", err)
	}
	got, err := inspect(published)
	if err != nil {
		return "", err
	}
	return got.id(), compare(src, got)
}
