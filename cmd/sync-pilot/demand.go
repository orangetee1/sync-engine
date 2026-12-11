package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
)

const preparePath = "/v1/prepare-jobs"
const putPrefix = "/v1/source-blobs/sha256/"
const master = "db/master.xml"

type dirEntry struct {
	Name string `json:"name"`
	Kind string `json:"kind"`
}
type listing struct {
	Entries  []dirEntry `json:"entries"`
	Complete bool       `json:"complete"`
}
type sourceManifest struct {
	Workspace map[string]string  `json:"workspace_ref"`
	Files     map[string]string  `json:"files,omitempty"`
	Dirs      map[string]listing `json:"directories,omitempty"`
}
type prepare struct {
	Kind     string         `json:"prepare_kind"`
	Image    string         `json:"image_id"`
	PsqlArgs []string       `json:"psql_args"`
	Args     []string       `json:"liquibase_args"`
	Manifest sourceManifest `json:"source_manifest"`
}
type requestedEntry struct {
	Path string `json:"path"`
	Kind string `json:"kind"`
}
type requestedBlob struct {
	Path string `json:"path"`
	Hash string `json:"hash"`
}
type missingInputs struct {
	Code    string           `json:"code"`
	Entries []requestedEntry `json:"missing_manifest_entries,omitempty"`
	Blobs   []requestedBlob  `json:"missing_blobs,omitempty"`
}

func contentID(data []byte) string { return fmt.Sprintf("sha256:%x", sha256.Sum256(data)) }

func demandUpload(client *http.Client, root string) (string, error) {
	src := os.DirFS(root)
	m := sourceManifest{Workspace: map[string]string{"root_id": "e2", "root_path": "/workspace/e2", "work_dir": "/workspace/e2"},
		Files: make(map[string]string), Dirs: make(map[string]listing)}
	uploaded := make(map[string]bool)
	for round := 0; ; round++ {
		data, err := json.Marshal(prepare{"lb", "pilot/postgres", []string{}, []string{"--changelog-file=" + master, "update"}, m})
		if err != nil {
			return "", err
		}
		var answer struct {
			missingInputs
			published
		}
		status, err := exchangeHTTP(client, http.MethodPost, preparePath, "application/json", bytes.NewReader(data), &answer, 409, 201)
		if err != nil || status == 201 {
			return answer.EnvID, err
		}
		if answer.Code != "source_inputs_missing" || round >= 8 {
			return "", fmt.Errorf("demand-driven round %d: %s", round+1, answer.Code)
		}
		before := len(m.Files) + len(m.Dirs) + len(uploaded)
		for _, entry := range answer.Entries {
			switch entry.Kind {
			case "file_hash":
				b, err := fs.ReadFile(src, entry.Path)
				if err != nil {
					return "", err
				}
				m.Files[entry.Path] = contentID(b)
			case "directory_listing":
				items, err := fs.ReadDir(src, entry.Path)
				if err != nil {
					return "", err
				}
				list := listing{Complete: true, Entries: make([]dirEntry, 0, len(items))}
				for _, item := range items {
					kind := "file"
					if item.IsDir() {
						kind = "directory"
					}
					list.Entries = append(list.Entries, dirEntry{item.Name(), kind})
				}
				m.Dirs[entry.Path] = list
			default:
				return "", fmt.Errorf("unknown entry kind %q", entry.Kind)
			}
		}
		sort.Slice(answer.Blobs, func(i, j int) bool {
			a, b := answer.Blobs[i], answer.Blobs[j]
			if a.Hash == b.Hash {
				return a.Path < b.Path
			}
			return a.Hash < b.Hash
		})
		for _, blob := range answer.Blobs {
			b, err := fs.ReadFile(src, blob.Path)
			if err != nil {
				return "", err
			}
			if contentID(b) != blob.Hash || m.Files[blob.Path] != blob.Hash {
				return "", fmt.Errorf("content changed: %s", blob.Path)
			}
			if uploaded[blob.Hash] {
				continue
			}
			body := struct{ io.Reader }{bytes.NewReader(b)}
			_, err = exchangeHTTP(client, http.MethodPut, putPrefix+strings.TrimPrefix(blob.Hash, "sha256:"), "application/octet-stream", body, nil, 204)
			if err != nil {
				return "", err
			}
			uploaded[blob.Hash] = true
		}
		if before == len(m.Files)+len(m.Dirs)+len(uploaded) {
			return "", errors.New("source sync made no progress")
		}
	}
}

func (s baselines) putBlob(r *http.Request) (int, any, error) {
	b, err := io.ReadAll(r.Body)
	if err != nil {
		return 0, nil, err
	}
	digest := strings.TrimPrefix(contentID(b), "sha256:")
	if digest != r.PathValue("digest") {
		return 0, nil, errors.New("blob digest mismatch")
	}
	return 204, nil, os.WriteFile(filepath.Join(s.blobs, digest), b, 0600)
}

type discovery struct {
	cas     string
	m       sourceManifest
	missing missingInputs
	files   map[string]string
	dirs    []string
}

func (d *discovery) file(name string) (string, error) {
	if !fs.ValidPath(name) || name == "." {
		return "", fmt.Errorf("invalid input path %q", name)
	}
	id, ok := d.m.Files[name]
	if !ok {
		d.missing.Entries = append(d.missing.Entries, requestedEntry{name, "file_hash"})
		return "", nil
	}
	digest, ok := strings.CutPrefix(id, "sha256:")
	raw, err := hex.DecodeString(digest)
	if !ok || err != nil || len(raw) != sha256.Size {
		return "", fmt.Errorf("invalid content id for %s", name)
	}
	cached := filepath.Join(d.cas, digest)
	if _, err := os.Stat(cached); errors.Is(err, fs.ErrNotExist) {
		d.missing.Blobs = append(d.missing.Blobs, requestedBlob{name, id})
		return "", nil
	} else if err != nil {
		return "", err
	}
	d.files[name] = cached
	return cached, nil
}

type changelog struct {
	IncludeAll []struct {
		Path string `xml:"path,attr"`
	} `xml:"includeAll"`
	SQL []struct {
		Path string `xml:"path,attr"`
	} `xml:"changeSet>sqlFile"`
}

func readLog(file string) (changelog, error) {
	var doc changelog
	data, err := os.ReadFile(file)
	if err == nil {
		err = xml.Unmarshal(data, &doc)
	}
	return doc, err
}

func (d *discovery) scan() error {
	cached, err := d.file(master)
	if err != nil || cached == "" {
		return err
	}
	doc, err := readLog(cached)
	if err != nil {
		return err
	}
	for _, inc := range doc.IncludeAll {
		dir := path.Join(path.Dir(master), inc.Path)
		if !fs.ValidPath(dir) {
			return fmt.Errorf("invalid includeAll %q", dir)
		}
		d.dirs = append(d.dirs, dir)
		list, ok := d.m.Dirs[dir]
		if !ok {
			d.missing.Entries = append(d.missing.Entries, requestedEntry{dir, "directory_listing"})
			continue
		}
		if !list.Complete {
			return fmt.Errorf("incomplete listing for %s", dir)
		}
		for _, entry := range list.Entries {
			if entry.Kind != "file" || path.Base(entry.Name) != entry.Name {
				return fmt.Errorf("unexpected E2 entry %q", entry.Name)
			}
			name := path.Join(dir, entry.Name)
			cached, err := d.file(name)
			if err != nil {
				return err
			}
			if cached == "" {
				continue
			}
			child, err := readLog(cached)
			if err != nil {
				return err
			}
			for _, sql := range child.SQL {
				if _, err := d.file(path.Join(path.Dir(name), sql.Path)); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func (s baselines) demand(r *http.Request) (int, any, error) {
	var req prepare
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		return 0, nil, err
	}
	d := discovery{cas: s.blobs, m: req.Manifest, files: make(map[string]string)}
	if err := d.scan(); err != nil {
		return 0, nil, err
	}
	if len(d.missing.Entries)+len(d.missing.Blobs) > 0 {
		d.missing.Code = "source_inputs_missing"
		return 409, d.missing, nil
	}
	result, err := s.publish(func(stage string) (int64, error) {
		var total int64
		for _, dir := range d.dirs {
			if err := os.MkdirAll(filepath.Join(stage, dir), 0755); err != nil {
				return 0, err
			}
		}
		for name, cached := range d.files {
			data, err := os.ReadFile(cached)
			if err != nil {
				return 0, err
			}
			if contentID(data) != d.m.Files[name] {
				return 0, fmt.Errorf("corrupt cached file %s", name)
			}
			dest := filepath.Join(stage, name)
			if err := os.MkdirAll(filepath.Dir(dest), 0755); err != nil {
				return 0, err
			}
			if err := os.WriteFile(dest, data, 0644); err != nil {
				return 0, err
			}
			total += int64(len(data))
		}
		return total, nil
	})
	return 201, result, err
}
