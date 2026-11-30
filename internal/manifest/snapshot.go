package manifest

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
)

type Limits struct {
	MaxManifestBytes int64 `json:"max_manifest_bytes"`
	MaxEntries       int64 `json:"max_entries"`
	MaxBlobBytes     int64 `json:"max_blob_bytes"`
	MaxBatchBytes    int64 `json:"max_batch_bytes"`
}

type Snapshot struct {
	body    []byte
	id      string
	objects map[string][]byte
	files   int64
	bytes   int64
}

type entry struct {
	Complete bool   `json:"complete,omitempty"`
	Exec     bool   `json:"exec,omitempty"`
	ID       string `json:"id,omitempty"`
	Path     string `json:"path"`
	Size     *int64 `json:"size,omitempty"`
	Type     string `json:"type"`
}

type capture struct {
	root    location
	limits  Limits
	entries map[string]entry
	snap    Snapshot
}

func contentID(data []byte) string { return fmt.Sprintf("sha256:%x", sha256.Sum256(data)) }

func Capture(root string, required Required, limits Limits) (*Snapshot, error) {
	abs, err := filepath.Abs(root)
	if err != nil {
		return nil, err
	}
	resolved, err := filepath.EvalSymlinks(abs)
	if err != nil {
		return nil, err
	}
	top, err := locate(resolved)
	if err != nil {
		return nil, err
	}
	if !top.info.IsDir() {
		return nil, fmt.Errorf("input root %q must be a directory", root)
	}
	c := capture{root: top, limits: limits, entries: make(map[string]entry)}
	c.snap.objects = make(map[string][]byte)
	for _, name := range required.Files {
		if err := c.add(name, "file", false); err != nil {
			return nil, err
		}
	}
	for _, name := range required.Dirs {
		if err := c.add(name, "dir", false); err != nil {
			return nil, err
		}
	}
	for _, name := range required.CompleteDirs {
		if err := c.add(name, "dir", true); err != nil {
			return nil, err
		}
	}
	entries := slices.SortedFunc(maps.Values(c.entries), func(a, b entry) int {
		return strings.Compare(a.Path, b.Path)
	})
	c.snap.body = canonicalManifest(entries)
	if int64(len(c.snap.body)) > limits.MaxManifestBytes {
		return nil, fmt.Errorf("manifest_too_large: %d bytes", len(c.snap.body))
	}
	c.snap.id = contentID(c.snap.body)
	return &c.snap, nil
}

func (c *capture) add(name, kind string, complete bool) error {
	if err := validatePath(name, kind == "dir"); err != nil {
		return err
	}
	prior, exists := c.entries[name]
	if exists {
		if kind != "" && prior.Type != kind {
			return fmt.Errorf("conflicting type for %q", name)
		}
		if !complete || prior.Complete {
			return nil
		}
	} else if int64(len(c.entries)) >= c.limits.MaxEntries {
		return fmt.Errorf("manifest_too_large: entry limit %d", c.limits.MaxEntries)
	}
	loc, err := c.root.resolve(name)
	if err != nil {
		return err
	}
	switch {
	case loc.info.IsDir() && kind != "file":
		c.entries[name] = entry{Path: name, Type: "dir", Complete: complete}
		if complete {
			children, err := os.ReadDir(loc.path)
			if err != nil {
				return err
			}
			for _, child := range children {
				if err := c.add(path.Join(name, child.Name()), "", false); err != nil {
					return err
				}
			}
		}
	case loc.info.Mode().IsRegular() && kind != "dir":
		size := loc.info.Size()
		if size > min(c.limits.MaxBlobBytes, 1<<53-1) {
			return fmt.Errorf("blob_too_large: %q (%d bytes)", name, size)
		}
		data, err := os.ReadFile(loc.path)
		if err != nil {
			return err
		}
		if int64(len(data)) != size {
			return fmt.Errorf("size changed during capture of %q", name)
		}
		id := contentID(data)
		c.snap.objects[id] = data
		c.entries[name] = entry{ID: id, Path: name, Size: &size, Type: "file", Exec: loc.info.Mode()&0100 != 0}
		c.snap.files++
		c.snap.bytes += size
	default:
		return fmt.Errorf("invalid entry type for %q (%s)", name, loc.info.Mode())
	}
	return nil
}

func canonicalManifest(entries []entry) []byte {
	if entries == nil {
		entries = []entry{}
	}
	doc := struct {
		Entries []entry `json:"entries"`
		Format  string  `json:"format"`
		HashAlg string  `json:"hash_alg"`
		Version int     `json:"version"`
	}{entries, "sqlrs-manifest", "sha256", 1}
	var buf bytes.Buffer
	encoder := json.NewEncoder(&buf)
	encoder.SetEscapeHTML(false)
	_ = encoder.Encode(doc)
	return bytes.TrimSuffix(buf.Bytes(), []byte{'\n'})
}
