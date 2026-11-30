package server

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io/fs"
	"regexp"
	"strconv"
	"strings"
	"unicode/utf8"
)

const emptyID = "sha256:e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"

var digestPattern = regexp.MustCompile(`^[0-9a-f]{64}$`)

func contentID(data []byte) string {
	digest := sha256.Sum256(data)
	return "sha256:" + hex.EncodeToString(digest[:])
}

func validID(id string) bool {
	digest, ok := strings.CutPrefix(id, "sha256:")
	return ok && digestPattern.MatchString(digest)
}

type entry struct {
	Complete bool   `json:"complete,omitempty"`
	Exec     bool   `json:"exec,omitempty"`
	ID       string `json:"id,omitempty"`
	Path     string `json:"path"`
	Size     *int64 `json:"size,omitempty"`
	Type     string `json:"type"`
}

type manifest struct {
	Entries []entry `json:"entries"`
	Format  string  `json:"format"`
	HashAlg string  `json:"hash_alg"`
	Version int     `json:"version"`

	id    string
	sizes map[string]int64
	files int
	bytes int64
}

func fields(dec *json.Decoder, invalid string) (map[string]json.RawMessage, error) {
	open, err := dec.Token()
	if err != nil || open != json.Delim('{') {
		return nil, problem(400, invalid)
	}
	obj := make(map[string]json.RawMessage)
	for dec.More() {
		key, err := dec.Token()
		if err != nil {
			return nil, problem(400, invalid)
		}
		name := key.(string)
		if _, exists := obj[name]; exists {
			return nil, problem(400, "manifest_invalid")
		}
		var raw json.RawMessage
		if err := dec.Decode(&raw); err != nil {
			return nil, problem(400, invalid)
		}
		obj[name] = raw
	}
	_, err = dec.Token()
	return obj, err
}

func stringField(raw json.RawMessage) string {
	var value string
	_ = json.Unmarshal(raw, &value)
	return value
}

func validPath(name string, dir bool) bool {
	if !fs.ValidPath(name) || len(name) > 4096 || (name == "." && !dir) {
		return false
	}
	if len(name) >= 2 && name[1] == ':' && (name[0] >= 'A' && name[0] <= 'Z' || name[0] >= 'a' && name[0] <= 'z') {
		return false
	}
	for _, r := range name {
		if r < 32 || r == 127 || r == '\\' || r == '\u2028' || r == '\u2029' {
			return false
		}
	}
	for part := range strings.SplitSeq(name, "/") {
		if len(part) > 255 {
			return false
		}
	}
	return true
}

func parseEntry(obj map[string]json.RawMessage, maxBlob int64) (entry, error) {
	e := entry{Type: stringField(obj["type"]), Path: stringField(obj["path"])}
	if obj["path"] == nil || (e.Type != "dir" && e.Type != "file") {
		return e, problem(400, "invalid_entry")
	}
	if !validPath(e.Path, e.Type == "dir") {
		return e, problem(400, "invalid_path")
	}
	if e.Type == "dir" {
		e.Complete = string(obj["complete"]) == "true"
		if len(obj) == 2 || (len(obj) == 3 && e.Complete) {
			return e, nil
		}
		return e, problem(400, "invalid_entry")
	}
	e.ID = stringField(obj["id"])
	size, err := strconv.ParseInt(string(obj["size"]), 10, 64)
	e.Exec = string(obj["exec"]) == "true"
	if !validID(e.ID) || err != nil || size < 0 || size > 1<<53-1 ||
		!(len(obj) == 4 || len(obj) == 5 && e.Exec) {
		return e, problem(400, "invalid_entry")
	}
	if size > maxBlob {
		return e, problem(413, "blob_too_large")
	}
	if (size == 0) != (e.ID == emptyID) {
		return e, problem(400, "size_mismatch")
	}
	e.Size = &size
	return e, nil
}

func parseManifest(body []byte, limits capabilities) (*manifest, error) {
	if int64(len(body)) > limits.MaxManifestBytes {
		return nil, problem(413, "manifest_too_large")
	}
	if !utf8.Valid(body) || !json.Valid(body) {
		return nil, problem(400, "manifest_invalid")
	}
	obj, err := fields(json.NewDecoder(bytes.NewReader(body)), "manifest_invalid")
	if err != nil {
		return nil, err
	}
	if len(obj) != 4 || obj["format"] == nil || obj["version"] == nil || obj["hash_alg"] == nil || obj["entries"] == nil {
		return nil, problem(400, "manifest_invalid")
	}
	if stringField(obj["format"]) != "sqlrs-manifest" || string(obj["version"]) != "1" {
		return nil, problem(400, "unsupported_manifest_version")
	}
	if stringField(obj["hash_alg"]) != "sha256" {
		return nil, problem(400, "unsupported_hash_alg")
	}
	dec := json.NewDecoder(bytes.NewReader(obj["entries"]))
	if open, err := dec.Token(); err != nil || open != json.Delim('[') {
		return nil, problem(400, "manifest_invalid")
	}
	m := &manifest{Format: "sqlrs-manifest", HashAlg: "sha256", Version: 1, Entries: []entry{}, sizes: make(map[string]int64)}
	filePaths := make(map[string]bool)
	var previous string
	for dec.More() {
		if len(m.Entries) >= limits.MaxEntries {
			return nil, problem(413, "manifest_too_large")
		}
		row, err := fields(dec, "invalid_entry")
		if err != nil {
			return nil, err
		}
		e, err := parseEntry(row, limits.MaxBlobBytes)
		if err != nil {
			return nil, err
		}
		if e.Path == previous {
			return nil, problem(400, "duplicate_path")
		}
		if e.Path < previous {
			return nil, problem(400, "unsorted_entries")
		}
		previous = e.Path
		for i := range e.Path {
			if e.Path[i] == '/' && filePaths[e.Path[:i]] {
				return nil, problem(400, "path_conflict")
			}
		}
		if e.Type == "file" {
			if size, exists := m.sizes[e.ID]; exists && size != *e.Size {
				return nil, problem(400, "size_mismatch")
			}
			filePaths[e.Path] = true
			m.sizes[e.ID] = *e.Size
			m.files++
			m.bytes += *e.Size
		}
		m.Entries = append(m.Entries, e)
	}
	var canon bytes.Buffer
	enc := json.NewEncoder(&canon)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(m); err != nil {
		return nil, err
	}
	if !bytes.Equal(bytes.TrimSuffix(canon.Bytes(), []byte{'\n'}), body) {
		return nil, problem(400, "manifest_not_canonical")
	}
	m.id = contentID(body)
	return m, nil
}
