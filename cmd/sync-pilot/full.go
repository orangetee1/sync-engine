package main

import (
	"archive/tar"
	"bytes"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
)

type baselines struct{ envs, blobs string }
type published struct {
	EnvID string `json:"env_id"`
	Bytes int64  `json:"bytes"`
}

func (s baselines) publish(build func(string) (int64, error)) (published, error) {
	stage, err := os.MkdirTemp(s.envs, "stage-")
	if err != nil {
		return published{}, err
	}
	defer os.RemoveAll(stage)
	size, err := build(stage)
	if err != nil {
		return published{}, err
	}
	var nonce [16]byte
	rand.Read(nonce[:])
	id := fmt.Sprintf("env-%x", nonce)
	dest := filepath.Join(s.envs, id)
	if err = os.Rename(stage, dest); err != nil {
		return published{}, err
	}
	return published{id, size}, nil
}

type endpoint func(*http.Request) (int, any, error)

func handle(fn endpoint) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		status, data, err := fn(r)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if data == nil {
			w.WriteHeader(status)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(data)
	}
}

func exchangeHTTP(client *http.Client, method, route, media string, data io.Reader, result any, allowed ...int) (int, error) {
	req, err := http.NewRequest(method, baseURL+route, data)
	if err != nil {
		return 0, err
	}
	req.Header.Set("Accept-Encoding", "identity")
	req.Header.Set("Authorization", "Bearer "+pilotToken)
	req.Header.Set("Content-Type", media)
	resp, err := client.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return resp.StatusCode, err
	}
	for _, status := range allowed {
		if status == resp.StatusCode {
			if result != nil {
				err = json.Unmarshal(body, result)
			}
			return status, err
		}
	}
	return resp.StatusCode, fmt.Errorf("%s %s: %s: %.240s", method, route, resp.Status, body)
}

func fullUpload(client *http.Client, root string) (string, error) {
	var archive bytes.Buffer
	w := tar.NewWriter(&archive)
	err := fs.WalkDir(os.DirFS(root), ".", func(name string, d fs.DirEntry, err error) error {
		if err != nil || name == "." {
			return err
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		h, err := tar.FileInfoHeader(info, "")
		if err != nil {
			return err
		}
		h.Name = name
		if err = w.WriteHeader(h); err != nil || d.IsDir() {
			return err
		}
		f, err := os.Open(filepath.Join(root, name))
		if err != nil {
			return err
		}
		defer f.Close()
		_, err = io.Copy(w, f)
		return err
	})
	if err != nil {
		return "", err
	}
	if err := w.Close(); err != nil {
		return "", err
	}
	var result published
	_, err = exchangeHTTP(client, http.MethodPost, fullPath, "application/x-tar", &archive, &result, 201)
	return result.EnvID, err
}

func (s baselines) full(r *http.Request) (int, any, error) {
	result, err := s.publish(func(stage string) (int64, error) {
		t := tar.NewReader(r.Body)
		var total int64
		for {
			h, err := t.Next()
			if err == io.EOF {
				return total, nil
			}
			if err != nil {
				return 0, err
			}
			if !fs.ValidPath(h.Name) || h.Name == "." {
				return 0, fmt.Errorf("invalid tar path %q", h.Name)
			}
			dest := filepath.Join(stage, h.Name)
			switch h.Typeflag {
			case tar.TypeDir:
				err = os.Mkdir(dest, 0755)
			case tar.TypeReg:
				var f *os.File
				f, err = os.OpenFile(dest, os.O_CREATE|os.O_EXCL|os.O_WRONLY, fs.FileMode(h.Mode)&0777)
				if err == nil {
					var n int64
					n, err = io.Copy(f, t)
					closeErr := f.Close()
					if err == nil {
						err = closeErr
					}
					total += n
				}
			default:
				return 0, fmt.Errorf("unsupported tar entry %q", h.Name)
			}
			if err != nil {
				return 0, err
			}
		}
	})
	return http.StatusCreated, result, err
}
