package manifest

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"regexp"
	"slices"
	"strings"
	"testing"
)

const (
	standardCaps = `{"hash_algs":["sha256"],"content_encodings":["identity"],"lease_seconds":3600,"max_manifest_bytes":16777216,"max_entries":100000,"max_blob_bytes":1048576,"max_batch_bytes":4194304}`
	capPath      = "/v1/source-capabilities"
	fullPath     = "/v1/source-manifests?materialize=if_complete"
	batchPath    = "/v1/source-blobs/batch"
	envPath      = "/v1/source-environments"
)

var uuidPattern = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)

type exchange struct {
	path   string
	status int
	body   string
	check  func(*http.Request, []byte)
	lost   bool
	newID  bool
}

func reply(path string, status int, body string) exchange {
	return exchange{path: path, status: status, body: body}
}

type scenario struct {
	t        *testing.T
	root     string
	required Required
	snap     *Snapshot
	ids      []string
	known    string
	steps    []exchange
}

func setup(t *testing.T) *scenario {
	t.Helper()
	s := &scenario{t: t, root: t.TempDir(), required: Required{Files: []string{"a", "b", "c"}}}
	for i, name := range s.required.Files {
		putFile(t, s.root, name, strings.Repeat(name, i+1))
	}
	var err error
	s.snap, err = Capture(s.root, s.required, fixtureLimits)
	if err != nil {
		t.Fatal(err)
	}
	for key := range s.snap.objects {
		s.ids = append(s.ids, key)
	}
	slices.Sort(s.ids)
	s.steps = []exchange{reply(capPath, 200, standardCaps)}
	return s
}

func (s *scenario) byID() string {
	return "/v1/source-manifests/sha256/" + s.snap.id[7:] + "/negotiate"
}
func (s *scenario) missing(ids []string) string {
	n := 0
	for _, id := range ids {
		n += len(s.snap.objects[id])
	}
	data, _ := json.Marshal(map[string]any{"manifest_id": s.snap.id, "missing": ids, "missing_bytes": n, "lease_seconds": 3600})
	return string(data)
}
func (s *scenario) negotiate(ids []string) {
	s.steps = append(s.steps, reply(fullPath, 200, s.missing(ids)))
}
func (s *scenario) batch(ids []string, status int, body string) exchange {
	step := reply(batchPath, status, body)
	step.check = func(r *http.Request, b []byte) {
		if r.Method != "POST" || r.Header.Get("Content-Type") != "application/vnd.sqlrs.blob-batch.v1" || r.ContentLength != int64(len(b)) {
			s.t.Error("bad batch headers")
		}
		for _, id := range ids {
			data := s.snap.objects[id]
			if len(b) < 40+len(data) || hex.EncodeToString(b[:32]) != id[7:] || binary.BigEndian.Uint64(b[32:40]) != uint64(len(data)) || !bytes.Equal(b[40:40+len(data)], data) {
				s.t.Errorf("invalid frame for %s", id)
				return
			}
			b = b[40+len(data):]
		}
		if len(b) > 0 {
			s.t.Error("unexpected batch tail")
		}
	}
	return step
}
func (s *scenario) put(id string) exchange {
	step := reply("/v1/source-blobs/sha256/"+id[7:], 204, "")
	step.check = func(r *http.Request, b []byte) {
		if r.Method != "PUT" || r.Header.Get("Content-Type") != "application/octet-stream" || !bytes.Equal(b, s.snap.objects[id]) {
			s.t.Error("invalid single PUT")
		}
	}
	return step
}
func (s *scenario) finish() {
	s.steps = append(s.steps, reply(envPath, 201, `{"env_id":"ready","files":3,"bytes":6}`))
}

func (s *scenario) run(wantErr bool) {
	t := s.t
	t.Helper()
	n := 0
	var uuid string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if n >= len(s.steps) {
			t.Errorf("unexpected request %s", r.URL)
			w.WriteHeader(500)
			return
		}
		step := s.steps[n]
		n++
		if r.URL.RequestURI() != step.path {
			t.Errorf("step %d: %s, want %s", n, r.URL, step.path)
		}
		if step.path != capPath {
			got := r.Header.Get("Delivery-Id")
			if !uuidPattern.MatchString(got) || (uuid != "" && (uuid != got) != step.newID) {
				t.Errorf("step %d: UUID %q after %q", n, got, uuid)
			}
			uuid = got
		}
		b, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
		}
		if step.check != nil {
			step.check(r, b)
		}
		if step.lost {
			w.Header().Set("Content-Length", "9999")
		}
		w.WriteHeader(step.status)
		fmt.Fprint(w, step.body)
	}))
	defer srv.Close()
	client, err := NewClient(srv.URL, "")
	if err != nil {
		t.Fatal(err)
	}
	got, err := client.Deliver(t.Context(), s.root, s.required, s.known)
	if (err != nil) != wantErr || (!wantErr && (got.EnvID != "ready" || got.ManifestID != s.snap.id)) {
		t.Fatalf("result %+v, err %v", got, err)
	}
	if n != len(s.steps) {
		t.Fatalf("got %d/%d requests, err %v", n, len(s.steps), err)
	}
}

func TestDeliveryRecovery(t *testing.T) {
	t.Run("partial batch after source edit", func(t *testing.T) {
		s := setup(t)
		s.negotiate(s.ids)
		s.steps[1].check = func(*http.Request, []byte) {
			for _, name := range s.required.Files {
				putFile(t, s.root, name, "changed")
			}
		}
		failed := s.ids[1]
		s.steps = append(s.steps, s.batch(s.ids, 200, fmt.Sprintf(`{"stored":2,"failed":[{"id":%q,"code":"digest_mismatch"}]}`, failed)), s.batch([]string{failed}, 200, `{"stored":1}`))
		s.finish()
		s.run(false)
	})
	t.Run("lost upload and publication", func(t *testing.T) {
		s := setup(t)
		s.negotiate(s.ids)
		dropped := s.batch(s.ids, 200, `{"stored":3}`)
		dropped.lost = true
		mat := reply(envPath, 201, `{"env_id":"ready","files":3,"bytes":6}`)
		mat.lost = true
		s.steps = append(s.steps, dropped, reply(s.byID(), 200, s.missing([]string{})), mat)
		s.finish()
		s.run(false)
	})
	t.Run("unknown manifest then expires on upload", func(t *testing.T) {
		s := setup(t)
		s.known = s.snap.id
		s.steps = append(s.steps, reply(s.byID()+"?materialize=if_complete", 404, `{"code":"manifest_unknown"}`))
		s.negotiate(s.ids)
		restarted := reply(s.byID()+"?materialize=if_complete", 200, s.missing(s.ids[1:]))
		restarted.newID = true
		s.steps = append(s.steps, s.batch(s.ids, 410, `{"code":"lease_expired"}`), restarted, s.batch(s.ids[1:], 200, `{"stored":2}`))
		s.finish()
		s.run(false)
	})
	t.Run("repair missing at publication", func(t *testing.T) {
		s := setup(t)
		s.negotiate(s.ids[:1])
		s.steps = append(s.steps, s.batch(s.ids[:1], 200, `{"stored":1}`), reply(envPath, 409, fmt.Sprintf(`{"code":"blobs_missing","manifest_id":%q,"missing":[%q]}`, s.snap.id, s.ids[2])), s.batch(s.ids[2:], 200, `{"stored":1}`))
		s.finish()
		s.run(false)
	})
	t.Run("three repairs maximum", func(t *testing.T) {
		s := setup(t)
		s.negotiate([]string{})
		miss := reply(envPath, 409, fmt.Sprintf(`{"code":"blobs_missing","manifest_id":%q,"missing":[%q]}`, s.snap.id, s.ids[0]))
		for range 3 {
			s.steps = append(s.steps, miss, s.batch(s.ids[:1], 200, `{"stored":1}`))
		}
		s.steps = append(s.steps, miss)
		s.run(true)
	})
	t.Run("lost auto publication", func(t *testing.T) {
		s := setup(t)
		s.known = s.snap.id
		ready := reply(s.byID()+"?materialize=if_complete", 201, strings.TrimSuffix(s.missing([]string{}), "}")+`,"env_id":"ready"}`)
		drop := ready
		drop.lost = true
		s.steps = append(s.steps, drop, ready)
		s.run(false)
	})
}

func TestBatchBoundaries(t *testing.T) {
	for _, limit := range []int{0, 40, 41, 42, 43, 85, 86, 126} {
		t.Run(fmt.Sprint(limit), func(t *testing.T) {
			s := setup(t)
			s.steps[0].body = strings.ReplaceAll(standardCaps, "4194304", fmt.Sprint(limit))
			s.negotiate(s.ids)
			var group []string
			size := 0
			flush := func() {
				if len(group) > 0 {
					s.steps = append(s.steps, s.batch(group, 200, fmt.Sprintf(`{"stored":%d}`, len(group))))
					group = nil
					size = 0
				}
			}
			for _, id := range s.ids {
				n := 40 + len(s.snap.objects[id])
				if size+n > limit {
					flush()
				}
				if n > limit {
					s.steps = append(s.steps, s.put(id))
					continue
				}
				group = append(group, id)
				size += n
			}
			flush()
			s.finish()
			s.run(false)
		})
	}
	t.Run("server lowers batch limit", func(t *testing.T) {
		s := setup(t)
		ids := s.ids[:2]
		s.negotiate(ids)
		s.steps = append(s.steps, s.batch(ids, 413, `{"code":"batch_too_large"}`), s.batch(ids[:1], 413, `{"code":"batch_too_large"}`), s.put(ids[0]), s.batch(ids[1:], 200, `{"stored":1}`))
		s.finish()
		s.run(false)
	})
}

func TestInvalidProtocolReplies(t *testing.T) {
	for _, mutate := range []func(*scenario) string{
		func(s *scenario) string { return strings.Replace(s.missing(s.ids), s.snap.id, s.ids[0], 1) },
		func(s *scenario) string {
			return strings.Replace(s.missing(s.ids), `"missing_bytes":6`, `"missing_bytes":9`, 1)
		},
		func(s *scenario) string { return s.missing([]string{s.ids[1], s.ids[0]}) },
		func(s *scenario) string { return s.missing([]string{s.ids[0], s.ids[0]}) },
		func(s *scenario) string { return s.missing([]string{"sha256:" + strings.Repeat("0", 64)}) },
		func(s *scenario) string {
			return s.missing([]string{"sha256:e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"})
		},
		func(s *scenario) string { return s.missing(nil) },
		func(s *scenario) string {
			return strings.Replace(s.missing(s.ids), `"lease_seconds":3600`, `"lease_seconds":0`, 1)
		},
		func(s *scenario) string { return strings.Replace(s.missing(s.ids), `"missing_bytes"`, `"other"`, 1) },
	} {
		s := setup(t)
		s.steps = append(s.steps, reply(fullPath, 200, mutate(s)))
		s.run(true)
	}
	for _, body := range []string{`{}`, `{"stored":4}`, `{"stored":2}`, `{"stored":2,"failed":[{"id":"other","code":"x"}]}`, `{"stored":2,"failed":[{}]}`} {
		s := setup(t)
		s.negotiate(s.ids)
		s.steps = append(s.steps, s.batch(s.ids, 200, body))
		s.run(true)
	}
	for _, makeAck := range []func([]string) string{
		func(id []string) string {
			return fmt.Sprintf(`{"stored":1,"failed":[{"id":%q,"code":"x"},{"id":%q,"code":"x"}]}`, id[0], id[0])
		},
		func(id []string) string {
			return fmt.Sprintf(`{"stored":1,"failed":[{"id":%q,"code":"x"},{"id":%q,"code":"x"}]}`, id[2], id[1])
		},
		func(id []string) string { return fmt.Sprintf(`{"stored":2,"failed":[{"id":%q,"code":""}]}`, id[1]) },
	} {
		s := setup(t)
		s.negotiate(s.ids)
		s.steps = append(s.steps, s.batch(s.ids, 200, makeAck(s.ids)))
		s.run(true)
	}
	for _, invalid := range []exchange{
		reply(envPath, 201, `{}`), reply(envPath, 201, `{"env_id":"x","files":2,"bytes":6}`),
		reply(envPath, 201, `{"env_id":"x","files":3,"bytes":7}`), reply(envPath, 409, `{"code":"delivery_conflict"}`),
		reply(envPath, 409, `{"code":"blobs_missing","manifest_id":"wrong","missing":[]}`),
		reply(envPath, 500, "unexpected failure"), reply(envPath, 200, `{}`),
	} {
		s := setup(t)
		s.negotiate([]string{})
		s.steps = append(s.steps, invalid)
		s.run(true)
	}
	s := setup(t)
	s.steps = append(s.steps, reply(fullPath, 201, s.missing(s.ids)))
	s.run(true)
	for _, caps := range []string{
		`{}`, strings.ReplaceAll(standardCaps, "sha256", "sha1"), strings.ReplaceAll(standardCaps, "identity", "gzip"),
		strings.ReplaceAll(standardCaps, "3600", "0"), strings.ReplaceAll(standardCaps, "1048576", "-1"), strings.ReplaceAll(standardCaps, "4194304", "-1"),
		strings.ReplaceAll(standardCaps, "100000", "1"), strings.ReplaceAll(standardCaps, "16777216", "2"),
		strings.ReplaceAll(standardCaps, "1048576", "1"), standardCaps + "{}", "bad json",
	} {
		s := setup(t)
		s.steps[0].body = caps
		s.run(true)
	}
}

func TestEndpointAndCancellation(t *testing.T) {
	for _, server := range []string{"", ":", "relative", "ftp://host", "http://host/?x=1", "http://host/#frag", "http://user:pass@host"} {
		if _, err := NewClient(server, ""); err == nil {
			t.Error("accepted", server)
		}
	}
	client, err := NewClient("http://127.0.0.1:1/prefix/", "")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	for _, known := range []string{"", "SHA256:bad"} {
		if _, err := client.Deliver(ctx, t.TempDir(), Required{}, known); err == nil {
			t.Error("accepted canceled delivery")
		}
	}
}
