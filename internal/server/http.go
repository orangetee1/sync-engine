package server

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log"
	"mime"
	"net/http"
	"regexp"
	"strings"
)

const (
	manifestMedia = "application/vnd.sqlrs.manifest.v1+json"
	batchMedia    = "application/vnd.sqlrs.blob-batch.v1"
	blobMedia     = "application/octet-stream"
	jsonMedia     = "application/json"
)

var (
	uuidPattern = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)
	envPattern  = regexp.MustCompile(`^env-[0-9a-f]{32}$`)
)

type failure struct {
	Status     int      `json:"-"`
	Code       string   `json:"code"`
	ManifestID string   `json:"manifest_id,omitempty"`
	Missing    []string `json:"missing,omitempty"`
}

func (e *failure) Error() string { return e.Code }

func problem(status int, code string) *failure { return &failure{Status: status, Code: code} }

func missingError(set missingSet) *failure {
	return &failure{Status: 409, Code: "blobs_missing", ManifestID: set.ManifestID, Missing: set.Missing}
}

type reply struct {
	status int
	body   any
}

func writeReply(w http.ResponseWriter, result reply, err error) {
	if err != nil {
		var fail *failure
		if !errors.As(err, &fail) {
			log.Printf("manifest server: %v", err)
			fail = problem(500, "internal_error")
		}
		result = reply{fail.Status, fail}
	}
	if result.body == nil {
		w.WriteHeader(result.status)
		return
	}
	data, err := json.Marshal(result.body)
	if err != nil {
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", jsonMedia)
	w.WriteHeader(result.status)
	_, _ = w.Write(data)
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) { s.mux.ServeHTTP(w, r) }

func (s *Server) routes() {
	s.handle("GET /v1/source-capabilities", "", func(_ *actor, _ string, _ *http.Request) (reply, error) {
		return reply{200, s.limits}, nil
	})
	s.handle("POST /v1/source-manifests", manifestMedia, negotiate)
	s.handle("POST /v1/source-manifests/sha256/{digest}/negotiate", "", negotiate)
	s.handle("PUT /v1/source-blobs/sha256/{digest}", blobMedia, putBlob)
	s.handle("POST /v1/source-blobs/batch", batchMedia, putBatch)
	s.handle("POST /v1/source-environments", jsonMedia, materialize)
}

func (s *Server) bodyLimit(media string) (int64, *failure) {
	switch media {
	case blobMedia:
		return s.limits.MaxBlobBytes, problem(413, "blob_too_large")
	case batchMedia:
		return s.limits.MaxBatchBytes, problem(413, "batch_too_large")
	case manifestMedia, jsonMedia:
		return s.limits.MaxManifestBytes, problem(413, "manifest_too_large")
	default:
		return 0, problem(400, "invalid_request")
	}
}

type endpoint func(*actor, string, *http.Request) (reply, error)

func (s *Server) handle(pattern, media string, fn endpoint) {
	s.mux.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) {
		scheme, token, _ := strings.Cut(r.Header.Get("Authorization"), " ")
		a := s.actors[sha256.Sum256([]byte(token))]
		if !strings.EqualFold(scheme, "Bearer") || len(r.Header.Values("Authorization")) != 1 || a == nil {
			w.Header().Set("WWW-Authenticate", "Bearer")
			writeReply(w, reply{}, problem(401, "unauthorized"))
			return
		}
		uuid := strings.ToLower(r.Header.Get("Delivery-Id"))
		if r.Method != http.MethodGet && r.Method != http.MethodHead && (len(r.Header.Values("Delivery-Id")) != 1 || !uuidPattern.MatchString(uuid)) {
			writeReply(w, reply{}, problem(400, "invalid_delivery_id"))
			return
		}
		if encoding := strings.Join(r.Header.Values("Content-Encoding"), ","); encoding != "" && !strings.EqualFold(encoding, "identity") {
			writeReply(w, reply{}, problem(415, "unsupported_content_encoding"))
			return
		}
		if media != "" {
			typ, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
			if err != nil || typ != media || len(r.Header.Values("Content-Type")) != 1 {
				writeReply(w, reply{}, problem(415, "unsupported_media_type"))
				return
			}
		}
		limit, tooLarge := s.bodyLimit(media)
		if r.ContentLength > limit {
			writeReply(w, reply{}, tooLarge)
			return
		}
		r.Body = http.MaxBytesReader(w, r.Body, limit)
		var res reply
		var err error
		if media == "" {
			_, err = io.Copy(io.Discard, r.Body)
		}
		if err == nil {
			res, err = fn(a, uuid, r)
		}
		var limitErr *http.MaxBytesError
		if errors.As(err, &limitErr) {
			err = tooLarge
		} else if errors.Is(err, io.ErrUnexpectedEOF) {
			err = problem(400, "invalid_request")
		}
		writeReply(w, res, err)
	})
}

func negotiate(a *actor, uuid string, r *http.Request) (reply, error) {
	values, auto := r.URL.Query()["materialize"]
	if auto && (len(values) != 1 || values[0] != "if_complete") {
		return reply{}, problem(400, "invalid_request")
	}
	var body []byte
	var m *manifest
	var mid string
	if digest := r.PathValue("digest"); digest != "" {
		if !digestPattern.MatchString(digest) {
			return reply{}, problem(400, "invalid_digest")
		}
		mid = "sha256:" + digest
	} else {
		var err error
		body, err = io.ReadAll(r.Body)
		if err != nil {
			return reply{}, err
		}
		m, err = parseManifest(body, a.server.limits)
		if err != nil {
			return reply{}, err
		}
		mid = m.id
	}
	set, err := a.negotiate(uuid, mid, m, body, auto)
	if set.EnvID != "" {
		return reply{201, set}, err
	}
	return reply{200, set}, err
}

func putBlob(a *actor, uuid string, r *http.Request) (reply, error) {
	digest := r.PathValue("digest")
	if !digestPattern.MatchString(digest) {
		return reply{}, problem(400, "invalid_digest")
	}
	m, err := a.uploadManifest(uuid)
	if err != nil {
		return reply{}, err
	}
	return reply{204, nil}, a.put(uuid, m, "sha256:"+digest, r.Body)
}

type record struct {
	id   string
	data []byte
}

func decodeBatch(body []byte) ([]record, error) {
	if len(body) == 0 {
		return nil, problem(400, "invalid_batch")
	}
	var records []record
	var previous []byte
	for len(body) > 0 {
		if len(body) < 40 {
			return nil, problem(400, "invalid_batch")
		}
		digest := body[:32]
		n := binary.BigEndian.Uint64(body[32:40])
		body = body[40:]
		if n > uint64(len(body)) || bytes.Compare(previous, digest) >= 0 {
			return nil, problem(400, "invalid_batch")
		}
		records = append(records, record{"sha256:" + hex.EncodeToString(digest), body[:n]})
		previous = digest
		body = body[n:]
	}
	return records, nil
}

type rejected struct {
	ID   string `json:"id"`
	Code string `json:"code"`
}

type batchResult struct {
	Stored int        `json:"stored"`
	Failed []rejected `json:"failed,omitempty"`
}

func putBatch(a *actor, uuid string, r *http.Request) (reply, error) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		return reply{}, err
	}
	records, err := decodeBatch(body)
	if err != nil {
		return reply{}, err
	}
	m, err := a.uploadManifest(uuid)
	if err != nil {
		return reply{}, err
	}
	var result batchResult
	for _, rec := range records {
		err := a.put(uuid, m, rec.id, bytes.NewReader(rec.data))
		if err == nil {
			result.Stored++
			continue
		}
		var fail *failure
		if !errors.As(err, &fail) || fail.Status != 409 {
			return reply{}, err
		}
		result.Failed = append(result.Failed, rejected{rec.id, fail.Code})
	}
	return reply{200, result}, nil
}

func materialize(a *actor, uuid string, r *http.Request) (reply, error) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		return reply{}, err
	}
	if !json.Valid(body) {
		return reply{}, problem(400, "invalid_request")
	}
	obj, err := fields(json.NewDecoder(bytes.NewReader(body)), "invalid_request")
	if err != nil {
		return reply{}, err
	}
	mid := stringField(obj["manifest_id"])
	if len(obj) != 1 || !validID(mid) {
		return reply{}, problem(400, "invalid_request")
	}
	result, err := a.materialize(uuid, mid)
	return reply{201, result}, err
}
