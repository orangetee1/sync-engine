package manifest

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"net/http"
	"regexp"
	"strings"
)

type Result struct {
	ManifestID string `json:"manifest_id"`
	EnvID      string `json:"env_id"`
}

type delivery struct {
	ctx        context.Context
	client     *Client
	uuid       string
	snap       *Snapshot
	limits     Limits
	recoveries int
}

const maxRecoveries = 3

var validID = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)

func newDeliveryID() string {
	var id [16]byte
	rand.Read(id[:])
	id[6] = id[6]&0x0f | 0x40
	id[8] = id[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", id[:4], id[4:6], id[6:8], id[8:10], id[10:])
}

func (c *Client) Deliver(ctx context.Context, root string, required Required, knownID string) (Result, error) {
	if knownID != "" && !validID.MatchString(knownID) {
		return Result{}, fmt.Errorf("invalid --known-mid: expected sha256: and 64 lowercase hex digits")
	}
	s := delivery{ctx: ctx, client: c, uuid: newDeliveryID()}
	var err error
	s.limits, err = s.capabilities()
	if err != nil {
		return Result{}, err
	}
	s.snap, err = Capture(root, required, s.limits)
	if err != nil {
		return Result{}, err
	}

	byID, auto := knownID == s.snap.id, true
	for {
		answer, err := s.negotiate(byID, auto)
		if err == nil {
			if answer.EnvID != "" {
				return Result{s.snap.id, answer.EnvID}, nil
			}
			byID, auto = true, false
			var env string
			env, err = s.complete(answer.Missing)
			if err == nil {
				return Result{s.snap.id, env}, nil
			}
		}
		switch {
		case responseError(err, 410, "lease_expired") != nil:
			s.uuid = newDeliveryID()
			auto = true
		case isLost(err):
		default:
			return Result{}, err
		}
		if err := s.retry(err); err != nil {
			return Result{}, err
		}
	}
}

func (s *delivery) retry(cause error) error {
	if s.recoveries >= maxRecoveries {
		return fmt.Errorf("delivery recovery limit (%d) reached: %v", maxRecoveries, cause)
	}
	s.recoveries++
	return nil
}

type missingSet struct {
	ManifestID string   `json:"manifest_id"`
	Lease      int64    `json:"lease_seconds"`
	Missing    []string `json:"missing"`
	Bytes      *int64   `json:"missing_bytes"`
	EnvID      string   `json:"env_id"`
}

func (s *delivery) missingBytes(mid string, ids []string) (int64, error) {
	if mid != s.snap.id || ids == nil {
		return 0, fmt.Errorf("invalid missing set for manifest %q", mid)
	}
	var size int64
	for i, id := range ids {
		data := s.snap.objects[id]
		if len(data) == 0 || (i > 0 && ids[i-1] >= id) {
			return 0, fmt.Errorf("invalid missing object %q", id)
		}
		size += int64(len(data))
	}
	return size, nil
}

func (s *delivery) negotiate(byID, auto bool) (missingSet, error) {
	path := "/v1/source-manifests"
	body := payload{}
	if byID {
		path += "/sha256/" + strings.TrimPrefix(s.snap.id, "sha256:") + "/negotiate"
	} else {
		body = payload{"application/vnd.sqlrs.manifest.v1+json", bytes.NewReader(s.snap.body), int64(len(s.snap.body))}
	}
	if auto {
		path += "?materialize=if_complete"
	}
	var ans missingSet
	status, err := s.request(http.MethodPost, path, body, &ans, http.StatusOK, http.StatusCreated)
	if err != nil {
		if byID && responseError(err, 404, "manifest_unknown") != nil {
			return s.negotiate(false, auto)
		}
		if responseError(err, 400, "unsupported_manifest_version") != nil || responseError(err, 400, "unsupported_hash_alg") != nil {
			if _, refreshErr := s.capabilities(); refreshErr != nil {
				return ans, fmt.Errorf("%w: %v", err, refreshErr)
			}
		}
		return ans, err
	}
	n, err := s.missingBytes(ans.ManifestID, ans.Missing)
	if err != nil {
		return ans, err
	}
	if ans.Bytes == nil || *ans.Bytes != n || ans.Lease <= 0 {
		return ans, fmt.Errorf("invalid byte count or lease in missing set")
	}
	if status == http.StatusCreated {
		if !auto || ans.EnvID == "" || len(ans.Missing) != 0 {
			return ans, fmt.Errorf("invalid automatic publication response")
		}
	} else if ans.EnvID != "" {
		return ans, fmt.Errorf("unexpected environment before publication")
	}
	return ans, nil
}

func (s *delivery) complete(missing []string) (string, error) {
	request, _ := json.Marshal(struct {
		ManifestID string `json:"manifest_id"`
	}{s.snap.id})
	for {
		if err := s.transfer(missing); err != nil {
			return "", err
		}
		missing = nil
		var result struct {
			EnvID string `json:"env_id"`
			Files *int64 `json:"files"`
			Bytes *int64 `json:"bytes"`
		}
		body := payload{"application/json", bytes.NewReader(request), int64(len(request))}
		_, err := s.request(http.MethodPost, "/v1/source-environments", body, &result, http.StatusCreated)
		if err == nil {
			if result.EnvID == "" || result.Files == nil || *result.Files != s.snap.files || result.Bytes == nil || *result.Bytes != s.snap.bytes {
				return "", fmt.Errorf("invalid materialization result for %s", s.snap.id)
			}
			return result.EnvID, nil
		}
		if fail := responseError(err, 409, "blobs_missing"); fail != nil {
			if _, bad := s.missingBytes(fail.ManifestID, fail.Missing); bad != nil {
				return "", bad
			}
			if len(fail.Missing) == 0 {
				return "", fmt.Errorf("blobs_missing has an empty missing set")
			}
			missing = fail.Missing
		} else if !isLost(err) {
			return "", err
		}
		if err := s.retry(err); err != nil {
			return "", err
		}
	}
}
