package manifest

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"
)

type Client struct {
	base  string
	token string
	http  *http.Client
}

func NewClient(server, token string) (*Client, error) {
	return NewClientWithTransport(server, token, nil)
}

// NewClientWithTransport keeps the delivery client's timeout and redirect policy.
func NewClientWithTransport(server, token string, transport http.RoundTripper) (*Client, error) {
	u, err := url.Parse(server)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" ||
		u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
		return nil, fmt.Errorf("expected an absolute HTTP(S) server URL with an optional path prefix")
	}
	return &Client{
		base: strings.TrimRight(u.String(), "/"), token: token,
		http: &http.Client{Transport: transport, Timeout: 15 * time.Minute, CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		}},
	}, nil
}

type deliveryError struct {
	Status     int      `json:"-"`
	Code       string   `json:"code"`
	ManifestID string   `json:"manifest_id"`
	Missing    []string `json:"missing"`
}

func (e *deliveryError) Error() string { return fmt.Sprintf("HTTP %d %s", e.Status, e.Code) }

func responseError(err error, status int, code string) *deliveryError {
	var e *deliveryError
	if errors.As(err, &e) && e.Status == status && e.Code == code {
		return e
	}
	return nil
}

type lostResponse struct{ error }

func isLost(err error) bool {
	var lost *lostResponse
	return errors.As(err, &lost)
}

type payload struct {
	media  string
	data   io.Reader
	length int64
}

func (s *delivery) request(method, path string, body payload, result any, allowed ...int) (int, error) {
	req, err := http.NewRequestWithContext(s.ctx, method, s.client.base+path, body.data)
	if err != nil {
		return 0, err
	}
	req.ContentLength = body.length
	req.Header.Set("Accept-Encoding", "identity")
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Delivery-Id", s.uuid)
	if body.media != "" {
		req.Header.Set("Content-Type", body.media)
	}
	if s.client.token != "" {
		req.Header.Set("Authorization", "Bearer "+s.client.token)
	}
	resp, err := s.client.http.Do(req)
	if err != nil {
		if s.ctx.Err() != nil {
			return 0, s.ctx.Err()
		}
		return 0, &lostResponse{err}
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		if s.ctx.Err() != nil {
			return 0, s.ctx.Err()
		}
		return 0, &lostResponse{fmt.Errorf("reading %s response: %w", path, err)}
	}
	if !slices.Contains(allowed, resp.StatusCode) {
		failure := &deliveryError{Status: resp.StatusCode}
		if err := json.Unmarshal(data, failure); err != nil || failure.Code == "" {
			return 0, fmt.Errorf("%s %s: HTTP %d", method, path, resp.StatusCode)
		}
		return 0, failure
	}
	if result != nil {
		if err := json.Unmarshal(data, result); err != nil {
			return 0, fmt.Errorf("invalid %s response: %w", path, err)
		}
	}
	return resp.StatusCode, nil
}

func (s *delivery) capabilities() (Limits, error) {
	caps := struct {
		Limits
		HashAlgs  []string `json:"hash_algs"`
		Encodings []string `json:"content_encodings"`
		Lease     int64    `json:"lease_seconds"`
	}{Limits: Limits{MaxEntries: -1, MaxBlobBytes: -1, MaxBatchBytes: -1}}
	if _, err := s.request(http.MethodGet, "/v1/source-capabilities", payload{}, &caps, http.StatusOK); err != nil {
		return Limits{}, err
	}
	if !slices.Contains(caps.HashAlgs, "sha256") || !slices.Contains(caps.Encodings, "identity") ||
		caps.Lease <= 0 || caps.MaxManifestBytes <= 0 || caps.MaxEntries < 0 || caps.MaxBlobBytes < 0 || caps.MaxBatchBytes < 0 {
		return Limits{}, fmt.Errorf("invalid or incompatible source capabilities for SHA-256/identity delivery")
	}
	return caps.Limits, nil
}
