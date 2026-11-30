package manifest

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
)

const headerSize = sha256.Size + 8

func (s *delivery) transfer(ids []string) error {
	for len(ids) > 0 {
		n := 0
		left := s.limits.MaxBatchBytes
		for _, id := range ids {
			size := headerSize + int64(len(s.snap.objects[id]))
			if size > left {
				break
			}
			left -= size
			n++
		}
		if n == 0 {
			if err := s.put(ids[0]); err != nil {
				return err
			}
			ids = ids[1:]
			continue
		}
		if err := s.batch(ids[:n]); err != nil {
			return err
		}
		ids = ids[n:]
	}
	return nil
}

func (s *delivery) put(id string) error {
	data := s.snap.objects[id]
	_, err := s.request(http.MethodPut, "/v1/source-blobs/sha256/"+strings.TrimPrefix(id, "sha256:"),
		payload{"application/octet-stream", bytes.NewReader(data), int64(len(data))}, nil, http.StatusNoContent)
	return err
}

func (s *delivery) frames(ids []string) payload {
	readers := make([]io.Reader, 0, 2*len(ids))
	var size int64
	for _, id := range ids {
		var header [headerSize]byte
		_, _ = hex.Decode(header[:sha256.Size], []byte(id[len("sha256:"):]))
		data := s.snap.objects[id]
		binary.BigEndian.PutUint64(header[sha256.Size:], uint64(len(data)))
		readers = append(readers, bytes.NewReader(header[:]), bytes.NewReader(data))
		size += headerSize + int64(len(data))
	}
	return payload{"application/vnd.sqlrs.blob-batch.v1", io.MultiReader(readers...), size}
}

type batchResult struct {
	Stored *int `json:"stored"`
	Failed []struct {
		ID   string `json:"id"`
		Code string `json:"code"`
	} `json:"failed"`
}

func (s *delivery) rejected(ids []string, ack batchResult) ([]string, error) {
	if ack.Stored == nil || *ack.Stored != len(ids)-len(ack.Failed) {
		return nil, fmt.Errorf("invalid stored count in batch acknowledgement")
	}
	var failed []string
	for i, row := range ack.Failed {
		_, found := slices.BinarySearch(ids, row.ID)
		if !found || row.Code == "" || (i > 0 && row.ID <= failed[i-1]) {
			return nil, fmt.Errorf("invalid rejected ID %q in batch acknowledgement", row.ID)
		}
		if contentID(s.snap.objects[row.ID]) != row.ID {
			return nil, fmt.Errorf("snapshot digest mismatch for rejected object %s", row.ID)
		}
		failed = append(failed, row.ID)
	}
	return failed, nil
}

func (s *delivery) batch(ids []string) error {
	for len(ids) != 0 {
		var ack batchResult
		_, err := s.request(http.MethodPost, "/v1/source-blobs/batch", s.frames(ids), &ack, http.StatusOK)
		if responseError(err, 413, "batch_too_large") != nil {
			if len(ids) == 1 {
				return s.put(ids[0])
			}
			mid := len(ids) / 2
			if err := s.batch(ids[:mid]); err != nil {
				return err
			}
			ids = ids[mid:]
			continue
		}
		if err != nil {
			return err
		}
		ids, err = s.rejected(ids, ack)
		if err != nil {
			return err
		}
		if len(ids) != 0 {
			if err := s.retry(fmt.Errorf("server rejected %s: %s", ids[0], ack.Failed[0].Code)); err != nil {
				return err
			}
		}
	}
	return nil
}
