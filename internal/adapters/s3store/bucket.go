package s3store

import (
	"context"
	"net/http"
)

// CreateBucket creates the configured bucket (used by tests and first-time setup).
func (s *Store) CreateBucket(ctx context.Context) error {
	res, err := s.do(ctx, http.MethodPut, "", nil, nil, 0, emptyHash)
	if err != nil {
		return err
	}
	return res.Body.Close()
}
