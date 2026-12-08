package gate

import (
	"errors"
)

// validatePublicBucketPermission checks if the request is allowed for a public bucket
// Returns nil if the request is allowed, otherwise returns an error.
func (s3 *Config) validatePublicBucketPermission(method, action, bucket string) error {
	if bucket == "" {
		// Root path (list buckets) - not public
		return errors.New("listing buckets requires authentication")
	}

	cfg, ok := s3.handlerConfig().Find(bucket)
	if !ok {
		return errors.New("bucket not found")
	}

	if !cfg.Public {
		return errors.New("bucket is not public")
	}

	if !publicRead(method, action) {
		return errors.New("public buckets allow only reads, and not the CORS configuration")
	}
	return nil
}
