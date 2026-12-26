// Package blob is the object store: photos clients upload and panoramas
// workers write. Clients move the bytes themselves through presigned URLs,
// so the API never carries image data.
package blob

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/url"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
)

// Config locates the store. PublicEndpoint is the address clients reach,
// when it differs from the one the services use (inside a cluster).
type Config struct {
	Endpoint       string
	PublicEndpoint string
	Region         string
	AccessKey      string
	SecretKey      string
	Bucket         string
	Secure         bool
}

// Store is a bucket.
type Store struct {
	client *minio.Client
	public *minio.Client // only signs URLs; never connects
	bucket string
}

// ErrNotFound is returned for a missing object.
var ErrNotFound = errors.New("object not found")

// New connects to the store.
func New(cfg Config) (*Store, error) {
	opts := func() *minio.Options {
		return &minio.Options{
			Creds:  credentials.NewStaticV4(cfg.AccessKey, cfg.SecretKey, ""),
			Secure: cfg.Secure,
			Region: cfg.Region, // a fixed region: signing needs no round trip
		}
	}
	client, err := minio.New(cfg.Endpoint, opts())
	if err != nil {
		return nil, err
	}
	publicEndpoint := cfg.PublicEndpoint
	if publicEndpoint == "" {
		publicEndpoint = cfg.Endpoint
	}
	public, err := minio.New(publicEndpoint, opts())
	if err != nil {
		return nil, err
	}
	return &Store{client: client, public: public, bucket: cfg.Bucket}, nil
}

// EnsureBucket creates the bucket if it does not exist.
func (s *Store) EnsureBucket(ctx context.Context) error {
	ok, err := s.client.BucketExists(ctx, s.bucket)
	if err != nil {
		return fmt.Errorf("check bucket: %w", err)
	}
	if ok {
		return nil
	}
	if err := s.client.MakeBucket(ctx, s.bucket, minio.MakeBucketOptions{}); err != nil {
		var resp minio.ErrorResponse
		if errors.As(err, &resp) && resp.Code == "BucketAlreadyOwnedByYou" {
			return nil
		}
		return fmt.Errorf("make bucket: %w", err)
	}
	return nil
}

// Ready checks that the bucket is reachable.
func (s *Store) Ready(ctx context.Context) error {
	_, err := s.client.BucketExists(ctx, s.bucket)
	return err
}

// PresignPut returns a URL the client uploads one object to.
func (s *Store) PresignPut(ctx context.Context, key string, ttl time.Duration) (*url.URL, error) {
	return s.public.PresignedPutObject(ctx, s.bucket, key, ttl)
}

// PresignGet returns a URL the client downloads one object from.
func (s *Store) PresignGet(ctx context.Context, key string, ttl time.Duration) (*url.URL, error) {
	return s.public.PresignedGetObject(ctx, s.bucket, key, ttl, nil)
}

// Size returns an object's size.
func (s *Store) Size(ctx context.Context, key string) (int64, error) {
	info, err := s.client.StatObject(ctx, s.bucket, key, minio.StatObjectOptions{})
	if err != nil {
		if minio.ToErrorResponse(err).StatusCode == 404 {
			return 0, ErrNotFound
		}
		return 0, err
	}
	return info.Size, nil
}

// Download writes an object to a local file.
func (s *Store) Download(ctx context.Context, key, path string) error {
	err := s.client.FGetObject(ctx, s.bucket, key, path, minio.GetObjectOptions{})
	if err != nil && minio.ToErrorResponse(err).StatusCode == 404 {
		return ErrNotFound
	}
	return err
}

// Put writes an object from memory.
func (s *Store) Put(ctx context.Context, key string, content []byte) error {
	_, err := s.client.PutObject(ctx, s.bucket, key, bytes.NewReader(content), int64(len(content)),
		minio.PutObjectOptions{ContentType: "application/octet-stream"})
	return err
}

// Read returns an object of at most most bytes.
func (s *Store) Read(ctx context.Context, key string, most int64) ([]byte, error) {
	o, err := s.client.GetObject(ctx, s.bucket, key, minio.GetObjectOptions{})
	if err != nil {
		return nil, err
	}
	defer o.Close()
	b, err := io.ReadAll(io.LimitReader(o, most+1))
	switch {
	case err != nil && minio.ToErrorResponse(err).StatusCode == 404:
		return nil, ErrNotFound
	case err != nil:
		return nil, err
	case int64(len(b)) > most:
		return nil, fmt.Errorf("%s is larger than %d bytes", key, most)
	}
	return b, nil
}

// Delete removes an object; one that is not there is no error.
func (s *Store) Delete(ctx context.Context, key string) error {
	return s.client.RemoveObject(ctx, s.bucket, key, minio.RemoveObjectOptions{})
}

// Upload writes a local file to an object.
func (s *Store) Upload(ctx context.Context, key, path, contentType string) error {
	_, err := s.client.FPutObject(ctx, s.bucket, key, path, minio.PutObjectOptions{ContentType: contentType})
	return err
}
