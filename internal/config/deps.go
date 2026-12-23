package config

import (
	"time"

	"github.com/tranlynhathao/millrace/internal/blob"
	"github.com/tranlynhathao/millrace/internal/queue"
)

// Deps are the settings both programs share: where the database, the queue
// and the object store are.
type Deps struct {
	DatabaseURL string
	Queue       queue.Config
	Blob        blob.Config
	MetricsAddr string
}

// ReadDeps reads the shared settings.
func ReadDeps(r *Reader, client string) Deps {
	return Deps{
		DatabaseURL: r.Required("DATABASE_URL"),
		Queue: queue.Config{
			URL:        r.String("NATS_URL", "nats://localhost:4222"),
			AckWait:    r.Duration("LEASE", 30*time.Second),
			Replicas:   r.Int("NATS_REPLICAS", 1),
			ClientName: client,
		},
		Blob: blob.Config{
			Endpoint:       r.String("S3_ENDPOINT", "localhost:8333"),
			PublicEndpoint: r.String("S3_PUBLIC_ENDPOINT", ""),
			Region:         r.String("S3_REGION", "us-east-1"),
			AccessKey:      r.Required("S3_ACCESS_KEY"),
			SecretKey:      r.Required("S3_SECRET_KEY"),
			Bucket:         r.String("S3_BUCKET", "millrace"),
			Secure:         r.Bool("S3_SECURE", false),
		},
		MetricsAddr: r.String("METRICS_ADDR", ":9090"),
	}
}
