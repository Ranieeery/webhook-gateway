// Package config loads the gateway settings from environment variables.
package config

import (
	"encoding/base64"
	"errors"
	"fmt"
	"os"
	"strconv"
	"time"
)

// MaxDeliveryTimeout is the longest per-destination timeout the admin API accepts.
// The lease must outlive it, otherwise a slow request could be claimed twice.
const MaxDeliveryTimeout = 30 * time.Second

const maxBodyLimit = 10 << 20

// Defaults of compose.yaml. They are public, so they protect nothing.
const (
	exampleMasterKey  = "development-key-not-for-product."
	exampleAdminToken = "development-admin-token"
)

type Config struct {
	DatabaseURL string
	DBMaxConns  int
	MasterKey   []byte // 32 bytes, encrypts secrets at rest
	AdminToken  string
	PublicAddr  string
	AdminAddr   string
	Role        string // all, api or worker

	MaxBodyBytes int64

	WorkerConcurrency   int
	PollInterval        time.Duration
	Lease               time.Duration
	RetryBase           time.Duration
	RetryMax            time.Duration
	ShutdownTimeout     time.Duration
	AllowPrivateTargets bool
}

func (c Config) RunsAPI() bool    { return c.Role == "all" || c.Role == "api" }
func (c Config) RunsWorker() bool { return c.Role == "all" || c.Role == "worker" }

// PublicExamples names the settings that still hold the example values of the repository.
func (c Config) PublicExamples() []string {
	var names []string
	if string(c.MasterKey) == exampleMasterKey {
		names = append(names, "MASTER_KEY")
	}
	if c.AdminToken == exampleAdminToken {
		names = append(names, "ADMIN_TOKEN")
	}
	return names
}

// Load reads the environment and reports every invalid setting at once.
func Load() (Config, error) {
	l := loader{}
	c := Config{
		DatabaseURL:         l.required("DATABASE_URL"),
		DBMaxConns:          l.integer("DB_MAX_CONNS", 20),
		AdminToken:          l.required("ADMIN_TOKEN"),
		PublicAddr:          l.str("PUBLIC_ADDR", ":8080"),
		AdminAddr:           l.str("ADMIN_ADDR", ":8081"),
		Role:                l.str("ROLE", "all"),
		MaxBodyBytes:        int64(l.integer("MAX_BODY_BYTES", 1<<20)),
		WorkerConcurrency:   l.integer("WORKER_CONCURRENCY", 512),
		PollInterval:        l.duration("POLL_INTERVAL", 100*time.Millisecond),
		Lease:               l.duration("LEASE", 45*time.Second),
		RetryBase:           l.duration("RETRY_BASE", 5*time.Second),
		RetryMax:            l.duration("RETRY_MAX", 6*time.Hour),
		ShutdownTimeout:     l.duration("SHUTDOWN_TIMEOUT", 35*time.Second),
		AllowPrivateTargets: l.boolean("ALLOW_PRIVATE_DESTINATIONS", false),
	}

	key, err := base64.StdEncoding.DecodeString(l.required("MASTER_KEY"))
	if err != nil || len(key) != 32 {
		l.fail("MASTER_KEY must be 32 bytes encoded as base64")
	}
	c.MasterKey = key

	if len(c.AdminToken) < 16 {
		l.fail("ADMIN_TOKEN must have at least 16 characters")
	}
	if c.Role != "all" && c.Role != "api" && c.Role != "worker" {
		l.fail("ROLE must be all, api or worker")
	}
	if c.Lease < MaxDeliveryTimeout+5*time.Second {
		l.fail("LEASE must be at least %s", MaxDeliveryTimeout+5*time.Second)
	}
	if c.ShutdownTimeout <= MaxDeliveryTimeout {
		l.fail("SHUTDOWN_TIMEOUT must be longer than %s", MaxDeliveryTimeout)
	}
	if c.MaxBodyBytes > maxBodyLimit {
		l.fail("MAX_BODY_BYTES must not exceed %d", maxBodyLimit)
	}
	if c.RetryMax < c.RetryBase {
		l.fail("RETRY_MAX must not be smaller than RETRY_BASE")
	}
	return c, errors.Join(l.errs...)
}

type loader struct{ errs []error }

func (l *loader) fail(format string, args ...any) {
	l.errs = append(l.errs, fmt.Errorf(format, args...))
}

func (l *loader) str(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func (l *loader) required(key string) string {
	v := os.Getenv(key)
	if v == "" {
		l.fail("%s is required", key)
	}
	return v
}

func (l *loader) integer(key string, def int) int {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil || n <= 0 {
		l.fail("%s must be a positive integer", key)
	}
	return n
}

func (l *loader) duration(key string, def time.Duration) time.Duration {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	d, err := time.ParseDuration(v)
	if err != nil || d <= 0 {
		l.fail("%s must be a positive duration such as 500ms or 5s", key)
	}
	return d
}

func (l *loader) boolean(key string, def bool) bool {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		l.fail("%s must be true or false", key)
	}
	return b
}
