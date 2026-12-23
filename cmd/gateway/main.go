// Command gateway receives payment webhooks, stores them and delivers them with retries.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/Ranieeery/webhook-gateway/internal/admin"
	"github.com/Ranieeery/webhook-gateway/internal/config"
	"github.com/Ranieeery/webhook-gateway/internal/delivery"
	"github.com/Ranieeery/webhook-gateway/internal/ingest"
	"github.com/Ranieeery/webhook-gateway/internal/secretbox"
	"github.com/Ranieeery/webhook-gateway/internal/store"
)

func main() {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, nil)))
	run := serve
	if len(os.Args) > 1 && os.Args[1] == "healthcheck" { // the image has no shell or curl
		run = healthcheck
	}
	if err := run(); err != nil {
		slog.Error("gateway stopped", "error", err)
		os.Exit(1)
	}
}

func serve() error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	if names := cfg.PublicExamples(); len(names) > 0 {
		slog.Warn("using public example values, do not store real secrets", "settings", names)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	box, err := secretbox.New(cfg.MasterKey)
	if err != nil {
		return err
	}
	db, err := store.Open(ctx, cfg.DatabaseURL, cfg.DBMaxConns)
	if err != nil {
		return err
	}
	defer db.Close()
	if err := db.Migrate(ctx); err != nil {
		return fmt.Errorf("migrate: %w", err)
	}

	g, ctx := errgroup.WithContext(ctx)
	listen(g, ctx, cfg.AdminAddr, admin.New(db, box, cfg.AdminToken))
	if cfg.RunsAPI() {
		listen(g, ctx, cfg.PublicAddr, ingest.New(db, box, cfg.MaxBodyBytes))
	}
	if cfg.RunsWorker() {
		w := delivery.New(db, box, delivery.Options{
			Concurrency: cfg.WorkerConcurrency, PollInterval: cfg.PollInterval, Lease: cfg.Lease,
			RetryBase: cfg.RetryBase, RetryMax: cfg.RetryMax, ShutdownTimeout: cfg.ShutdownTimeout,
			AllowPrivate: cfg.AllowPrivateTargets,
		})
		g.Go(func() error { w.Run(ctx); return nil })
	}
	slog.Info("gateway started", "role", cfg.Role, "public", cfg.PublicAddr, "admin", cfg.AdminAddr)
	return g.Wait()
}

func listen(g *errgroup.Group, ctx context.Context, addr string, h http.Handler) {
	srv := &http.Server{
		Addr: addr, Handler: h,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		IdleTimeout:       90 * time.Second,
		MaxHeaderBytes:    32 << 10,
	}
	g.Go(func() error {
		if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
			return err
		}
		return nil
	})
	g.Go(func() error {
		<-ctx.Done()
		stop, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancel()
		return srv.Shutdown(stop)
	})
}

func healthcheck() error {
	addr := os.Getenv("ADMIN_ADDR")
	if addr == "" {
		addr = ":8081"
	}
	_, port, err := net.SplitHostPort(addr)
	if err != nil {
		return err
	}
	client := http.Client{Timeout: 3 * time.Second}
	res, err := client.Get("http://127.0.0.1:" + port + "/readyz")
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return errors.New(res.Status)
	}
	return nil
}
