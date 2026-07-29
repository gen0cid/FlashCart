package main

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	"github.com/go-chi/chi/v5"
	"github.com/redis/go-redis/v9"

	"github.com/yourusername/flashcart/internal/catalog"
	"github.com/yourusername/flashcart/internal/config"
	"github.com/yourusername/flashcart/internal/httpserver"
	"github.com/yourusername/flashcart/internal/postgres"
)

func main() {
	cfg, err := config.Load()
	if err != nil {
		slog.Error("configuration error", "error", err)
		os.Exit(1)
	}
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil)).With("service", "catalog-service", "environment", cfg.Environment)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	db, err := postgres.Open(ctx, cfg.PostgresDSN)
	if err != nil {
		logger.Error("postgres unavailable", "error", err)
		os.Exit(1)
	}
	defer db.Close()
	rc := redis.NewClient(&redis.Options{Addr: cfg.RedisAddr, Password: cfg.RedisPassword, DB: cfg.RedisDB})
	defer rc.Close()
	repo := catalog.Repository{DB: db}
	svc := catalog.Service{Repo: repo, Redis: rc, ProductTTL: cfg.ProductTTL, InventoryTTL: cfg.InventoryTTL, Logger: logger}
	handler := catalog.Handler{Service: svc, Repo: repo}
	r := chi.NewRouter()
	r.Use(httpserver.Middleware("catalog-service", logger, cfg.HTTPWriteTimeout, cfg.MaxBodySize))
	r.Get("/health", httpserver.Health)
	r.Get("/ready", func(w http.ResponseWriter, r *http.Request) {
		if err := db.Ping(r.Context()); err != nil {
			httpserver.Error(w, r, 503, "SERVICE_UNAVAILABLE", "database unavailable", nil)
			return
		}
		httpserver.Health(w, r)
	})
	r.Handle("/metrics", httpserver.Metrics())
	r.Mount("/api/v1/products", handler.Routes())
	server := &http.Server{Addr: fmt.Sprintf(":%d", cfg.CatalogPort), Handler: r, ReadTimeout: cfg.HTTPReadTimeout, WriteTimeout: cfg.HTTPWriteTimeout, IdleTimeout: cfg.HTTPIdleTimeout}
	go func() {
		logger.Info("http server started", "port", cfg.CatalogPort)
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Error("http server failed", "error", err)
			stop()
		}
	}()
	<-ctx.Done()
	shutdown, cancel := context.WithTimeout(context.Background(), cfg.HTTPShutdownTimeout)
	defer cancel()
	if err := server.Shutdown(shutdown); err != nil {
		logger.Error("shutdown failed", "error", err)
	}
}
