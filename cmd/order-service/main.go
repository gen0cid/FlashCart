package main

import (
	"context"
	"fmt"
	"github.com/go-chi/chi/v5"
	"github.com/redis/go-redis/v9"
	"github.com/segmentio/kafka-go"
	"github.com/yourusername/flashcart/internal/cart"
	"github.com/yourusername/flashcart/internal/config"
	"github.com/yourusername/flashcart/internal/httpserver"
	"github.com/yourusername/flashcart/internal/order"
	"github.com/yourusername/flashcart/internal/outbox"
	"github.com/yourusername/flashcart/internal/postgres"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
)

func main() {
	cfg, e := config.Load()
	if e != nil {
		slog.Error("configuration error", "error", e)
		os.Exit(1)
	}
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil)).With("service", "order-service", "environment", cfg.Environment)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	db, e := postgres.Open(ctx, cfg.PostgresDSN)
	if e != nil {
		log.Error("postgres unavailable", "error", e)
		os.Exit(1)
	}
	defer db.Close()
	rc := redis.NewClient(&redis.Options{Addr: cfg.RedisAddr, Password: cfg.RedisPassword, DB: cfg.RedisDB})
	defer rc.Close()
	svc := order.Service{DB: db, Cart: cart.Repository{Redis: rc, TTL: cfg.CartTTL}, ReservationTTL: cfg.ReservationTTL, MaxItems: cfg.MaxOrderItems, MaxQuantity: cfg.MaxItemQuantity, Logger: log}
	writer := &kafka.Writer{Addr: kafka.TCP(cfg.KafkaBrokers...), Topic: cfg.OrderTopic, Balancer: &kafka.Hash{}, RequiredAcks: kafka.RequireAll}
	defer writer.Close()
	publisher := outbox.Publisher{DB: db, Writer: writer, Batch: cfg.OutboxBatch, MaxAttempts: cfg.OutboxMaxAttempts, Poll: cfg.OutboxPoll, BaseDelay: cfg.OutboxBaseDelay, ProcessingTimeout: cfg.OutboxProcessingTimeout, Logger: log}
	go publisher.Run(ctx)
	go (order.Expirer{DB: db, Batch: cfg.ReservationBatch, Interval: cfg.ReservationInterval, Logger: log}).Run(ctx)
	r := chi.NewRouter()
	r.Use(httpserver.Middleware("order-service", log, cfg.HTTPWriteTimeout, cfg.MaxBodySize))
	r.Get("/health", httpserver.Health)
	r.Get("/ready", func(w http.ResponseWriter, r *http.Request) {
		if e := db.Ping(r.Context()); e != nil {
			httpserver.Error(w, r, 503, "SERVICE_UNAVAILABLE", "database unavailable", nil)
			return
		}
		httpserver.Health(w, r)
	})
	r.Handle("/metrics", httpserver.Metrics())
	r.Mount("/api/v1/orders", (order.Handler{Service: svc}).Routes())
	r.Mount("/api/v1/carts", (order.CartHandler{Service: svc}).Routes())
	server := &http.Server{Addr: fmt.Sprintf(":%d", cfg.OrderPort), Handler: r, ReadTimeout: cfg.HTTPReadTimeout, WriteTimeout: cfg.HTTPWriteTimeout, IdleTimeout: cfg.HTTPIdleTimeout}
	go func() {
		log.Info("http server started", "port", cfg.OrderPort)
		if e := server.ListenAndServe(); e != nil && e != http.ErrServerClosed {
			log.Error("server failed", "error", e)
			stop()
		}
	}()
	<-ctx.Done()
	shut, cancel := context.WithTimeout(context.Background(), cfg.HTTPShutdownTimeout)
	defer cancel()
	if e := server.Shutdown(shut); e != nil {
		log.Error("shutdown failed", "error", e)
	}
}
