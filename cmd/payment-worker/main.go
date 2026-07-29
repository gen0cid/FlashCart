package main

import (
	"context"
	"errors"
	"github.com/segmentio/kafka-go"
	"github.com/yourusername/flashcart/internal/config"
	"github.com/yourusername/flashcart/internal/payment"
	"github.com/yourusername/flashcart/internal/postgres"
	"log/slog"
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
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil)).With("service", "payment-worker", "environment", cfg.Environment)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	db, e := postgres.Open(ctx, cfg.PostgresDSN)
	if e != nil {
		log.Error("postgres unavailable", "error", e)
		os.Exit(1)
	}
	defer db.Close()
	reader := kafka.NewReader(kafka.ReaderConfig{Brokers: cfg.KafkaBrokers, Topic: cfg.OrderTopic, GroupID: cfg.ConsumerGroup, MinBytes: 1, MaxBytes: 10e6})
	defer reader.Close()
	worker := payment.Worker{DB: db, Reader: reader, Simulator: payment.Simulator{Mode: cfg.PaymentMode, Delay: cfg.PaymentDelay}, ConsumerName: cfg.ConsumerGroup, Logger: log}
	if e = worker.Run(ctx); e != nil && !errors.Is(e, context.Canceled) {
		log.Error("worker stopped", "error", e)
		os.Exit(1)
	}
}
