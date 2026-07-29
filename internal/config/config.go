package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	Environment, LogLevel, PostgresDSN, RedisAddr, RedisPassword                                                                               string
	KafkaBrokers                                                                                                                               []string
	OrderTopic, PaymentTopic, ConsumerGroup, PaymentMode                                                                                       string
	CatalogPort, OrderPort, RedisDB, MaxOrderItems, OutboxBatch, OutboxMaxAttempts, ReservationBatch                                           int
	MaxItemQuantity                                                                                                                            int64
	HTTPReadTimeout, HTTPWriteTimeout, HTTPIdleTimeout, HTTPShutdownTimeout                                                                    time.Duration
	MaxBodySize                                                                                                                                int64
	CartTTL, ProductTTL, InventoryTTL, ReservationTTL, PaymentDelay, OutboxPoll, OutboxBaseDelay, OutboxProcessingTimeout, ReservationInterval time.Duration
}

func Load() (Config, error) {
	c := Config{
		Environment: env("APP_ENV", "local"), LogLevel: env("LOG_LEVEL", "info"),
		PostgresDSN: env("POSTGRES_DSN", "postgres://flashcart:flashcart@localhost:5432/flashcart?sslmode=disable"),
		RedisAddr:   env("REDIS_ADDR", "localhost:6379"), RedisPassword: os.Getenv("REDIS_PASSWORD"),
		KafkaBrokers: strings.Split(env("KAFKA_BROKERS", "localhost:9092"), ","),
		OrderTopic:   env("KAFKA_ORDER_EVENTS_TOPIC", "order-events"), PaymentTopic: env("KAFKA_PAYMENT_EVENTS_TOPIC", "payment-events"),
		ConsumerGroup: env("KAFKA_PAYMENT_CONSUMER_GROUP", "payment-worker"), PaymentMode: env("PAYMENT_MODE", "deterministic"),
	}
	var err error
	if c.CatalogPort, err = integer("CATALOG_HTTP_PORT", 8081); err != nil {
		return c, err
	}
	if c.OrderPort, err = integer("ORDER_HTTP_PORT", 8080); err != nil {
		return c, err
	}
	if c.RedisDB, err = integer("REDIS_DB", 0); err != nil {
		return c, err
	}
	if c.MaxOrderItems, err = integer("MAX_ORDER_ITEMS", 50); err != nil {
		return c, err
	}
	if c.OutboxBatch, err = integer("OUTBOX_BATCH_SIZE", 100); err != nil {
		return c, err
	}
	if c.OutboxMaxAttempts, err = integer("OUTBOX_MAX_ATTEMPTS", 10); err != nil {
		return c, err
	}
	if c.ReservationBatch, err = integer("RESERVATION_WORKER_BATCH_SIZE", 100); err != nil {
		return c, err
	}
	q, err := strconv.ParseInt(env("MAX_ITEM_QUANTITY", "100"), 10, 64)
	if err != nil || q < 1 {
		return c, fmt.Errorf("MAX_ITEM_QUANTITY: invalid value")
	}
	c.MaxItemQuantity = q
	c.MaxBodySize, err = strconv.ParseInt(env("HTTP_MAX_BODY_SIZE", "1048576"), 10, 64)
	if err != nil {
		return c, fmt.Errorf("HTTP_MAX_BODY_SIZE: %w", err)
	}
	for key, target := range map[string]*time.Duration{
		"HTTP_READ_TIMEOUT": &c.HTTPReadTimeout, "HTTP_WRITE_TIMEOUT": &c.HTTPWriteTimeout, "HTTP_IDLE_TIMEOUT": &c.HTTPIdleTimeout, "HTTP_SHUTDOWN_TIMEOUT": &c.HTTPShutdownTimeout,
		"REDIS_CART_TTL": &c.CartTTL, "REDIS_PRODUCT_TTL": &c.ProductTTL, "REDIS_INVENTORY_TTL": &c.InventoryTTL, "RESERVATION_TTL": &c.ReservationTTL,
		"PAYMENT_PROCESSING_DELAY": &c.PaymentDelay, "OUTBOX_POLL_INTERVAL": &c.OutboxPoll, "OUTBOX_BASE_RETRY_DELAY": &c.OutboxBaseDelay,
		"OUTBOX_PROCESSING_TIMEOUT": &c.OutboxProcessingTimeout, "RESERVATION_WORKER_INTERVAL": &c.ReservationInterval,
	} {
		defaults := map[string]string{"HTTP_READ_TIMEOUT": "5s", "HTTP_WRITE_TIMEOUT": "15s", "HTTP_IDLE_TIMEOUT": "60s", "HTTP_SHUTDOWN_TIMEOUT": "15s", "REDIS_CART_TTL": "24h", "REDIS_PRODUCT_TTL": "5m", "REDIS_INVENTORY_TTL": "30s", "RESERVATION_TTL": "10m", "PAYMENT_PROCESSING_DELAY": "500ms", "OUTBOX_POLL_INTERVAL": "1s", "OUTBOX_BASE_RETRY_DELAY": "1s", "OUTBOX_PROCESSING_TIMEOUT": "1m", "RESERVATION_WORKER_INTERVAL": "5s"}
		*target, err = time.ParseDuration(env(key, defaults[key]))
		if err != nil {
			return c, fmt.Errorf("%s: %w", key, err)
		}
	}
	if c.PaymentMode != "always_success" && c.PaymentMode != "always_fail" && c.PaymentMode != "deterministic" {
		return c, fmt.Errorf("PAYMENT_MODE: unsupported value")
	}
	return c, nil
}
func env(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
func integer(key string, fallback int) (int, error) {
	v, err := strconv.Atoi(env(key, strconv.Itoa(fallback)))
	if err != nil {
		return 0, fmt.Errorf("%s: %w", key, err)
	}
	return v, nil
}
