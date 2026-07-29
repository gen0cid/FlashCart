package httpserver

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"runtime/debug"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

type contextKey string

const requestIDKey contextKey = "request_id"

var (
	Requests          = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "http_requests_total", Help: "HTTP requests."}, []string{"service", "method", "route", "status"})
	Duration          = prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "http_request_duration_seconds", Help: "HTTP request latency."}, []string{"service", "method", "route"})
	ProductsCreated   = prometheus.NewCounter(prometheus.CounterOpts{Name: "products_created_total", Help: "Products created."})
	CartOperations    = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "cart_operations_total", Help: "Cart operations."}, []string{"operation"})
	CheckoutRequests  = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "checkout_requests_total", Help: "Checkout results."}, []string{"result"})
	OrdersCreated     = prometheus.NewCounter(prometheus.CounterOpts{Name: "orders_created_total", Help: "Orders created."})
	OrdersPaid        = prometheus.NewCounter(prometheus.CounterOpts{Name: "orders_paid_total", Help: "Orders paid."})
	OrdersCancelled   = prometheus.NewCounter(prometheus.CounterOpts{Name: "orders_cancelled_total", Help: "Orders cancelled."})
	OrdersExpired     = prometheus.NewCounter(prometheus.CounterOpts{Name: "orders_expired_total", Help: "Orders expired."})
	StockReservations = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "stock_reservation_total", Help: "Stock reservations."}, []string{"result"})
	Idempotency       = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "idempotency_total", Help: "Idempotency outcomes."}, []string{"result"})
	OutboxEvents      = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "outbox_events_total", Help: "Outbox outcomes."}, []string{"result"})
	KafkaMessages     = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "kafka_messages_processed_total", Help: "Kafka outcomes."}, []string{"result"})
	Payments          = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "payment_total", Help: "Payment outcomes."}, []string{"result"})
	RedisOperations   = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "redis_operations_total", Help: "Redis outcomes."}, []string{"result"})
)

func init() {
	prometheus.MustRegister(Requests, Duration, ProductsCreated, CartOperations, CheckoutRequests, OrdersCreated, OrdersPaid, OrdersCancelled, OrdersExpired, StockReservations, Idempotency, OutboxEvents, KafkaMessages, Payments, RedisOperations)
}

type statusWriter struct {
	http.ResponseWriter
	status int
}

func (w *statusWriter) WriteHeader(code int) { w.status = code; w.ResponseWriter.WriteHeader(code) }

func Middleware(service string, logger *slog.Logger, timeout time.Duration, maxBody int64) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			start := time.Now()
			id := r.Header.Get("X-Request-ID")
			if _, err := uuid.Parse(id); err != nil {
				id = uuid.NewString()
			}
			w.Header().Set("X-Request-ID", id)
			w.Header().Set("Content-Type", "application/json")
			r.Body = http.MaxBytesReader(w, r.Body, maxBody)
			ctx, cancel := context.WithTimeout(context.WithValue(r.Context(), requestIDKey, id), timeout)
			defer cancel()
			sw := &statusWriter{ResponseWriter: w, status: http.StatusOK}
			defer func() {
				if recovered := recover(); recovered != nil {
					logger.Error("panic recovered", "request_id", id, "panic", recovered, "stack", string(debug.Stack()))
					Error(sw, r.WithContext(ctx), http.StatusInternalServerError, "INTERNAL_ERROR", "internal server error", nil)
				}
				route := r.URL.Path
				Requests.WithLabelValues(service, r.Method, route, http.StatusText(sw.status)).Inc()
				Duration.WithLabelValues(service, r.Method, route).Observe(time.Since(start).Seconds())
				logger.Info("request completed", "request_id", id, "method", r.Method, "path", route, "status", sw.status, "duration_ms", time.Since(start).Milliseconds())
			}()
			next.ServeHTTP(sw, r.WithContext(ctx))
		})
	}
}

func RequestID(ctx context.Context) string { id, _ := ctx.Value(requestIDKey).(string); return id }
func JSON(w http.ResponseWriter, status int, value any) {
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}
func Error(w http.ResponseWriter, r *http.Request, status int, code, message string, details any) {
	JSON(w, status, map[string]any{"error": map[string]any{"code": code, "message": message, "request_id": RequestID(r.Context()), "details": details}})
}
func Decode(w http.ResponseWriter, r *http.Request, dst any) bool {
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(dst); err != nil {
		Error(w, r, http.StatusBadRequest, "INVALID_REQUEST", "invalid JSON request", nil)
		return false
	}
	if decoder.Decode(&struct{}{}) == nil {
		Error(w, r, http.StatusBadRequest, "INVALID_REQUEST", "request must contain one JSON value", nil)
		return false
	}
	return true
}
func Health(w http.ResponseWriter, _ *http.Request) {
	JSON(w, http.StatusOK, map[string]string{"status": "ok"})
}
func Metrics() http.Handler { return promhttp.Handler() }
func IsUniqueViolation(err error) bool {
	return err != nil && (strings.Contains(err.Error(), "SQLSTATE 23505") || errors.Is(err, context.Canceled))
}
