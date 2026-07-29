package outbox

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"math"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/segmentio/kafka-go"

	"github.com/yourusername/flashcart/internal/domain"
	"github.com/yourusername/flashcart/internal/httpserver"
)

type Publisher struct {
	DB                                 *pgxpool.Pool
	Writer                             *kafka.Writer
	Batch, MaxAttempts                 int
	Poll, BaseDelay, ProcessingTimeout time.Duration
	Logger                             *slog.Logger
}
type row struct {
	id, eventID, aggregateID uuid.UUID
	eventType                string
	version, attempts        int
	payload                  json.RawMessage
	metadata                 map[string]string
	created                  time.Time
}

func RetryDelay(base time.Duration, attempt int) time.Duration {
	if attempt < 0 {
		attempt = 0
	}
	if attempt > 20 {
		attempt = 20
	}
	return time.Duration(math.Pow(2, float64(attempt))) * base
}
func (p Publisher) Run(ctx context.Context) {
	ticker := time.NewTicker(p.Poll)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := p.publish(ctx); err != nil {
				p.Logger.Error("outbox batch failed", "error", err)
			}
		}
	}
}
func (p Publisher) publish(ctx context.Context) error {
	_, _ = p.DB.Exec(ctx, `UPDATE outbox_events SET status='pending',locked_at=NULL WHERE status='processing' AND locked_at < NOW()-$1::interval`, interval(p.ProcessingTimeout))
	tx, err := p.DB.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	rows, err := tx.Query(ctx, `SELECT id,event_id,aggregate_id,event_type,event_version,payload,metadata,attempts,created_at FROM outbox_events WHERE status='pending' AND (next_attempt_at IS NULL OR next_attempt_at<=NOW()) ORDER BY created_at LIMIT $1 FOR UPDATE SKIP LOCKED`, p.Batch)
	if err != nil {
		return err
	}
	var events []row
	for rows.Next() {
		var e row
		if err := rows.Scan(&e.id, &e.eventID, &e.aggregateID, &e.eventType, &e.version, &e.payload, &e.metadata, &e.attempts, &e.created); err != nil {
			rows.Close()
			return err
		}
		events = append(events, e)
	}
	rows.Close()
	for _, e := range events {
		if _, err = tx.Exec(ctx, `UPDATE outbox_events SET status='processing',locked_at=NOW() WHERE id=$1`, e.id); err != nil {
			return err
		}
	}
	if err = tx.Commit(ctx); err != nil {
		return err
	}
	for _, e := range events {
		event := domain.Event{EventID: e.eventID, EventType: e.eventType, EventVersion: e.version, OccurredAt: e.created, AggregateID: e.aggregateID, AggregateType: "order", Payload: e.payload, Metadata: e.metadata}
		body, _ := json.Marshal(event)
		err = p.Writer.WriteMessages(ctx, kafka.Message{Key: []byte(e.aggregateID.String()), Value: body})
		if err == nil {
			_, err = p.DB.Exec(ctx, `UPDATE outbox_events SET status='published',published_at=NOW(),locked_at=NULL,last_error=NULL WHERE id=$1`, e.id)
			httpserver.OutboxEvents.WithLabelValues("published").Inc()
		} else {
			attempt := e.attempts + 1
			status := "pending"
			if attempt >= p.MaxAttempts {
				status = "failed"
			}
			_, _ = p.DB.Exec(ctx, `UPDATE outbox_events SET status=$2,attempts=$3,next_attempt_at=NOW()+$4::interval,locked_at=NULL,last_error=$5 WHERE id=$1`, e.id, status, attempt, interval(RetryDelay(p.BaseDelay, attempt)), err.Error())
			httpserver.OutboxEvents.WithLabelValues("error").Inc()
			p.Logger.Warn("event publish failed", "event_id", e.eventID, "error", err)
		}
	}
	return nil
}
func interval(d time.Duration) string { return fmt.Sprintf("%.6f seconds", d.Seconds()) }

var _ = fmt.Sprintf
