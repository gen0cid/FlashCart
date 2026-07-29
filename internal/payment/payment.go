package payment

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/segmentio/kafka-go"

	"github.com/yourusername/flashcart/internal/domain"
	"github.com/yourusername/flashcart/internal/httpserver"
)

type Simulator struct {
	Mode  string
	Delay time.Duration
}

func (s Simulator) Success(ctx context.Context, id uuid.UUID) (bool, error) {
	select {
	case <-ctx.Done():
		return false, ctx.Err()
	case <-time.After(s.Delay):
	}
	switch s.Mode {
	case "always_success":
		return true, nil
	case "always_fail":
		return false, nil
	case "deterministic":
		return id[15]%2 == 0, nil
	default:
		return false, fmt.Errorf("unknown payment mode")
	}
}

type Worker struct {
	DB           *pgxpool.Pool
	Reader       *kafka.Reader
	Simulator    Simulator
	ConsumerName string
	Logger       *slog.Logger
}

func (w Worker) Run(ctx context.Context) error {
	for {
		m, err := w.Reader.FetchMessage(ctx)
		if err != nil {
			return err
		}
		var e domain.Event
		if json.Unmarshal(m.Value, &e) != nil || e.EventType != "OrderCreated" {
			_ = w.Reader.CommitMessages(ctx, m)
			continue
		}
		duplicate, err := w.process(ctx, e)
		if err != nil {
			w.Logger.Error("payment event failed", "event_id", e.EventID, "error", err)
			continue
		}
		if duplicate {
			httpserver.KafkaMessages.WithLabelValues("duplicate").Inc()
		} else {
			httpserver.KafkaMessages.WithLabelValues("processed").Inc()
		}
		if err = w.Reader.CommitMessages(ctx, m); err != nil {
			return err
		}
	}
}
func (w Worker) process(ctx context.Context, e domain.Event) (bool, error) {
	tx, err := w.DB.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer tx.Rollback(ctx)
	tag, err := tx.Exec(ctx, `INSERT INTO processed_events(event_id,consumer_name,processed_at) VALUES($1,$2,NOW()) ON CONFLICT DO NOTHING`, e.EventID, w.ConsumerName)
	if err != nil {
		return false, err
	}
	if tag.RowsAffected() == 0 {
		return true, tx.Commit(ctx)
	}
	var status string
	if err = tx.QueryRow(ctx, `SELECT status FROM orders WHERE id=$1 FOR UPDATE`, e.AggregateID).Scan(&status); errors.Is(err, pgx.ErrNoRows) {
		return false, domain.ErrNotFound
	} else if err != nil {
		return false, err
	}
	if status != "pending_payment" {
		return false, tx.Commit(ctx)
	}
	ok, err := w.Simulator.Success(ctx, e.AggregateID)
	if err != nil {
		return false, err
	}
	now := time.Now().UTC()
	eventType := "OrderPaid"
	if ok {
		_, err = tx.Exec(ctx, `UPDATE payments SET status='succeeded',provider_reference=$2,updated_at=$3 WHERE order_id=$1 AND status='pending'`, e.AggregateID, "sim-"+e.AggregateID.String(), now)
		if err == nil {
			_, err = tx.Exec(ctx, `UPDATE orders SET status='paid',version=version+1,updated_at=$2 WHERE id=$1`, e.AggregateID, now)
		}
		if err == nil {
			rows, x := tx.Query(ctx, `UPDATE reservations SET status='confirmed',updated_at=$2 WHERE order_id=$1 AND status='active' RETURNING product_id,quantity`, e.AggregateID, now)
			if x != nil {
				return false, x
			}
			for rows.Next() {
				var id uuid.UUID
				var q int64
				if x = rows.Scan(&id, &q); x == nil {
					_, x = tx.Exec(ctx, `UPDATE inventory SET reserved_quantity=reserved_quantity-$1,sold_quantity=sold_quantity+$1,version=version+1,updated_at=$3 WHERE product_id=$2 AND reserved_quantity >= $1`, q, id, now)
				}
				if x != nil {
					rows.Close()
					return false, x
				}
			}
			rows.Close()
		}
		httpserver.Payments.WithLabelValues("success").Inc()
		httpserver.OrdersPaid.Inc()
	} else {
		eventType = "PaymentFailed"
		_, err = tx.Exec(ctx, `UPDATE payments SET status='failed',updated_at=$2 WHERE order_id=$1 AND status='pending'`, e.AggregateID, now)
		if err == nil {
			_, err = tx.Exec(ctx, `UPDATE orders SET status='payment_failed',version=version+1,updated_at=$2 WHERE id=$1`, e.AggregateID, now)
		}
		if err == nil {
			rows, x := tx.Query(ctx, `UPDATE reservations SET status='released',updated_at=$2 WHERE order_id=$1 AND status='active' RETURNING product_id,quantity`, e.AggregateID, now)
			if x != nil {
				return false, x
			}
			for rows.Next() {
				var id uuid.UUID
				var q int64
				if x = rows.Scan(&id, &q); x == nil {
					_, x = tx.Exec(ctx, `UPDATE inventory SET reserved_quantity=reserved_quantity-$1,available_quantity=available_quantity+$1,version=version+1,updated_at=$3 WHERE product_id=$2 AND reserved_quantity >= $1`, q, id, now)
				}
				if x != nil {
					rows.Close()
					return false, x
				}
			}
			rows.Close()
		}
		httpserver.Payments.WithLabelValues("failure").Inc()
	}
	if err != nil {
		return false, err
	}
	payload, _ := json.Marshal(map[string]any{"order_id": e.AggregateID})
	if ok {
		_, err = tx.Exec(ctx, `INSERT INTO outbox_events(id,event_id,aggregate_id,aggregate_type,event_type,event_version,payload,metadata,status,created_at) VALUES($1,$1,$2,'order','PaymentSucceeded',1,$3,'{}','pending',$4)`, uuid.New(), e.AggregateID, payload, now)
		if err != nil {
			return false, err
		}
	}
	_, err = tx.Exec(ctx, `INSERT INTO outbox_events(id,event_id,aggregate_id,aggregate_type,event_type,event_version,payload,metadata,status,created_at) VALUES($1,$1,$2,'order',$3,1,$4,'{}','pending',$5)`, uuid.New(), e.AggregateID, eventType, payload, now)
	if err != nil {
		return false, err
	}
	return false, tx.Commit(ctx)
}
