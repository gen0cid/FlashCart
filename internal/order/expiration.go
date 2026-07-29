package order

import (
	"context"
	"encoding/json"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/yourusername/flashcart/internal/httpserver"
)

type Expirer struct {
	DB       *pgxpool.Pool
	Batch    int
	Interval time.Duration
	Logger   *slog.Logger
}

func (e Expirer) Run(ctx context.Context) {
	t := time.NewTicker(e.Interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if err := e.once(ctx); err != nil {
				e.Logger.Error("reservation expiration failed", "error", err)
			}
		}
	}
}
func (e Expirer) once(ctx context.Context) error {
	tx, err := e.DB.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	rows, err := tx.Query(ctx, `SELECT o.id FROM orders o WHERE o.status='pending_payment' AND EXISTS (SELECT 1 FROM reservations r WHERE r.order_id=o.id AND r.status='active' AND r.expires_at<=NOW()) ORDER BY o.id LIMIT $1 FOR UPDATE OF o SKIP LOCKED`, e.Batch)
	if err != nil {
		return err
	}
	var ids []uuid.UUID
	for rows.Next() {
		var id uuid.UUID
		if err := rows.Scan(&id); err != nil {
			return err
		}
		ids = append(ids, id)
	}
	rows.Close()
	for _, id := range ids {
		r, err := tx.Query(ctx, `UPDATE reservations SET status='expired',updated_at=NOW() WHERE order_id=$1 AND status='active' RETURNING product_id,quantity`, id)
		if err != nil {
			return err
		}
		for r.Next() {
			var pid uuid.UUID
			var q int64
			if err := r.Scan(&pid, &q); err != nil {
				return err
			}
			if _, err = tx.Exec(ctx, `UPDATE inventory SET available_quantity=available_quantity+$1,reserved_quantity=reserved_quantity-$1,version=version+1,updated_at=NOW() WHERE product_id=$2 AND reserved_quantity >= $1`, q, pid); err != nil {
				return err
			}
		}
		r.Close()
		if _, err = tx.Exec(ctx, `UPDATE orders SET status='expired',version=version+1,updated_at=NOW() WHERE id=$1 AND status='pending_payment'`, id); err != nil {
			return err
		}
		payload, _ := json.Marshal(map[string]any{"order_id": id})
		if _, err = tx.Exec(ctx, `INSERT INTO outbox_events(id,event_id,aggregate_id,aggregate_type,event_type,event_version,payload,metadata,status,created_at) VALUES($1,$1,$2,'order','ReservationExpired',1,$3,'{}','pending',NOW())`, uuid.New(), id, payload); err != nil {
			return err
		}
		httpserver.OrdersExpired.Inc()
	}
	return tx.Commit(ctx)
}
