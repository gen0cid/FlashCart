package order

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/yourusername/flashcart/internal/cart"
	"github.com/yourusername/flashcart/internal/domain"
	"github.com/yourusername/flashcart/internal/httpserver"
)

type Service struct {
	DB             *pgxpool.Pool
	Cart           cart.Repository
	ReservationTTL time.Duration
	MaxItems       int
	MaxQuantity    int64
	Logger         *slog.Logger
}

func (s Service) Checkout(ctx context.Context, req domain.CheckoutRequest, key, correlationID string) (domain.Order, bool, error) {
	items, err := domain.NormalizeItems(req.Items, s.MaxItems, s.MaxQuantity)
	if err != nil {
		return domain.Order{}, false, err
	}
	hash := domain.RequestHash(req.CustomerID, items)
	tx, err := s.DB.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return domain.Order{}, false, err
	}
	defer tx.Rollback(ctx)
	tag, err := tx.Exec(ctx, `INSERT INTO idempotency_keys(customer_id,idempotency_key,request_hash,resource_type,status,created_at,expires_at) VALUES($1,$2,$3,'order','processing',NOW(),NOW()+INTERVAL '24 hours') ON CONFLICT DO NOTHING`, req.CustomerID, key, hash)
	if err != nil {
		return domain.Order{}, false, err
	}
	if tag.RowsAffected() == 0 {
		var oldHash, status string
		var resourceID *uuid.UUID
		err = tx.QueryRow(ctx, `SELECT request_hash,status,resource_id FROM idempotency_keys WHERE customer_id=$1 AND idempotency_key=$2 FOR UPDATE`, req.CustomerID, key).Scan(&oldHash, &status, &resourceID)
		if err != nil {
			return domain.Order{}, false, err
		}
		if oldHash != hash {
			return domain.Order{}, false, domain.ErrConflict
		}
		if status != "completed" || resourceID == nil {
			return domain.Order{}, false, domain.ErrRequestInProgress
		}
		o, err := getOrderTx(ctx, tx, *resourceID)
		if err != nil {
			return o, false, err
		}
		return o, true, tx.Commit(ctx)
	}
	type loaded struct {
		item    domain.CheckoutItem
		product domain.Product
	}
	loadedItems := make([]loaded, 0, len(items))
	currency := ""
	var total int64
	for _, item := range items {
		var p domain.Product
		err = tx.QueryRow(ctx, `SELECT id,sku,name,description,price,currency,status,version,created_at,updated_at FROM products WHERE id=$1`, item.ProductID).Scan(&p.ID, &p.SKU, &p.Name, &p.Description, &p.Price, &p.Currency, &p.Status, &p.Version, &p.CreatedAt, &p.UpdatedAt)
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.Order{}, false, domain.ErrNotFound
		}
		if err != nil {
			return domain.Order{}, false, err
		}
		if p.Status != "active" {
			return domain.Order{}, false, domain.ErrInactiveProduct
		}
		if currency != "" && currency != p.Currency {
			return domain.Order{}, false, errors.New("mixed currencies")
		}
		currency = p.Currency
		line, e := domain.CalculateLine(p.Price, item.Quantity)
		if e != nil {
			return domain.Order{}, false, e
		}
		total, e = domain.AddAmount(total, line)
		if e != nil {
			return domain.Order{}, false, e
		}
		loadedItems = append(loadedItems, loaded{item, p})
	}
	for _, loaded := range loadedItems {
		tag, err = tx.Exec(ctx, `UPDATE inventory SET available_quantity=available_quantity-$1,reserved_quantity=reserved_quantity+$1,version=version+1,updated_at=NOW() WHERE product_id=$2 AND available_quantity >= $1`, loaded.item.Quantity, loaded.item.ProductID)
		if err != nil {
			return domain.Order{}, false, err
		}
		if tag.RowsAffected() == 0 {
			return domain.Order{}, false, domain.ErrInsufficientStock
		}
	}
	now := time.Now().UTC()
	o := domain.Order{ID: uuid.New(), CustomerID: req.CustomerID, Status: "pending_payment", TotalAmount: total, Currency: currency, Version: 1, CreatedAt: now, UpdatedAt: now}
	_, err = tx.Exec(ctx, `INSERT INTO orders(id,customer_id,status,total_amount,currency,idempotency_key,created_at,updated_at) VALUES($1,$2,$3,$4,$5,$6,$7,$7)`, o.ID, o.CustomerID, o.Status, o.TotalAmount, o.Currency, key, now)
	if err != nil {
		return o, false, err
	}
	expires := now.Add(s.ReservationTTL)
	for _, loaded := range loadedItems {
		line, _ := domain.CalculateLine(loaded.product.Price, loaded.item.Quantity)
		oi := domain.OrderItem{ID: uuid.New(), ProductID: loaded.product.ID, SKU: loaded.product.SKU, Name: loaded.product.Name, Quantity: loaded.item.Quantity, UnitPrice: loaded.product.Price, TotalPrice: line, Currency: loaded.product.Currency}
		o.Items = append(o.Items, oi)
		_, err = tx.Exec(ctx, `INSERT INTO order_items(id,order_id,product_id,sku,product_name,quantity,unit_price,total_price,currency,created_at) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)`, oi.ID, o.ID, oi.ProductID, oi.SKU, oi.Name, oi.Quantity, oi.UnitPrice, oi.TotalPrice, oi.Currency, now)
		if err != nil {
			return o, false, err
		}
		_, err = tx.Exec(ctx, `INSERT INTO reservations(id,order_id,product_id,quantity,status,expires_at,created_at,updated_at) VALUES($1,$2,$3,$4,'active',$5,$6,$6)`, uuid.New(), o.ID, oi.ProductID, oi.Quantity, expires, now)
		if err != nil {
			return o, false, err
		}
	}
	_, err = tx.Exec(ctx, `INSERT INTO payments(id,order_id,status,amount,currency,created_at,updated_at) VALUES($1,$2,'pending',$3,$4,$5,$5)`, uuid.New(), o.ID, total, currency, now)
	if err != nil {
		return o, false, err
	}
	payload, _ := json.Marshal(map[string]any{"order_id": o.ID, "customer_id": o.CustomerID, "status": o.Status, "total_amount": o.TotalAmount, "currency": o.Currency, "items": o.Items})
	metadata, _ := json.Marshal(map[string]string{"correlation_id": correlationID, "source": "order-service"})
	_, err = tx.Exec(ctx, `INSERT INTO outbox_events(id,event_id,aggregate_id,aggregate_type,event_type,event_version,payload,metadata,status,created_at) VALUES($1,$1,$2,'order','OrderCreated',1,$3,$4,'pending',$5)`, uuid.New(), o.ID, payload, metadata, now)
	if err != nil {
		return o, false, err
	}
	response, _ := json.Marshal(o)
	_, err = tx.Exec(ctx, `UPDATE idempotency_keys SET resource_id=$1,response_code=201,response_body=$2,status='completed' WHERE customer_id=$3 AND idempotency_key=$4`, o.ID, response, o.CustomerID, key)
	if err != nil {
		return o, false, err
	}
	if err = tx.Commit(ctx); err != nil {
		return o, false, err
	}
	httpserver.OrdersCreated.Inc()
	httpserver.StockReservations.WithLabelValues("success").Add(float64(len(items)))
	return o, false, nil
}
func getOrderTx(ctx context.Context, q interface {
	QueryRow(context.Context, string, ...any) pgx.Row
	Query(context.Context, string, ...any) (pgx.Rows, error)
}, id uuid.UUID) (domain.Order, error) {
	var o domain.Order
	err := q.QueryRow(ctx, `SELECT id,customer_id,status,total_amount,currency,version,created_at,updated_at FROM orders WHERE id=$1`, id).Scan(&o.ID, &o.CustomerID, &o.Status, &o.TotalAmount, &o.Currency, &o.Version, &o.CreatedAt, &o.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return o, domain.ErrNotFound
	}
	if err != nil {
		return o, err
	}
	rows, err := q.Query(ctx, `SELECT id,product_id,sku,product_name,quantity,unit_price,total_price,currency FROM order_items WHERE order_id=$1 ORDER BY id`, id)
	if err != nil {
		return o, err
	}
	defer rows.Close()
	for rows.Next() {
		var i domain.OrderItem
		if err := rows.Scan(&i.ID, &i.ProductID, &i.SKU, &i.Name, &i.Quantity, &i.UnitPrice, &i.TotalPrice, &i.Currency); err != nil {
			return o, err
		}
		o.Items = append(o.Items, i)
	}
	return o, rows.Err()
}
func (s Service) Get(ctx context.Context, id uuid.UUID) (domain.Order, error) {
	return getOrderTx(ctx, s.DB, id)
}
func (s Service) List(ctx context.Context, customer, status string, limit, offset int) ([]domain.Order, error) {
	rows, err := s.DB.Query(ctx, `SELECT id,customer_id,status,total_amount,currency,version,created_at,updated_at FROM orders WHERE ($1='' OR customer_id::text=$1) AND ($2='' OR status=$2) ORDER BY created_at DESC LIMIT $3 OFFSET $4`, customer, status, limit, offset)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []domain.Order
	for rows.Next() {
		var o domain.Order
		if err := rows.Scan(&o.ID, &o.CustomerID, &o.Status, &o.TotalAmount, &o.Currency, &o.Version, &o.CreatedAt, &o.UpdatedAt); err != nil {
			return nil, err
		}
		out = append(out, o)
	}
	return out, rows.Err()
}
func (s Service) Cancel(ctx context.Context, id uuid.UUID) error {
	tx, err := s.DB.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	var status string
	if err = tx.QueryRow(ctx, `SELECT status FROM orders WHERE id=$1 FOR UPDATE`, id).Scan(&status); errors.Is(err, pgx.ErrNoRows) {
		return domain.ErrNotFound
	} else if err != nil {
		return err
	}
	if status != "pending_payment" && status != "payment_failed" {
		return domain.ErrInvalidStatus
	}
	rows, err := tx.Query(ctx, `UPDATE reservations SET status='released',updated_at=NOW() WHERE order_id=$1 AND status='active' RETURNING product_id,quantity`, id)
	if err != nil {
		return err
	}
	type pair struct {
		id uuid.UUID
		q  int64
	}
	var ps []pair
	for rows.Next() {
		var p pair
		if err := rows.Scan(&p.id, &p.q); err != nil {
			return err
		}
		ps = append(ps, p)
	}
	rows.Close()
	for _, p := range ps {
		if _, err = tx.Exec(ctx, `UPDATE inventory SET available_quantity=available_quantity+$1,reserved_quantity=reserved_quantity-$1,version=version+1,updated_at=NOW() WHERE product_id=$2 AND reserved_quantity >= $1`, p.q, p.id); err != nil {
			return err
		}
	}
	_, err = tx.Exec(ctx, `UPDATE orders SET status='cancelled',version=version+1,updated_at=NOW() WHERE id=$1`, id)
	if err != nil {
		return err
	}
	payload, _ := json.Marshal(map[string]any{"order_id": id})
	_, err = tx.Exec(ctx, `INSERT INTO outbox_events(id,event_id,aggregate_id,aggregate_type,event_type,event_version,payload,metadata,status,created_at) VALUES($1,$1,$2,'order','OrderCancelled',1,$3,'{}','pending',NOW())`, uuid.New(), id, payload)
	if err != nil {
		return err
	}
	if err = tx.Commit(ctx); err == nil {
		httpserver.OrdersCancelled.Inc()
	}
	return err
}
func (s Service) Reservations(ctx context.Context, id uuid.UUID) ([]domain.Reservation, error) {
	rows, err := s.DB.Query(ctx, `SELECT id,order_id,product_id,quantity,status,expires_at,created_at,updated_at FROM reservations WHERE order_id=$1`, id)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []domain.Reservation
	for rows.Next() {
		var v domain.Reservation
		if err := rows.Scan(&v.ID, &v.OrderID, &v.ProductID, &v.Quantity, &v.Status, &v.ExpiresAt, &v.CreatedAt, &v.UpdatedAt); err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, rows.Err()
}
func (s Service) Payment(ctx context.Context, id uuid.UUID) (domain.Payment, error) {
	var p domain.Payment
	err := s.DB.QueryRow(ctx, `SELECT id,order_id,status,amount,currency,provider_reference,created_at,updated_at FROM payments WHERE order_id=$1`, id).Scan(&p.ID, &p.OrderID, &p.Status, &p.Amount, &p.Currency, &p.ProviderReference, &p.CreatedAt, &p.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return p, domain.ErrNotFound
	}
	return p, err
}

type Handler struct{ Service Service }

func (h Handler) Routes() http.Handler {
	r := chi.NewRouter()
	r.Post("/", h.checkout)
	r.Get("/", h.list)
	r.Get("/{id}", h.get)
	r.Post("/{id}/cancel", h.cancel)
	r.Get("/{id}/reservations", h.reservations)
	r.Get("/{id}/payment", h.payment)
	return r
}
func orderID(w http.ResponseWriter, r *http.Request) (uuid.UUID, bool) {
	id, e := uuid.Parse(chi.URLParam(r, "id"))
	if e != nil {
		httpserver.Error(w, r, 422, "VALIDATION_ERROR", "invalid UUID", nil)
		return id, false
	}
	return id, true
}
func orderErr(w http.ResponseWriter, r *http.Request, e error) {
	switch {
	case errors.Is(e, domain.ErrNotFound):
		httpserver.Error(w, r, 404, "ORDER_NOT_FOUND", "order or product not found", nil)
	case errors.Is(e, domain.ErrInsufficientStock):
		httpserver.StockReservations.WithLabelValues("failure").Inc()
		httpserver.Error(w, r, 409, "INSUFFICIENT_STOCK", "not enough stock for product", nil)
	case errors.Is(e, domain.ErrInactiveProduct):
		httpserver.Error(w, r, 409, "PRODUCT_INACTIVE", "product is inactive", nil)
	case errors.Is(e, domain.ErrConflict):
		httpserver.Idempotency.WithLabelValues("conflict").Inc()
		httpserver.Error(w, r, 409, "IDEMPOTENCY_CONFLICT", "idempotency key was used with another request", nil)
	case errors.Is(e, domain.ErrRequestInProgress):
		httpserver.Error(w, r, 409, "REQUEST_IN_PROGRESS", "request is being processed", nil)
	case errors.Is(e, domain.ErrInvalidStatus):
		httpserver.Error(w, r, 409, "INVALID_ORDER_STATUS", "order cannot transition from its current status", nil)
	default:
		httpserver.Error(w, r, 422, "VALIDATION_ERROR", e.Error(), nil)
	}
}
func (h Handler) checkout(w http.ResponseWriter, r *http.Request) {
	key := strings.TrimSpace(r.Header.Get("Idempotency-Key"))
	if key == "" || len(key) > 255 {
		httpserver.Error(w, r, 400, "IDEMPOTENCY_KEY_REQUIRED", "Idempotency-Key is required", nil)
		return
	}
	var in domain.CheckoutRequest
	if !httpserver.Decode(w, r, &in) {
		return
	}
	if in.CustomerID == uuid.Nil {
		httpserver.Error(w, r, 422, "VALIDATION_ERROR", "customer_id is required", nil)
		return
	}
	o, replay, e := h.Service.Checkout(r.Context(), in, key, httpserver.RequestID(r.Context()))
	if e != nil {
		orderErr(w, r, e)
		return
	}
	if replay {
		httpserver.Idempotency.WithLabelValues("replay").Inc()
	}
	httpserver.JSON(w, 201, o)
}
func (h Handler) get(w http.ResponseWriter, r *http.Request) {
	id, ok := orderID(w, r)
	if !ok {
		return
	}
	o, e := h.Service.Get(r.Context(), id)
	if e != nil {
		orderErr(w, r, e)
		return
	}
	httpserver.JSON(w, 200, o)
}
func (h Handler) list(w http.ResponseWriter, r *http.Request) {
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	if limit < 1 || limit > 100 {
		limit = 20
	}
	offset, _ := strconv.Atoi(r.URL.Query().Get("offset"))
	out, e := h.Service.List(r.Context(), r.URL.Query().Get("customer_id"), r.URL.Query().Get("status"), limit, offset)
	if e != nil {
		orderErr(w, r, e)
		return
	}
	httpserver.JSON(w, 200, map[string]any{"items": out, "limit": limit, "offset": offset})
}
func (h Handler) cancel(w http.ResponseWriter, r *http.Request) {
	id, ok := orderID(w, r)
	if !ok {
		return
	}
	if e := h.Service.Cancel(r.Context(), id); e != nil {
		orderErr(w, r, e)
		return
	}
	o, _ := h.Service.Get(r.Context(), id)
	httpserver.JSON(w, 200, o)
}
func (h Handler) reservations(w http.ResponseWriter, r *http.Request) {
	id, ok := orderID(w, r)
	if !ok {
		return
	}
	v, e := h.Service.Reservations(r.Context(), id)
	if e != nil {
		orderErr(w, r, e)
		return
	}
	httpserver.JSON(w, 200, map[string]any{"items": v})
}
func (h Handler) payment(w http.ResponseWriter, r *http.Request) {
	id, ok := orderID(w, r)
	if !ok {
		return
	}
	v, e := h.Service.Payment(r.Context(), id)
	if e != nil {
		orderErr(w, r, e)
		return
	}
	httpserver.JSON(w, 200, v)
}

var _ = fmt.Sprintf
