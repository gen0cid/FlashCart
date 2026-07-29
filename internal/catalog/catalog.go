package catalog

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
	"github.com/redis/go-redis/v9"

	"github.com/yourusername/flashcart/internal/domain"
	"github.com/yourusername/flashcart/internal/httpserver"
)

type Repository struct{ DB *pgxpool.Pool }

func scanProduct(row pgx.Row) (domain.Product, error) {
	var p domain.Product
	err := row.Scan(&p.ID, &p.SKU, &p.Name, &p.Description, &p.Price, &p.Currency, &p.Status, &p.Version, &p.CreatedAt, &p.UpdatedAt)
	return p, err
}
func (r Repository) Create(ctx context.Context, p domain.Product, quantity int64) (domain.Product, error) {
	tx, err := r.DB.Begin(ctx)
	if err != nil {
		return p, err
	}
	defer tx.Rollback(ctx)
	now := time.Now().UTC()
	p.ID = uuid.New()
	p.Status = "active"
	p.Version = 1
	p.CreatedAt = now
	p.UpdatedAt = now
	p.Currency = strings.ToUpper(p.Currency)
	_, err = tx.Exec(ctx, `INSERT INTO products(id,sku,name,description,price,currency,status,version,created_at,updated_at) VALUES($1,$2,$3,$4,$5,$6,$7,1,$8,$8)`, p.ID, p.SKU, p.Name, p.Description, p.Price, p.Currency, p.Status, now)
	if err != nil {
		return p, err
	}
	_, err = tx.Exec(ctx, `INSERT INTO inventory(product_id,available_quantity,updated_at) VALUES($1,$2,$3)`, p.ID, quantity, now)
	if err != nil {
		return p, err
	}
	return p, tx.Commit(ctx)
}
func (r Repository) Get(ctx context.Context, id uuid.UUID) (domain.Product, error) {
	p, err := scanProduct(r.DB.QueryRow(ctx, `SELECT id,sku,name,description,price,currency,status,version,created_at,updated_at FROM products WHERE id=$1`, id))
	if errors.Is(err, pgx.ErrNoRows) {
		return p, domain.ErrNotFound
	}
	return p, err
}
func (r Repository) List(ctx context.Context, limit, offset int, status, query string) ([]domain.Product, error) {
	rows, err := r.DB.Query(ctx, `SELECT id,sku,name,description,price,currency,status,version,created_at,updated_at FROM products WHERE ($1='' OR status=$1) AND ($2='' OR sku ILIKE '%'||$2||'%' OR name ILIKE '%'||$2||'%') ORDER BY created_at DESC LIMIT $3 OFFSET $4`, status, query, limit, offset)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []domain.Product
	for rows.Next() {
		p, err := scanProduct(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, p)
	}
	return out, rows.Err()
}
func (r Repository) Update(ctx context.Context, id uuid.UUID, name, description *string, price *int64, status *string, version int64) (domain.Product, error) {
	p, err := r.Get(ctx, id)
	if err != nil {
		return p, err
	}
	if name != nil {
		p.Name = *name
	}
	if description != nil {
		p.Description = *description
	}
	if price != nil {
		p.Price = *price
	}
	if status != nil {
		p.Status = *status
	}
	if err = p.Validate(); err != nil {
		return p, err
	}
	tag, err := r.DB.Exec(ctx, `UPDATE products SET name=$1,description=$2,price=$3,status=$4,version=version+1,updated_at=NOW() WHERE id=$5 AND version=$6`, p.Name, p.Description, p.Price, p.Status, id, version)
	if err != nil {
		return p, err
	}
	if tag.RowsAffected() == 0 {
		return p, domain.ErrConflict
	}
	return r.Get(ctx, id)
}
func (r Repository) AdjustStock(ctx context.Context, id uuid.UUID, delta int64) (domain.Inventory, error) {
	var i domain.Inventory
	err := r.DB.QueryRow(ctx, `UPDATE inventory SET available_quantity=available_quantity+$1,version=version+1,updated_at=NOW() WHERE product_id=$2 AND available_quantity+$1>=0 RETURNING product_id,available_quantity,reserved_quantity,sold_quantity,version,updated_at`, delta, id).Scan(&i.ProductID, &i.AvailableQuantity, &i.ReservedQuantity, &i.SoldQuantity, &i.Version, &i.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return i, domain.ErrConflict
	}
	return i, err
}
func (r Repository) Stock(ctx context.Context, id uuid.UUID) (domain.Inventory, error) {
	var i domain.Inventory
	err := r.DB.QueryRow(ctx, `SELECT product_id,available_quantity,reserved_quantity,sold_quantity,version,updated_at FROM inventory WHERE product_id=$1`, id).Scan(&i.ProductID, &i.AvailableQuantity, &i.ReservedQuantity, &i.SoldQuantity, &i.Version, &i.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return i, domain.ErrNotFound
	}
	return i, err
}

type Service struct {
	Repo                     Repository
	Redis                    *redis.Client
	ProductTTL, InventoryTTL time.Duration
	Logger                   *slog.Logger
}

func (s Service) Get(ctx context.Context, id uuid.UUID) (domain.Product, error) {
	key := "product:" + id.String()
	if s.Redis != nil {
		if b, err := s.Redis.Get(ctx, key).Bytes(); err == nil {
			var p domain.Product
			if json.Unmarshal(b, &p) == nil {
				httpserver.RedisOperations.WithLabelValues("hit").Inc()
				return p, nil
			}
		} else if err != redis.Nil {
			httpserver.RedisOperations.WithLabelValues("error").Inc()
		} else {
			httpserver.RedisOperations.WithLabelValues("miss").Inc()
		}
	}
	p, err := s.Repo.Get(ctx, id)
	if err == nil && s.Redis != nil {
		b, _ := json.Marshal(p)
		if e := s.Redis.Set(ctx, key, b, s.ProductTTL).Err(); e != nil {
			s.Logger.Warn("product cache set failed", "error", e)
		}
	}
	return p, err
}
func (s Service) Invalidate(ctx context.Context, id uuid.UUID) {
	if s.Redis != nil {
		if err := s.Redis.Del(ctx, "product:"+id.String(), "inventory:"+id.String()).Err(); err != nil {
			s.Logger.Warn("cache invalidation failed", "product_id", id, "error", err)
		}
	}
}

type Handler struct {
	Service Service
	Repo    Repository
}

func (h Handler) Routes() http.Handler {
	r := chi.NewRouter()
	r.Post("/", h.create)
	r.Get("/", h.list)
	r.Get("/{id}", h.get)
	r.Patch("/{id}", h.patch)
	r.Post("/{id}/stock", h.stock)
	r.Get("/{id}/stock", h.getStock)
	return r
}
func parseID(w http.ResponseWriter, r *http.Request) (uuid.UUID, bool) {
	id, err := uuid.Parse(chi.URLParam(r, "id"))
	if err != nil {
		httpserver.Error(w, r, 400, "VALIDATION_ERROR", "invalid UUID", nil)
		return id, false
	}
	return id, true
}
func mapError(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, domain.ErrNotFound):
		httpserver.Error(w, r, 404, "PRODUCT_NOT_FOUND", "product not found", nil)
	case errors.Is(err, domain.ErrConflict):
		httpserver.Error(w, r, 409, "CONFLICT", "concurrent update or invalid stock adjustment", nil)
	case httpserver.IsUniqueViolation(err):
		httpserver.Error(w, r, 409, "CONFLICT", "resource already exists", nil)
	default:
		httpserver.Error(w, r, 500, "INTERNAL_ERROR", "internal server error", nil)
	}
}
func (h Handler) create(w http.ResponseWriter, r *http.Request) {
	var in struct {
		SKU             string `json:"sku"`
		Name            string `json:"name"`
		Description     string `json:"description"`
		Price           int64  `json:"price"`
		Currency        string `json:"currency"`
		InitialQuantity int64  `json:"initial_quantity"`
	}
	if !httpserver.Decode(w, r, &in) {
		return
	}
	p := domain.Product{SKU: in.SKU, Name: in.Name, Description: in.Description, Price: in.Price, Currency: in.Currency}
	if err := p.Validate(); err != nil || in.InitialQuantity < 0 {
		httpserver.Error(w, r, 422, "VALIDATION_ERROR", "invalid product", nil)
		return
	}
	p, err := h.Repo.Create(r.Context(), p, in.InitialQuantity)
	if err != nil {
		mapError(w, r, err)
		return
	}
	httpserver.ProductsCreated.Inc()
	httpserver.JSON(w, 201, p)
}
func (h Handler) get(w http.ResponseWriter, r *http.Request) {
	id, ok := parseID(w, r)
	if !ok {
		return
	}
	p, err := h.Service.Get(r.Context(), id)
	if err != nil {
		mapError(w, r, err)
		return
	}
	httpserver.JSON(w, 200, p)
}
func (h Handler) list(w http.ResponseWriter, r *http.Request) {
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	if limit < 1 || limit > 100 {
		limit = 20
	}
	offset, _ := strconv.Atoi(r.URL.Query().Get("offset"))
	ps, err := h.Repo.List(r.Context(), limit, offset, r.URL.Query().Get("status"), r.URL.Query().Get("query"))
	if err != nil {
		mapError(w, r, err)
		return
	}
	httpserver.JSON(w, 200, map[string]any{"items": ps, "limit": limit, "offset": offset})
}
func (h Handler) patch(w http.ResponseWriter, r *http.Request) {
	id, ok := parseID(w, r)
	if !ok {
		return
	}
	var in struct {
		Name        *string `json:"name"`
		Description *string `json:"description"`
		Price       *int64  `json:"price"`
		Status      *string `json:"status"`
		Version     int64   `json:"version"`
	}
	if !httpserver.Decode(w, r, &in) {
		return
	}
	if in.Version < 1 {
		httpserver.Error(w, r, 422, "VALIDATION_ERROR", "version is required", nil)
		return
	}
	p, err := h.Repo.Update(r.Context(), id, in.Name, in.Description, in.Price, in.Status, in.Version)
	if err != nil {
		mapError(w, r, err)
		return
	}
	h.Service.Invalidate(r.Context(), id)
	httpserver.JSON(w, 200, p)
}
func (h Handler) stock(w http.ResponseWriter, r *http.Request) {
	id, ok := parseID(w, r)
	if !ok {
		return
	}
	var in struct {
		QuantityDelta int64  `json:"quantity_delta"`
		Reason        string `json:"reason"`
	}
	if !httpserver.Decode(w, r, &in) {
		return
	}
	if in.QuantityDelta == 0 || strings.TrimSpace(in.Reason) == "" {
		httpserver.Error(w, r, 422, "VALIDATION_ERROR", "quantity_delta and reason are required", nil)
		return
	}
	i, err := h.Repo.AdjustStock(r.Context(), id, in.QuantityDelta)
	if err != nil {
		mapError(w, r, err)
		return
	}
	h.Service.Invalidate(r.Context(), id)
	httpserver.JSON(w, 200, i)
}
func (h Handler) getStock(w http.ResponseWriter, r *http.Request) {
	id, ok := parseID(w, r)
	if !ok {
		return
	}
	i, err := h.Repo.Stock(r.Context(), id)
	if err != nil {
		mapError(w, r, err)
		return
	}
	httpserver.JSON(w, 200, i)
}

var _ = fmt.Sprintf
