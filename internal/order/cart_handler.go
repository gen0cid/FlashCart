package order

import (
	"errors"
	"net/http"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"

	"github.com/yourusername/flashcart/internal/domain"
	"github.com/yourusername/flashcart/internal/httpserver"
)

type CartHandler struct{ Service Service }

func (h CartHandler) Routes() http.Handler {
	r := chi.NewRouter()
	r.Get("/{customer_id}", h.get)
	r.Put("/{customer_id}/items/{product_id}", h.put)
	r.Delete("/{customer_id}/items/{product_id}", h.deleteItem)
	r.Delete("/{customer_id}", h.clear)
	r.Post("/{customer_id}/checkout", h.checkout)
	return r
}
func cartIDs(w http.ResponseWriter, r *http.Request, product bool) (uuid.UUID, uuid.UUID, bool) {
	cid, e := uuid.Parse(chi.URLParam(r, "customer_id"))
	if e != nil {
		httpserver.Error(w, r, 422, "VALIDATION_ERROR", "invalid customer UUID", nil)
		return cid, uuid.Nil, false
	}
	if !product {
		return cid, uuid.Nil, true
	}
	pid, e := uuid.Parse(chi.URLParam(r, "product_id"))
	if e != nil {
		httpserver.Error(w, r, 422, "VALIDATION_ERROR", "invalid product UUID", nil)
		return cid, pid, false
	}
	return cid, pid, true
}
func (h CartHandler) get(w http.ResponseWriter, r *http.Request) {
	cid, _, ok := cartIDs(w, r, false)
	if !ok {
		return
	}
	c, e := h.Service.Cart.Get(r.Context(), cid)
	if errors.Is(e, domain.ErrNotFound) {
		httpserver.Error(w, r, 404, "CART_NOT_FOUND", "cart not found", nil)
		return
	}
	if e != nil {
		httpserver.Error(w, r, 503, "SERVICE_UNAVAILABLE", "cart storage unavailable", nil)
		return
	}
	httpserver.JSON(w, 200, c)
}
func (h CartHandler) put(w http.ResponseWriter, r *http.Request) {
	cid, pid, ok := cartIDs(w, r, true)
	if !ok {
		return
	}
	var in struct {
		Quantity int64 `json:"quantity"`
	}
	if !httpserver.Decode(w, r, &in) {
		return
	}
	if in.Quantity < 1 || in.Quantity > h.Service.MaxQuantity {
		httpserver.Error(w, r, 422, "VALIDATION_ERROR", "invalid quantity", nil)
		return
	}
	var active bool
	var price int64
	var currency string
	e := h.Service.DB.QueryRow(r.Context(), `SELECT status='active',price,currency FROM products WHERE id=$1`, pid).Scan(&active, &price, &currency)
	if e != nil {
		httpserver.Error(w, r, 404, "PRODUCT_NOT_FOUND", "product not found", nil)
		return
	}
	if !active {
		httpserver.Error(w, r, 409, "PRODUCT_INACTIVE", "product is inactive", nil)
		return
	}
	c, e := h.Service.Cart.PutItem(r.Context(), cid, domain.CartItem{ProductID: pid, Quantity: in.Quantity, UnitPrice: price, Currency: currency})
	if e != nil {
		httpserver.Error(w, r, 503, "SERVICE_UNAVAILABLE", "cart storage unavailable", nil)
		return
	}
	httpserver.CartOperations.WithLabelValues("put").Inc()
	httpserver.JSON(w, 200, c)
}
func (h CartHandler) deleteItem(w http.ResponseWriter, r *http.Request) {
	cid, pid, ok := cartIDs(w, r, true)
	if !ok {
		return
	}
	if e := h.Service.Cart.DeleteItem(r.Context(), cid, pid); e != nil {
		httpserver.Error(w, r, 404, "CART_NOT_FOUND", "cart not found", nil)
		return
	}
	httpserver.CartOperations.WithLabelValues("delete").Inc()
	w.WriteHeader(204)
}
func (h CartHandler) clear(w http.ResponseWriter, r *http.Request) {
	cid, _, ok := cartIDs(w, r, false)
	if !ok {
		return
	}
	if e := h.Service.Cart.Clear(r.Context(), cid); e != nil {
		httpserver.Error(w, r, 503, "SERVICE_UNAVAILABLE", "cart storage unavailable", nil)
		return
	}
	httpserver.CartOperations.WithLabelValues("clear").Inc()
	w.WriteHeader(204)
}
func (h CartHandler) checkout(w http.ResponseWriter, r *http.Request) {
	cid, _, ok := cartIDs(w, r, false)
	if !ok {
		return
	}
	key := r.Header.Get("Idempotency-Key")
	if key == "" {
		httpserver.Error(w, r, 400, "IDEMPOTENCY_KEY_REQUIRED", "Idempotency-Key is required", nil)
		return
	}
	c, e := h.Service.Cart.Get(r.Context(), cid)
	if errors.Is(e, domain.ErrNotFound) || len(c.Items) == 0 {
		httpserver.Error(w, r, 409, "CART_EMPTY", "cart is empty", nil)
		return
	}
	if e != nil {
		httpserver.Error(w, r, 503, "SERVICE_UNAVAILABLE", "cart storage unavailable", nil)
		return
	}
	req := domain.CheckoutRequest{CustomerID: cid}
	for _, i := range c.Items {
		req.Items = append(req.Items, domain.CheckoutItem{ProductID: i.ProductID, Quantity: i.Quantity})
	}
	o, _, e := h.Service.Checkout(r.Context(), req, key, httpserver.RequestID(r.Context()))
	if e != nil {
		orderErr(w, r, e)
		return
	}
	if e = h.Service.Cart.Clear(r.Context(), cid); e != nil {
		h.Service.Logger.Warn("cart clear after checkout failed", "customer_id", cid, "error", e)
	}
	httpserver.JSON(w, 201, o)
}
