package domain

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"math"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"
)

var (
	ErrNotFound          = errors.New("not found")
	ErrConflict          = errors.New("conflict")
	ErrInsufficientStock = errors.New("insufficient stock")
	ErrInactiveProduct   = errors.New("inactive product")
	ErrInvalidStatus     = errors.New("invalid status")
	ErrRequestInProgress = errors.New("request in progress")
)

type Product struct {
	ID          uuid.UUID `json:"id"`
	SKU         string    `json:"sku"`
	Name        string    `json:"name"`
	Description string    `json:"description"`
	Price       int64     `json:"price"`
	Currency    string    `json:"currency"`
	Status      string    `json:"status"`
	Version     int64     `json:"version"`
	CreatedAt   time.Time `json:"created_at"`
	UpdatedAt   time.Time `json:"updated_at"`
}

func (p Product) Validate() error {
	if strings.TrimSpace(p.SKU) == "" || len(p.SKU) > 64 || strings.TrimSpace(p.Name) == "" || p.Price <= 0 {
		return errors.New("sku, name and a positive price are required")
	}
	if len(p.Currency) != 3 {
		return errors.New("currency must contain three characters")
	}
	if p.Status != "" && p.Status != "active" && p.Status != "inactive" {
		return ErrInvalidStatus
	}
	return nil
}

type Inventory struct {
	ProductID         uuid.UUID `json:"product_id"`
	AvailableQuantity int64     `json:"available_quantity"`
	ReservedQuantity  int64     `json:"reserved_quantity"`
	SoldQuantity      int64     `json:"sold_quantity"`
	Version           int64     `json:"version"`
	UpdatedAt         time.Time `json:"updated_at"`
}

type CartItem struct {
	ProductID uuid.UUID `json:"product_id"`
	Quantity  int64     `json:"quantity"`
	UnitPrice int64     `json:"unit_price"`
	Currency  string    `json:"currency"`
}
type Cart struct {
	ID         string     `json:"id"`
	CustomerID uuid.UUID  `json:"customer_id"`
	Items      []CartItem `json:"items"`
	CreatedAt  time.Time  `json:"created_at"`
	UpdatedAt  time.Time  `json:"updated_at"`
	ExpiresAt  time.Time  `json:"expires_at"`
}
type CheckoutItem struct {
	ProductID uuid.UUID `json:"product_id"`
	Quantity  int64     `json:"quantity"`
}
type CheckoutRequest struct {
	CustomerID uuid.UUID      `json:"customer_id"`
	Items      []CheckoutItem `json:"items"`
}
type OrderItem struct {
	ID         uuid.UUID `json:"id,omitempty"`
	ProductID  uuid.UUID `json:"product_id"`
	SKU        string    `json:"sku"`
	Name       string    `json:"name"`
	Quantity   int64     `json:"quantity"`
	UnitPrice  int64     `json:"unit_price"`
	TotalPrice int64     `json:"total_price"`
	Currency   string    `json:"currency,omitempty"`
}
type Order struct {
	ID          uuid.UUID   `json:"id"`
	CustomerID  uuid.UUID   `json:"customer_id"`
	Status      string      `json:"status"`
	TotalAmount int64       `json:"total_amount"`
	Currency    string      `json:"currency"`
	Items       []OrderItem `json:"items"`
	Version     int64       `json:"version,omitempty"`
	CreatedAt   time.Time   `json:"created_at"`
	UpdatedAt   time.Time   `json:"updated_at"`
}
type Reservation struct {
	ID        uuid.UUID `json:"id"`
	OrderID   uuid.UUID `json:"order_id"`
	ProductID uuid.UUID `json:"product_id"`
	Quantity  int64     `json:"quantity"`
	Status    string    `json:"status"`
	ExpiresAt time.Time `json:"expires_at"`
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}
type Payment struct {
	ID                uuid.UUID `json:"id"`
	OrderID           uuid.UUID `json:"order_id"`
	Status            string    `json:"status"`
	Amount            int64     `json:"amount"`
	Currency          string    `json:"currency"`
	ProviderReference *string   `json:"provider_reference,omitempty"`
	CreatedAt         time.Time `json:"created_at"`
	UpdatedAt         time.Time `json:"updated_at"`
}
type Event struct {
	EventID       uuid.UUID         `json:"event_id"`
	EventType     string            `json:"event_type"`
	EventVersion  int               `json:"event_version"`
	OccurredAt    time.Time         `json:"occurred_at"`
	AggregateID   uuid.UUID         `json:"aggregate_id"`
	AggregateType string            `json:"aggregate_type"`
	Payload       json.RawMessage   `json:"payload"`
	Metadata      map[string]string `json:"metadata"`
}

func NormalizeItems(items []CheckoutItem, maxItems int, maxQuantity int64) ([]CheckoutItem, error) {
	if len(items) == 0 || len(items) > maxItems {
		return nil, errors.New("invalid number of items")
	}
	merged := make(map[uuid.UUID]int64, len(items))
	for _, item := range items {
		if item.ProductID == uuid.Nil || item.Quantity <= 0 || item.Quantity > maxQuantity {
			return nil, errors.New("invalid item")
		}
		if merged[item.ProductID] > math.MaxInt64-item.Quantity || merged[item.ProductID]+item.Quantity > maxQuantity {
			return nil, errors.New("invalid quantity")
		}
		merged[item.ProductID] += item.Quantity
	}
	out := make([]CheckoutItem, 0, len(merged))
	for id, quantity := range merged {
		out = append(out, CheckoutItem{ProductID: id, Quantity: quantity})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ProductID.String() < out[j].ProductID.String() })
	return out, nil
}

func CalculateLine(price, quantity int64) (int64, error) {
	if price <= 0 || quantity <= 0 || price > math.MaxInt64/quantity {
		return 0, errors.New("invalid or overflowing amount")
	}
	return price * quantity, nil
}

func AddAmount(total, line int64) (int64, error) {
	if line < 0 || total > math.MaxInt64-line {
		return 0, errors.New("amount overflow")
	}
	return total + line, nil
}

func RequestHash(customerID uuid.UUID, items []CheckoutItem) string {
	body, _ := json.Marshal(struct {
		CustomerID uuid.UUID      `json:"customer_id"`
		Items      []CheckoutItem `json:"items"`
	}{customerID, items})
	sum := sha256.Sum256(body)
	return hex.EncodeToString(sum[:])
}

func CanTransition(from, to string) bool {
	allowed := map[string]map[string]bool{
		"pending_payment": {"paid": true, "payment_failed": true, "cancelled": true, "expired": true},
		"payment_failed":  {"cancelled": true},
	}
	return allowed[from][to]
}
