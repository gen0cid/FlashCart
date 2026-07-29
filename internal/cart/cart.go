package cart

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"

	"github.com/yourusername/flashcart/internal/domain"
)

type Repository struct {
	Redis *redis.Client
	TTL   time.Duration
}

func key(id uuid.UUID) string { return "cart:" + id.String() }
func (r Repository) Get(ctx context.Context, customerID uuid.UUID) (domain.Cart, error) {
	b, err := r.Redis.Get(ctx, key(customerID)).Bytes()
	if errors.Is(err, redis.Nil) {
		return domain.Cart{}, domain.ErrNotFound
	}
	if err != nil {
		return domain.Cart{}, fmt.Errorf("get cart: %w", err)
	}
	var c domain.Cart
	if err = json.Unmarshal(b, &c); err != nil {
		return c, fmt.Errorf("decode cart: %w", err)
	}
	return c, nil
}
func (r Repository) PutItem(ctx context.Context, customerID uuid.UUID, item domain.CartItem) (domain.Cart, error) {
	c, err := r.Get(ctx, customerID)
	now := time.Now().UTC()
	if errors.Is(err, domain.ErrNotFound) {
		c = domain.Cart{ID: uuid.NewString(), CustomerID: customerID, CreatedAt: now}
	} else if err != nil {
		return c, err
	}
	found := false
	for i := range c.Items {
		if c.Items[i].ProductID == item.ProductID {
			c.Items[i] = item
			found = true
		}
	}
	if !found {
		c.Items = append(c.Items, item)
	}
	c.UpdatedAt = now
	c.ExpiresAt = now.Add(r.TTL)
	return c, r.save(ctx, c)
}
func (r Repository) DeleteItem(ctx context.Context, customerID, productID uuid.UUID) error {
	c, err := r.Get(ctx, customerID)
	if err != nil {
		return err
	}
	out := c.Items[:0]
	for _, item := range c.Items {
		if item.ProductID != productID {
			out = append(out, item)
		}
	}
	c.Items = out
	c.UpdatedAt = time.Now().UTC()
	return r.save(ctx, c)
}
func (r Repository) Clear(ctx context.Context, customerID uuid.UUID) error {
	return r.Redis.Del(ctx, key(customerID)).Err()
}
func (r Repository) save(ctx context.Context, c domain.Cart) error {
	b, err := json.Marshal(c)
	if err != nil {
		return err
	}
	return r.Redis.Set(ctx, key(c.CustomerID), b, r.TTL).Err()
}
