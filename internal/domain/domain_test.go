package domain

import (
	"github.com/google/uuid"
	"math"
	"testing"
)

func TestProductValidate(t *testing.T) {
	valid := Product{SKU: "SKU", Name: "Name", Price: 1, Currency: "RUB", Status: "active"}
	if err := valid.Validate(); err != nil {
		t.Fatal(err)
	}
	valid.Price = 0
	if err := valid.Validate(); err == nil {
		t.Fatal("zero price accepted")
	}
}
func TestNormalizeItems(t *testing.T) {
	a, b := uuid.New(), uuid.New()
	got, err := NormalizeItems([]CheckoutItem{{ProductID: b, Quantity: 1}, {ProductID: a, Quantity: 2}, {ProductID: b, Quantity: 2}}, 5, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0].ProductID != a || got[1].Quantity != 3 {
		t.Fatalf("unexpected normalization: %#v", got)
	}
}
func TestAmounts(t *testing.T) {
	if got, err := CalculateLine(50, 2); err != nil || got != 100 {
		t.Fatalf("got %d, %v", got, err)
	}
	if _, err := CalculateLine(math.MaxInt64, 2); err == nil {
		t.Fatal("overflow accepted")
	}
	if _, err := AddAmount(math.MaxInt64, 1); err == nil {
		t.Fatal("sum overflow accepted")
	}
}
func TestRequestHashStable(t *testing.T) {
	id, p := uuid.New(), uuid.New()
	items := []CheckoutItem{{ProductID: p, Quantity: 1}}
	if RequestHash(id, items) != RequestHash(id, items) {
		t.Fatal("hash is unstable")
	}
}
func TestTransitions(t *testing.T) {
	if !CanTransition("pending_payment", "paid") {
		t.Fatal("valid transition rejected")
	}
	if CanTransition("paid", "cancelled") {
		t.Fatal("terminal order changed")
	}
}
