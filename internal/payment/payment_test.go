package payment

import (
	"context"
	"github.com/google/uuid"
	"testing"
)

func TestSimulator(t *testing.T) {
	id := uuid.Nil
	ok, err := (Simulator{Mode: "always_success"}).Success(context.Background(), id)
	if err != nil || !ok {
		t.Fatal("success mode failed")
	}
	ok, err = (Simulator{Mode: "always_fail"}).Success(context.Background(), id)
	if err != nil || ok {
		t.Fatal("failure mode failed")
	}
	a, _ := (Simulator{Mode: "deterministic"}).Success(context.Background(), id)
	b, _ := (Simulator{Mode: "deterministic"}).Success(context.Background(), id)
	if a != b {
		t.Fatal("deterministic mode changed")
	}
}
