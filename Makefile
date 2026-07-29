.PHONY: help build build-catalog build-order build-payment-worker run-catalog run-order run-payment-worker test test-unit test-integration test-race test-load lint fmt vet tidy docker-up docker-down docker-logs migrate-up migrate-down kafka-topics seed
help: ## Show commands
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST)
build: build-catalog build-order build-payment-worker ## Build all binaries
build-catalog: ## Build catalog
	go build -o bin/catalog-service ./cmd/catalog-service
build-order: ## Build order
	go build -o bin/order-service ./cmd/order-service
build-payment-worker: ## Build worker
	go build -o bin/payment-worker ./cmd/payment-worker
run-catalog: ## Run catalog
	go run ./cmd/catalog-service
run-order: ## Run order
	go run ./cmd/order-service
run-payment-worker: ## Run payment worker
	go run ./cmd/payment-worker
test: ## Run all tests
	go test ./...
test-unit: ## Run unit tests
	go test ./internal/...
test-integration: ## Run integration tests
	go test -tags=integration ./tests/integration/...
test-race: ## Run race detector
	go test -race ./...
test-load: ## Run load scenario
	sh scripts/load-test.sh
lint: ## Run golangci-lint
	golangci-lint run
fmt: ## Format
	gofmt -w cmd internal tests
vet: ## Vet
	go vet ./...
tidy: ## Tidy modules
	go mod tidy
docker-up: ## Start stack
	docker compose up --build
docker-down: ## Stop stack
	docker compose down
docker-logs: ## Follow logs
	docker compose logs -f
migrate-up: ## Apply migrations
	docker compose run --rm migrate
migrate-down: ## Roll back migration
	docker run --rm --network flashcart -v "$(CURDIR)/migrations:/migrations" migrate/migrate:v4.18.3 -path=/migrations -database="postgres://flashcart:flashcart@postgres:5432/flashcart?sslmode=disable" down 1
kafka-topics: ## Create topics
	docker compose run --rm kafka-init
seed: ## Load sample products
	docker compose exec -T postgres psql -U flashcart -d flashcart -f /dev/stdin < scripts/seed.sql
