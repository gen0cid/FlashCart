# FlashCart

Production-like бэкенд высоконагруженного интернет-магазина, созданный на Go с использованием PostgreSQL, Redis, Kafka и Docker. Проект демонстрирует атомарное резервирование товаров, защиту от overselling, идемпотентность HTTP-запросов, паттерн Transactional Outbox, идемпотентную обработку событий и graceful shutdown.

## Архитектура и процесс оформления заказа

`catalog-service` предоставляет API товаров и складских остатков. `order-service` отвечает за корзины в Redis, оформление и хранение заказов, резервирование товаров, публикацию outbox-событий и обработку истёкших резервов. `payment-worker` читает события `OrderCreated` из топика `order-events`, состоящего из трёх партиций, и имитирует обработку платежа.

При оформлении заказа повторяющиеся позиции объединяются и сортируются по UUID товара. Актуальные сведения и цены загружаются из PostgreSQL. Одна транзакция условно уменьшает доступные остатки и создаёт заказ, снимки товарных позиций, резервы, ожидающий платёж, результат идемпотентного запроса и событие `OrderCreated`. При любой ошибке вся транзакция откатывается. Ограничения и условные обновления PostgreSQL являются финальным уровнем защиты от overselling; Redis никогда не выступает источником истины для складских остатков.

Outbox publisher получает строки через `FOR UPDATE SKIP LOCKED`, отправляет события с `order_id` в качестве Kafka key и повторяет неудачные попытки с экспоненциальной задержкой. Payment consumer записывает `processed_events` в одной транзакции с изменениями платежа, заказа и остатков. Благодаря этому доставка at-least-once не приводит к повторному бизнес-эффекту. Проект не гарантирует сквозную доставку exactly-once.

## Быстрый запуск

```bash
cp .env.example .env
docker compose up --build
make seed
```

Catalog API доступен по адресу `localhost:8081`, Order API — `localhost:8080`, Prometheus — `localhost:9090`. Для запуска Kafka UI и Redis Commander используйте:

```bash
docker compose --profile tools up --build
```

## Примеры API-запросов

```bash
# Создание товара
curl -X POST localhost:8081/api/v1/products -H "Content-Type: application/json" -d '{"sku":"PHONE-002","name":"Phone","description":"Demo","price":125000,"currency":"RUB","initial_quantity":10}'

# Получение списка товаров
curl localhost:8081/api/v1/products

# Добавление товара в корзину
curl -X PUT localhost:8080/api/v1/carts/CUSTOMER_UUID/items/PRODUCT_UUID -H "Content-Type: application/json" -d '{"quantity":2}'

# Получение корзины
curl localhost:8080/api/v1/carts/CUSTOMER_UUID

# Оформление заказа из корзины
curl -X POST localhost:8080/api/v1/carts/CUSTOMER_UUID/checkout -H "Idempotency-Key: checkout-1"

# Прямое создание заказа
curl -X POST localhost:8080/api/v1/orders -H "Content-Type: application/json" -H "Idempotency-Key: direct-1" -d '{"customer_id":"CUSTOMER_UUID","items":[{"product_id":"PRODUCT_UUID","quantity":1}]}'

# Получение заказа
curl localhost:8080/api/v1/orders/ORDER_UUID

# Отмена заказа
curl -X POST localhost:8080/api/v1/orders/ORDER_UUID/cancel

# Получение платежа
curl localhost:8080/api/v1/orders/ORDER_UUID/payment

# Проверка состояния и метрики
curl localhost:8080/health
curl localhost:8080/metrics
```

Замените `CUSTOMER_UUID`, `PRODUCT_UUID` и `ORDER_UUID` реальными идентификаторами.

## Данные, Redis и события

В PostgreSQL используются таблицы `products`, `inventory`, `orders`, `order_items`, `reservations`, `payments`, `outbox_events`, `processed_events` и `idempotency_keys`. Данные товара сохраняются в позициях заказа в виде неизменяемого снимка.

| Ключ Redis | Назначение | TTL | Источник истины |
|---|---|---:|---|
| `cart:{customer_id}` | Корзина в формате JSON | `REDIS_CART_TTL` | Redis |
| `product:{id}` | Cache-aside кеш товара | `REDIS_PRODUCT_TTL` | PostgreSQL |
| `inventory:{id}` | Кеш складского остатка | `REDIS_INVENTORY_TTL` | PostgreSQL |
| `reservation:{order}:{product}` | Дополнительное быстрое представление резерва | TTL резерва | PostgreSQL |
| `lock:inventory:{id}` | Кратковременная оптимизационная блокировка | TTL блокировки | Транзакция PostgreSQL |

События `OrderCreated`, `OrderPaid`, `PaymentFailed`, `OrderCancelled` и `ReservationExpired` публикуются в `order-events`. Payment worker обрабатывает только `OrderCreated`.

## Надёжность и сценарии отказа

При сбое товарного кеша Redis сервис читает данные из PostgreSQL и записывает ошибку в лог. Для операций с корзиной Redis необходим. Если Kafka недоступна, зафиксированные события остаются в outbox в ожидании публикации. Захваченные завершившимся publisher строки возвращаются в обработку после `OUTBOX_PROCESSING_TIMEOUT`.

Сбой worker до commit не создаёт бизнес-эффекта. Повторная доставка после commit распознаётся через `processed_events`. Истёкшие резервы освобождаются в PostgreSQL worker-процессом, безопасным для запуска в нескольких экземплярах. Конкурентный заказ может быть создан только в том случае, если условное обновление складского остатка изменило строку.

## Тестирование

```bash
make test
make test-race
make test-integration
make test-load
make vet
make lint
```

Unit-тесты проверяют валидацию, нормализацию позиций, стабильность hash запроса, переполнение денежных расчётов, переходы состояний, режимы симулятора платежей и расчёт задержки повторной попытки. Интеграционным тестам необходим Docker; они отделены build-тегом `integration`.

## Конфигурация

Все поддерживаемые переменные окружения и значения по умолчанию приведены в [.env.example](.env.example). Размер JSON-запросов ограничен, неизвестные поля запрещены, SQL-запросы параметризованы, логи имеют структурированный формат, request ID передаётся между слоями, контейнеры запускаются от непривилегированного пользователя.

## Известные ограничения

В проекте отсутствуют аутентификация, настоящий платёжный провайдер, доставка, скидки, возвраты, Schema Registry, Kubernetes, распределённая трассировка и межсервисный Catalog API. Проект предназначен для локальной production-like демонстрации.

Возможные улучшения: OpenTelemetry, дашборды Grafana, dead-letter topics, аутентификация, возвраты платежей, сервис доставки, load shedding и распределённый rate limiting.

Дополнительная информация приведена в документах об [архитектуре](docs/architecture.md), [конкурентной обработке](docs/concurrency.md) и [архитектурных решениях](docs/decisions/0001-stock-reservation.md).

Проект распространяется по лицензии MIT.
