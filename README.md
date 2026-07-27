# Order Service

Сервис для обработки заказов. Принимает заказы через Kafka, сохраняет в PostgreSQL
и отдаёт по HTTP API. Поддерживает повторные попытки записи, DLQ и кэширование.

## Содержание

- [Архитектура](#архитектура)
- [Структура проекта](#структура-проекта)
- [Требования](#требования)
- [Быстрый старт](#быстрый-старт)
- [Конфигурация](#конфигурация)
- [API](#api)
- [Kafka](#kafka)
- [Кэш](#кэш)
- [Тесты](#тесты)

---

## Архитектура

```
┌─────────────┐     ┌──────────────────────────────────────────┐     ┌──────────────┐
│             │     │               Order Service               │     │              │
│    Kafka    │────▶│  Consumer ──▶ Repository ──▶ Cache (map) │────▶│   Postgres   │
│   (topic)   │     │                   │                       │     │              │
│             │     │              HTTP Handler                 │     │              │
└─────────────┘     └──────────────────────────────────────────┘     └──────────────┘
       ▲                        │ (ошибки)
       │                        ▼
       │              ┌─────────────────┐
       └──────────────│   DLQ (topic)   │
                      └─────────────────┘
```

**Поток данных:**
1. `Consumer` читает сообщение из Kafka топика
2. Десериализует JSON в модель `Order`
3. `Repository` сохраняет заказ в PostgreSQL (с retry)
4. Заказ кладётся в in-memory кэш (не более 100 записей, TTL 5 мин)
5. При ошибках сообщение уходит в DLQ топик
6. `HTTP Handler` отдаёт заказ по `order_uid` — сначала из кэша, затем из БД

---

## Структура проекта

```
order-service/
├── cmd/
│   └── app/
│       └── main.go                 # Точка входа
├── config/
│   └── config.go                   # Структуры конфигурации
├── internal/
│   ├── consumers/
│   │   └── order_consumer.go       # Kafka consumer
│   ├── handlers/
│   │   └── order_handler.go        # HTTP handler
│   ├── models/
│   │   └── order.go                # Модели данных
│   ├── producers/
│   │   └── dlq_producer.go         # Kafka DLQ producer
│   └── repositories/
│       ├── order_repository.go     # PostgreSQL + cache
│       └── cache_test.go           # Unit тесты кэша
├── migrations/
│   └── *.sql                       # SQL миграции
├── .env.example                    # Пример переменных окружения
├── config.yaml                     # Пример yaml конфигурации
├── docker-compose.yml
└── README.md
```

---

## Требования

| Инструмент | Версия |
|------------|--------|
| Go         | 1.26+  |
| PostgreSQL | 15+    |
| Kafka      | 3.0+   |
| Docker     | 24+    |

---

## Быстрый старт

### 1. Клонировать репозиторий

```bash
git clone https://github.com/your-org/order-service.git
cd order-service
```

### 2. Запустить инфраструктуру

```bash
docker-compose up -d
```

### 3. Настроить переменные окружения

```bash
cp .env.example .env
```

Отредактировать `.env` под своё окружение (см. раздел [Конфигурация](#конфигурация)).

### 4. Применить миграции

```bash
psql $CONNECTION_STRING -f migrations/001_init.sql
```

### 5. Запустить сервис

```bash
go run ./cmd/app/...
```

---

## Конфигурация

Сервис поддерживает два способа конфигурации: **yaml файл** и **переменные окружения**.
Переменные окружения имеют приоритет над yaml.

### Переменные окружения

| Переменная          | Описание                        | Пример                                       |
|---------------------|---------------------------------|----------------------------------------------|
| `APP_NAME`          | Название сервиса                | `order-service`                              |
| `APP_VERSION`       | Версия сервиса                  | `1.0.0`                                      |
| `HTTP_HOST`         | HTTP хост                       | `0.0.0.0`                                    |
| `HTTP_PORT`         | HTTP порт                       | `8080`                                       |
| `CONNECTION_STRING` | Строка подключения к PostgreSQL | `postgres://user:pass@localhost:5432/orders` |
| `BROKERS`           | Kafka брокеры (через запятую)   | `localhost:9092`                             |
| `TOPIC`             | Kafka топик для чтения заказов  | `orders`                                     |
| `GROUP_ID`          | Kafka consumer group ID         | `order-service-group`                        |
| `MAX_RETRY`         | Кол-во попыток сохранения в БД  | `3`                                          |

### config.yaml

```yaml
app:
  name: order-service
  version: 1.0.0

http:
  host: 0.0.0.0
  port: 8080

consumer:
  brokers:
    - localhost:9092
  topic: orders
  group_id: order-service-group
  max_retry: 3

producer:
  brokers:
    - localhost:9092
  topic: orders-dlq

postgres:
  # Задаётся только через переменную окружения CONNECTION_STRING
```

---

## API

### GET /api/orders/{order_uid}

Получить заказ по идентификатору.

**Параметры пути:**

| Параметр    | Тип    | Описание             |
|-------------|--------|----------------------|
| `order_uid` | string | Уникальный ID заказа |

**Ответы:**

| Код | Описание                  |
|-----|---------------------------|
| 200 | Заказ найден              |
| 400 | Не передан order_uid      |
| 404 | Заказ не найден           |
| 500 | Внутренняя ошибка сервера |

**Пример запроса:**

```bash
curl http://localhost:8080/api/orders/b563feb7b2b84b6test
```

**Пример ответа `200 OK`:**

```json
{
  "order_uid": "b563feb7b2b84b6test",
  "track_number": "WBILMTESTTRACK",
  "entry": "WBIL",
  "delivery": {
    "name": "Test Testov",
    "phone": "+9720000000",
    "zip": "2639809",
    "city": "Kiryat Mozkin",
    "address": "Ploshad Mira 15",
    "region": "Kraiot",
    "email": "test@gmail.com"
  },
  "payment": {
    "transaction": "b563feb7b2b84b6test",
    "currency": "USD",
    "provider": "wbpay",
    "amount": 1817,
    "bank": "alpha",
    "delivery_cost": 1500,
    "goods_total": 317
  },
  "items": [
    {
      "chrt_id": 9934930,
      "track_number": "WBILMTESTTRACK",
      "price": 453,
      "name": "Mascaras",
      "brand": "Vivienne Sabo",
      "size": "0",
      "sale": 30,
      "total_price": 317,
      "status": 202
    }
  ],
  "locale": "en",
  "customer_id": "test",
  "delivery_service": "meest",
  "date_created": "2021-11-26T06:22:19Z"
}
```

**Пример ответа `404 Not Found`:**

```json
{
  "error": "ордер не найден"
}
```

---

## Kafka

### Consumer (входящие заказы)

Сервис читает сообщения из топика `orders`. Каждое сообщение — JSON с моделью заказа.

**Логика обработки:**
1. Десериализация JSON
2. Сохранение в PostgreSQL с retry (экспоненциальная задержка)
3. При исчерпании попыток — отправка в DLQ

### Producer (DLQ)

Сообщения, которые не удалось обработать, уходят в топик `orders-dlq` с заголовком `error`.

```
Topic:   orders-dlq
Headers: error: <причина ошибки>
Key:     <оригинальный key сообщения>
Value:   <оригинальный payload>
```

---

## Кэш

In-memory кэш на основе `map` с защитой `sync.RWMutex`.

| Параметр           | Значение                    |
|--------------------|-----------------------------|
| Максимум записей   | 100                         |
| TTL записи         | 5 минут                     |
| Прогрев при старте | 100 последних заказов из БД |

**Стратегия вытеснения:** при заполнении кэша сначала удаляются протухшие записи,
если таких нет — удаляется любая запись.

**Поток чтения:**

```
FindByUID
    │
    ├── кэш hit  ──▶ вернуть заказ
    │
    └── кэш miss ──▶ запрос в PostgreSQL ──▶ положить в кэш ──▶ вернуть заказ
```

---

## Тесты

### Unit тесты

```bash
go test ./...
```

### Unit тесты с покрытием

```bash
go test -cover ./...
```

### Интеграционные тесты

Требуют запущенного PostgreSQL.

```bash
CONNECTION_STRING="postgres://user:pass@localhost:5432/orders" \
  go test -tags=integration -v ./...
```

### Конкретный пакет

```bash
# Только кэш
go test -v ./internal/repositories/

# Только хендлеры
go test -v ./internal/handlers/
```