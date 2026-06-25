# Платёжный микросервис

Асинхронный микросервис приёма и обработки платежей на FastAPI + PostgreSQL + RabbitMQ с паттерном Outbox для гарантированной доставки событий.

---

## Стек

- **FastAPI** — REST API
- **SQLAlchemy 2.0 (asyncpg)** — асинхронная работа с PostgreSQL
- **Alembic** — миграции базы данных
- **RabbitMQ + FastStream** — очередь сообщений
- **Outbox pattern** — надёжная публикация событий без потерь
- **Docker Compose** — оркестрация всех сервисов

---

## Быстрый старт

```bash
docker compose up --build
```

- API: http://localhost:8000
- RabbitMQ UI: http://localhost:15672 (guest / guest)

При старте контейнер `api` автоматически прогоняет `alembic upgrade head`.

---

## API

Все запросы требуют заголовок `X-API-Key: secret-api-key`.

### Создать платёж

```bash
curl -s -X POST http://localhost:8000/api/v1/payments \
  -H "Content-Type: application/json" \
  -H "X-API-Key: secret-api-key" \
  -H "Idempotency-Key: order-12345" \
  -d '{
    "amount": "99.99",
    "currency": "USD",
    "description": "Заказ #12345",
    "metadata": {"order_id": "12345", "customer": "alice"},
    "webhook_url": "https://example.com/webhooks/payment"
  }' | jq
```

Ответ (HTTP 202):
```json
{
  "payment_id": "3fa85f64-5717-4562-b3fc-2c963f66afa6",
  "status": "pending",
  "created_at": "2024-01-01T12:00:00Z"
}
```

Повторный запрос с тем же `Idempotency-Key` вернёт тот же ответ без создания дубликата.

### Получить платёж

```bash
curl -s http://localhost:8000/api/v1/payments/<payment_id> \
  -H "X-API-Key: secret-api-key" | jq
```

Ответ (HTTP 200):
```json
{
  "id": "3fa85f64-5717-4562-b3fc-2c963f66afa6",
  "amount": "99.99",
  "currency": "USD",
  "description": "Заказ #12345",
  "metadata": {"order_id": "12345", "customer": "alice"},
  "status": "succeeded",
  "idempotency_key": "order-12345",
  "webhook_url": "https://example.com/webhooks/payment",
  "created_at": "2024-01-01T12:00:00Z",
  "processed_at": "2024-01-01T12:00:04Z"
}
```

### Health check

```bash
curl http://localhost:8000/health
# {"status": "ok"}
```

---

## Архитектура

### Outbox Pattern

Платёж и событие записываются в одной транзакции — если сервис упадёт до публикации в RabbitMQ, фоновый поллер подхватит событие при восстановлении.


### Dead-Letter Queue

Сообщения, по которым исчерпаны все попытки webhook, публикуются в `payments.dlx` (FANOUT) и оседают в `payments.dead`. Очередь можно просмотреть в RabbitMQ UI.

### Идемпотентность

Каждый `POST /api/v1/payments` должен содержать заголовок `Idempotency-Key`. Ключ хранится в БД с UNIQUE-ограничением. Повторный запрос с тем же ключом вернёт оригинальный ответ — безопасно повторять при сетевых ошибках.

### Аутентификация

Статический API-ключ через заголовок `X-API-Key`. Значение задаётся переменной окружения `API_KEY`.

---

## Конфигурация

| Переменная | По умолчанию | Описание |
|---|---|---|
| `DATABASE_URL` | `postgresql+asyncpg://payments:payments@postgres:5432/payments` | Строка подключения к PostgreSQL |
| `RABBITMQ_URL` | `amqp://guest:guest@rabbitmq:5672/` | Строка подключения к RabbitMQ |
| `API_KEY` | `secret-api-key` | Ключ для заголовка X-API-Key |
| `OUTBOX_POLL_INTERVAL` | `1.0` | Интервал опроса outbox-таблицы (сек) |

---

## Миграции

```bash
# Применить миграции вручную внутри контейнера
docker compose exec api alembic upgrade head

# Создать новую миграцию после изменения моделей
alembic revision --autogenerate -m "описание изменения"
```

---

## Consumer отдельно

```bash
faststream run consumer.main:app
```