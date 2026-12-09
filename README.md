# OrderFlow

Мой pet-проект для портфолио: распределённая обработка заказов на FastAPI + Kafka.
Делаю, чтобы на собеседованиях говорить не только про CRUD, но и про то, что
происходит с заказом, когда брокер недоступен, консьюмер упал или клиент дважды
нажал «Купить». Репозиторий называется `FastApi_PAT`, потому что создавался
под конкретную вакансию — не стал переименовывать.

**Статус:** в активной разработке. Фаза 0 (инфраструктура) закрыта, Фаза 1
(сквозной сценарий заказа) в работе. Смотри `Roadmap` ниже.

---

## Что делает

Клиент делает `POST /api/v1/orders`, получает `202 Accepted` и `order_id`.
Дальше всё идёт асинхронно: событие `order.created` улетает в Kafka,
inventory-сервис резервирует товар, order-сервис обновляет статус в БД
и в Redis. Клиент опрашивает `GET /api/v1/orders/{id}` и видит актуальный
статус — `PENDING` → `RESERVED` → `PAID` → `COMPLETED` (или `FAILED`
с компенсацией резерва).

Смысл не в «интернет-магазине», а в том, чтобы показать:

- transactional outbox вместо «отправили в Kafka и надеемся»;
- идемпотентность на двух уровнях — API (`Idempotency-Key`) и consumer (`processed_events`);
- saga с компенсациями, потому что распределённых транзакций не бывает;
- DLQ для «ядовитых» сообщений, чтобы один битый payload не блокировал топик.

## Стек

Осознанно узкий, без зоопарка. Всё, что ниже, реально используется в коде,
а не «для галочки в резюме».

| Слой | Что |
|---|---|
| **Язык** | Python 3.12 · async на всём I/O-пути |
| **HTTP** | FastAPI (ASGI) · Pydantic v2 |
| **БД** | PostgreSQL 16 · SQLAlchemy 2.0 async · Alembic |
| **Kafka** | aiokafka · KRaft без ZooKeeper |
| **Кэш / rate limit** | Redis 7 (async) |
| **Наблюдаемость** | structlog · Prometheus + Grafana · OpenTelemetry → Jaeger |
| **Инфра** | Docker · docker-compose · позже Kubernetes + Helm |
| **Качество и тесты** | ruff · mypy strict · pytest · testcontainers · hypothesis · pre-commit |
| **Пакеты** | uv workspaces (монорепо) |

## Архитектура
```mermaid
flowchart TB
    %% ===== Клиенты =====
    subgraph CLIENTS["👤 Клиенты"]
        direction LR
        C1["Browser / Mobile"]
        C2["curl / Postman"]
    end

    %% ===== Edge =====
    subgraph EDGE["🚪 Edge"]
        GW["api-gateway<br/><small>JWT · rate limit · routing</small>"]
    end

    %% ===== Сервисы =====
    subgraph SVC["⚙️ Services (Фаза 1)"]
        direction TB
        ORD["order-service<br/><small>:8002 · REST + consumers</small>"]
        INV["inventory-service<br/><small>:8003 · consumer</small>"]
        RELAY["outbox-relay<br/><small>worker · at-least-once</small>"]
    end

    %% ===== Инфраструктура =====
    subgraph INFRA["🗄️ Infrastructure (docker-compose)"]
        direction LR
        PG[("PostgreSQL 16<br/><small>:5432 · order_db, inventory_db</small>")]
        KAFKA[["Kafka KRaft<br/><small>:9092 · order.created, inventory.*</small>"]]
        REDIS[("Redis 7<br/><small>:6379 · read-model, idempotency</small>")]
    end

    %% ===== Observability (Фаза 5) =====
    subgraph OBS["📊 Observability (план)"]
        direction LR
        PROM["Prometheus"]
        GRAF["Grafana"]
        JAEG["Jaeger"]
    end

    %% ===== Потоки =====
    C1 & C2 -->|HTTPS · JSON| GW
    GW -->|"REST · POST /orders, GET /orders/{id}"| ORD

    ORD -->|"SQL: order + outbox (одна tx)"| PG
    ORD -->|"read-model · idempotency"| REDIS
    ORD -. "outbox_events WHERE published_at IS NULL" .-> RELAY

    RELAY -->|"produce: order.created"| KAFKA
    KAFKA -->|"consume: order.created"| INV
    INV -->|"SQL: stock-- (optimistic lock)"| PG
    INV -->|"produce: inventory.reserved / failed"| KAFKA
    KAFKA -->|"consume: inventory.*"| ORD

    ORD & INV -. "metrics / traces" .-> PROM
    PROM --> GRAF
    ORD & INV -. "spans" .-> JAEG

    %% ===== Клики =====
    click ORD "https://github.com/ftorion/FastApi_PAT/tree/main/services/order-service" "order-service"
    click INV "https://github.com/ftorion/FastApi_PAT/tree/main/services/inventory-service" "inventory-service"
    click RELAY "https://github.com/ftorion/FastApi_PAT/tree/main/services/order-service" "outbox-relay"
    click KAFKA "https://github.com/ftorion/FastApi_PAT/blob/main/docker-compose.yml" "docker-compose.yml"

    %% ===== Стили =====
    classDef client  fill:#e3f2fd,stroke:#1976d2,stroke-width:1px,color:#0d47a1
    classDef edge    fill:#fff3e0,stroke:#f57c00,stroke-width:1px,color:#e65100
    classDef service fill:#e8f5e9,stroke:#388e3c,stroke-width:1px,color:#1b5e20
    classDef worker  fill:#f3e5f5,stroke:#7b1fa2,stroke-width:1px,color:#4a148c
    classDef data    fill:#fce4ec,stroke:#c2185b,stroke-width:1px,color:#880e4f
    classDef broker  fill:#fff8e1,stroke:#ffa000,stroke-width:2px,color:#e65100
    classDef obs     fill:#eceff1,stroke:#546e7a,stroke-width:1px,stroke-dasharray: 4 4,color:#263238

    class C1,C2 client
    class GW edge
    class ORD,INV service
    class RELAY worker
    class PG,REDIS data
    class KAFKA broker
    class PROM,GRAF,JAEG obs
```

### Запуск инфраструктуры

```bash
docker compose up -d
```

Первая команда скачает образы (~500 МБ суммарно), дальше — секунды.
Дождись, пока `postgres`, `kafka` и `redis` станут `healthy`:

```bash
docker compose ps
```

### UI для отладки

Пока приложение не поднимается, посмотреть внутрь инфраструктуры можно через веб-интерфейсы:

| Что | URL | Данные для входа |
|---|---|---|
| **adminer** (PostgreSQL UI) | http://localhost:8080 | System: `PostgreSQL` · Server: `postgres` · User: `orderflow` · Password: `orderflow` · DB: `orderflow` |
| **kafka-ui** | http://localhost:8081 | без авторизации, кластер `orderflow` |

### Очистка

Полный сброс окружения (удалит все данные из PostgreSQL и Redis):

```bash
docker compose down -v
rm -rf .venv/
uv sync --all-packages --all-groups
```

### Карта эндпоинтов

```mermaid
flowchart LR
    C(("👤<br/>Клиент"))

    O["✅ <b>order-service</b> · :8002<br/><small>POST /api/v1/orders<br/>GET /api/v1/orders/{id}<br/>GET /health</small>"]
    I["✅ <b>inventory-service</b> · :8003<br/><small>GET /health<br/>Kafka consumer</small>"]
    A["🔒 <b>auth-service</b> · :8001<br/><small>register · login · refresh<br/>logout · jwks</small>"]
    AD["🔒 <b>admin-service</b> · :8007<br/><small>orders · users · dlq<br/>audit · flags</small>"]

    C ==>|"без auth"| O
    C -.->|"JWT"| A
    C -.->|"JWT · RBAC · 2FA"| AD

    classDef done   fill:#d4edda,stroke:#28a745,stroke-width:1.5px,color:#155724
    classDef future fill:#f8f9fa,stroke:#adb5bd,stroke-dasharray:4 4,color:#6c757d
    classDef client fill:#fff3cd,stroke:#ffc107,stroke-width:1.5px,color:#856404

    class O,I done
    class A,AD future
    class C client
```

**Легенда:** 🟢 реализовано (Фаза 1) · ⬜ пунктир — план (фазы 3–4). Полные спецификации эндпоинтов — в раскрывающихся секциях ниже.
