# Architecture

## System overview

Tomato Live is one Python 3.11 process. `server.py` uses the standard-library `ThreadingHTTPServer` for HTTP requests and starts one daemon dispatch worker. SQLite is the durable store; no external database, queue, cache, or AI provider is required.

```mermaid
flowchart LR
    Client[Customer, restaurant, rider, evaluator] --> HTTP[HTTP API and authentication]
    HTTP -->|orders, actors, locations, offers, payments| DB[(SQLite WAL)]
    HTTP -->|READY order ID| Queue[In-process dispatch queue]
    Queue --> Worker[Background dispatch worker]
    Worker -->|offers and assignments| DB
    DB -->|SSE snapshot, state events, latest rider location| Track[SSE tracking handler]
    Track --> Client
    HTTP --> Support[Support handler]
    Support --> Lookup[tool_lookup_order]
    Support --> Classify[tool_classify_delay]
    Lookup --> DB
    Classify --> DB
    Docker[Docker container on Railway] --> HTTP
    Volume[Persistent volume mounted at /data] --> DB
```

The Railway deployment uses the repository Dockerfile, one application replica, and a persistent volume mounted at `/data`. The database path is configured as `/data/tomato.sqlite3`. Do not scale this configuration to multiple replicas: the queue, rate limiter, and live event polling are process-local.

## Request and order flow

1. The HTTP handler parses the request, applies the process-local rate limit, validates inputs, and authenticates HS256 bearer tokens for protected routes.
2. A customer creates an order with an `Idempotency-Key`. A unique constraint on `(customer_id, idem_key)` makes retries for that customer resolve to the same order. Its initial state is `PENDING_PAYMENT`.
3. The payment webhook verifies HMAC-SHA256 over the timestamp and exact raw request body, checks the five-minute timestamp window and order amount, then records the unique event ID and moves a payable order to `PLACED` in a transaction.
4. The restaurant advances the order through `ACCEPTED` to `READY`. The READY request enqueues the order ID; rider selection and offer creation do not run in the HTTP handler.
5. The worker collects queued IDs for a 500 ms batching window and prioritizes orders by nearby ready demand relative to available rider supply within 2 km. Surge changes queue priority, not the nearest-rider rule.
6. For each order, the worker considers riders with a location update within 60 seconds, excludes riders without capacity and riders already offered that order, and selects the nearest eligible rider within 10 km of the restaurant's stored location. If that location is missing, it uses the order's delivery coordinates. Offers expire after 30 seconds.
7. If there is room, two READY orders from the same restaurant and within 1 km of each other can be offered to the same rider. Each order has its own offer and must be accepted separately.

The normal fulfillment state path is `PENDING_PAYMENT -> PLACED -> ACCEPTED -> READY -> PICKED_UP -> DELIVERED`. Cancellation is allowed before pickup according to the caller's role and the current state.

## SQLite data model

`init_db()` creates these tables and indexes:

| Table | Stored data and constraints |
| --- | --- |
| `actors` | Actor ID, role, token, capacity, latest latitude/longitude, and last update time. |
| `orders` | Customer/restaurant IDs, state, total, delivery coordinates, creation time, assigned rider, optimistic version, and idempotency key. `(customer_id, idem_key)` is unique. |
| `offers` | Order/rider pair, expiration, state, and optional batch ID. `(order_id, rider_id)` is unique. |
| `payments` | Unique payment event ID, order ID, and receipt time. The event ID is the idempotency key. |
| `order_events` | Persisted state/event payloads with a per-order sequence. `(order_id, seq)` is the primary key used for SSE replay. |

Indexes cover order status/creation, localized dispatch lookups, rider role/location freshness, offer state/expiry, and batch IDs. The schema uses additive initialization for the `offers.batch_id` column.

## Concurrency, capacity, and expiry

Dispatch and offer acceptance use SQLite transactions (`BEGIN IMMEDIATE`) and conditional updates. Capacity reservations count both active assigned orders and unexpired open offers. An order can only be assigned while it is READY and has no assigned rider. Unique offer constraints prevent repeat offers to the same rider for one order; competing acceptances cannot both assign the order. Expired offers are closed and previously offered riders are excluded when dispatch selects the next candidate. Acceptance of an expired or unavailable offer returns a conflict.

The background queue and worker are intentionally process-local. SQLite WAL and transaction locking protect writes for the supported single-instance deployment; they are not a replacement for a distributed queue or multi-instance coordination.

## Rider locations and live tracking

Each location ping updates one `actors` row with the latest coordinates and timestamp. No durable row is written for every ping. Riders whose last update is older than 60 seconds are excluded from dispatch.

`GET /api/orders/{id}/track` checks order ownership/role, sends an initial snapshot, then polls for persisted order events and the latest assigned-rider location. Persisted events have monotonically increasing per-order IDs and can be resumed with `Last-Event-ID`. Location events include an ETA computed from the latest coordinates; these location events are not persisted. The handler closes normally when the client disconnects and runs for at most 300 polling iterations before the client must reconnect.

Persisted order-event history has no retention policy. Monitor database and WAL growth at sustained volume.

## Support behavior

`POST /api/support/ask` retrieves the order and rider location from SQLite through `tool_lookup_order`, and classifies the stored delay state through `tool_classify_delay`. The response's `tool_calls` values are `lookup_order` and `classify_delay`. The implementation is database-backed and deterministic; it does not call an external LLM and does not persist a separate prompt or AI usage log.

## Evaluation actor safety

`POST /api/eval/actors` is gated by `ENABLE_EVAL_ACTORS`. It inserts the requested actors, but the current implementation then assigns coordinates to **all** rider and restaurant rows with a null latitude. This can modify existing records in a populated database. Use the endpoint only with a disposable local database unless that behavior has been changed and verified; do not use it to provision production test actors on an existing database.

## Configuration and trade-offs

| Choice | Benefit | Limitation |
| --- | --- | --- |
| Python standard library | Small deployment and no runtime package installation. | HTTP server and request handling remain intentionally simple. |
| SQLite WAL | Durable local transactions and straightforward single-instance deployment. | Not intended for multi-replica writes; backups and WAL growth need operational attention. |
| In-process queue and rate limiter | No separate queue/cache service and low operational overhead. | Work and rate-limit state are lost on restart and are not shared across replicas. |
| Latest-location row | Frequent pings overwrite one actor row rather than append a location history. | Historical movement is not retained; SSE computes location updates from the latest value. |
| Deterministic support tools | Order status and delay classifications are grounded in database data. | This is not a general-purpose conversational model and has no separate AI usage telemetry. |

The deployment variables and local setup are listed in `.env.example` and [README.md](README.md). `.env.example` contains placeholders only; the application reads environment variables directly and does not parse that file.
