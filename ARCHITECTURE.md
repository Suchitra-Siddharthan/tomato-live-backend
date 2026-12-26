# Architecture

## Runtime and deployment boundary

`server.py` is a single Python 3.11 service using `http.server` and SQLite in WAL mode. SQLite stores actors, latest rider locations, orders, offers, payment event IDs, and order events. `init_db()` creates the schema and applies the additive `offers.batch_id` migration for existing databases. A single daemon dispatch worker consumes an in-process queue; only one application replica may use a Railway SQLite volume. The worker stops during SIGTERM shutdown.

The request handler validates inputs, authenticates HS256 bearer tokens, checks role and resource ownership, and returns a consistent JSON error envelope. `JWT_SECRET` must be at least 32 bytes and `WEBHOOK_SECRET` must be explicitly set. The evaluation actor endpoint is opt-in through `ENABLE_EVAL_ACTORS`. The service also reads `TOMATO_DB`, `HOST`, `PORT`, `RATE_LIMIT_PER_MINUTE`, and optional `CORS_ORIGIN`.

## Order, payment and dispatch flow

1. A customer creates an order with an `Idempotency-Key`. A unique constraint scoped to the customer makes retries return the same `PENDING_PAYMENT` order.
2. The payment webhook verifies HMAC-SHA256 over the timestamp and exact raw request body, checks the five-minute timestamp window and amount, and stores the unique event ID in the same transaction that changes an unpaid order to `PLACED`.
3. The restaurant advances the order to `ACCEPTED` and then `READY`. The READY handler only enqueues the order ID; it does not choose a rider or issue an offer.
4. The worker collects IDs for 500 ms to allow nearby READY orders to accumulate. It ranks those orders by local surge: nearby READY/unoffered order count divided by nearby available rider count within 2 km. This changes queue priority, not the nearest-rider rule.
5. For an order, the worker considers fresh rider locations (last ping within 60 seconds), checks active jobs and unexpired offers against capacity, and picks the nearest eligible rider within 10 km. When capacity permits, it groups at most two READY orders from the same restaurant with delivery locations within 1 km. The records share an internal `batch_id`, but each order has a separate 30-second offer to preserve the required offers API contract.
6. `BEGIN IMMEDIATE`, unique `(order_id,rider_id)` offer constraints, capacity reservations, and conditional assignment updates protect parallel dispatch and acceptance. If an offer expires, the worker closes it and excludes previously offered riders when selecting the next candidate. Acceptance after expiry returns a conflict.
7. The restaurant or assigned rider advances the order to pickup and delivery. Cancellation is permitted before pickup according to the role/state transition rules and closes outstanding offers in the same transaction.

## Location and tracking

Each five-second rider ping updates one actor row with the latest coordinate and timestamp. Riders older than 60 seconds are excluded from dispatch. The SSE gateway reads the latest rider row and emits a live location/ETA update without persisting a new event row for every ping. The `idx_actors_role_updated` and `idx_orders_dispatch_area` indexes support online-rider and localized READY-order lookups.

`GET /api/orders/{id}/track` authorizes the customer, restaurant, assigned rider or admin, sends an initial snapshot and then an SSE stream. Persisted order-state events include monotonically increasing per-order IDs; clients can resume them using `Last-Event-ID`. The gateway polls the latest location once per second and emits a non-persisted location event with an ETA computed from distance and the current rider ping. This keeps ping writes to one actor-row update while still delivering live updates. A disconnected client is handled as a normal stream close.

Persisted order-state event history currently has no retention policy. At sustained order volume, monitor SQLite growth and WAL checkpointing. A multi-instance deployment would require a shared durable queue/event system and a shared rate limiter; it is deliberately not enabled for this single-volume SQLite deployment.

## Support and rate limiting

`POST /api/support/ask` retrieves the order and rider location from SQLite through `tool_lookup_order`, then classifies the delay through `tool_classify_delay`. Answers include a status only when it exists in stored data. Delay classes include pending payment, restaurant preparation and unassigned rider.

POST requests are rate-limited per authenticated actor or unauthenticated source IP using a sliding 60-second in-memory window controlled by `RATE_LIMIT_PER_MINUTE`. This is effective for one process; it is not a distributed limit.

## Batching and surge behavior

Batching is constrained to two orders from one restaurant with delivery points no more than 1 km apart. The worker offers both to the same rider only when the rider has capacity for both; each offer is accepted independently. Surge priority is computed from local ready backlog relative to nearby available supply. It does not enlarge the dispatch radius or override nearest eligible rider selection.

## Operational assumptions

The Railway Docker deployment uses one replica, a persistent volume mounted at `/data`, and `TOMATO_DB=/data/tomato.sqlite3`. Set strong JWT credentials and the required webhook environment value in the deployment control plane; do not add credentials to source. Railway configuration and deployment are intentionally not changed by local testing.
