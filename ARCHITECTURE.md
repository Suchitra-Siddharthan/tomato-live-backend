# Architecture

## Runtime

`server.py` is a single Python 3.10+ HTTP service built on the standard library. It uses SQLite in WAL mode for actors, orders, rider offers, payment event IDs, and persisted order events. A daemon worker consumes READY order IDs from an in-process queue, so dispatch work never runs in the request that changes an order to READY. The worker starts only in the service entry point; SIGTERM stops the HTTP listener and signals the worker before process exit.

## Request and order flow

1. A customer submits `POST /api/orders` with an `Idempotency-Key`. The service records the order as `PENDING_PAYMENT`.
2. The payment endpoint validates the signed raw request body, timestamp window, event ID, and amount. A valid success moves the order to `PLACED` once.
3. The restaurant advances the order through `ACCEPTED` to `READY`. READY queues dispatch.
4. The worker selects the nearest online rider within 10 km, accounts for active jobs and unexpired offers against rider capacity, then creates a 30-second offer. An expired offer is closed and the order is offered to the next eligible rider.
5. Offer acceptance uses `BEGIN IMMEDIATE` and a conditional update. Only one rider can claim an order, and capacity is checked inside the same transaction. The restaurant or assigned rider advances the order to pickup and delivery.
6. Rider pings update a single actor row. Riders older than 60 seconds are excluded. Tracking reads the durable per-order event stream over SSE and can resume with `Last-Event-ID`.

## State and concurrency rules

Legal order transitions are `PENDING_PAYMENT → PLACED → ACCEPTED → READY → PICKED_UP → DELIVERED`, plus cancellation before pickup. Rider assignment is stored separately from the status. Unique idempotency keys are scoped to the customer. Unique rider/order offers, serialized SQLite writes, conditional order updates, and capacity checks protect dispatch and acceptance races.

## Authentication and support

Bearer tokens are HS256 JWTs signed with `JWT_SECRET`. Each route checks the required role and resource ownership. `POST /api/eval/actors` only exists when `ENABLE_EVAL_ACTORS=true`. Support uses order lookup and delay-classification functions over persisted order data; answers include a status only when that status exists in the database.

## Deployment notes

Run one web instance with a persistent filesystem and set `TOMATO_DB` to a path on it. Keep the evaluation hook enabled only for the challenge period. Set strong secrets in the host's environment. OCI instructions and systemd/Nginx files are in `deploy/oci/`. The existing `render.yaml` is retained for a separate Render option. Multi-instance scaling requires moving the dispatch queue and event stream to shared infrastructure such as Redis or a durable message broker.
