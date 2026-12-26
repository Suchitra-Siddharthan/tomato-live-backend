# Tomato Live dispatch backend

Tomato Live is a single-deployable Python 3.11 API using the standard library, SQLite WAL, an asynchronous dispatch worker, and Server-Sent Events (SSE). It keeps the evaluation API contract and can be run locally without installing packages.

## Run locally

Set a fresh JWT signing key of at least 32 bytes and the mock payment key required by the evaluation contract:

```powershell
$bytes = New-Object byte[] 32
$rng = [Security.Cryptography.RandomNumberGenerator]::Create()
$rng.GetBytes($bytes)
$env:JWT_SECRET = [Convert]::ToBase64String($bytes)
$rng.Dispose()
$env:WEBHOOK_SECRET = 'whsec_aiopen_r2_test'
$env:ENABLE_EVAL_ACTORS = 'true'
python server.py
```

The service listens on port 8000 by default. Configure `PORT`, `HOST`, `TOMATO_DB`, `JWT_SECRET`, `WEBHOOK_SECRET`, `ENABLE_EVAL_ACTORS`, and `RATE_LIMIT_PER_MINUTE` through the environment. Startup fails if `JWT_SECRET` is shorter than 32 bytes, `WEBHOOK_SECRET` is missing, or the rate limit is not positive. Do not use test signing keys as production JWT credentials.

`POST /api/eval/actors` is disabled unless `ENABLE_EVAL_ACTORS=true`. It provisions the evaluation actors and returns their bearer tokens. Keep it enabled for evaluation and disable it afterward.

## API contract

All JSON errors use `{"error":{"code":"...","message":"..."}}`. Protected calls use `Authorization: Bearer <token>`.

* `POST /api/orders` (customer): JSON `{restaurant_id,lat,lng,total}` and an `Idempotency-Key` header. Orders start at `PENDING_PAYMENT`.
* `POST /api/orders/{id}/status`: JSON `{status}`. Restaurant and assigned-rider roles are checked against the order. The legal fulfillment flow is `PLACED → ACCEPTED → READY → PICKED_UP → DELIVERED`; cancellation is available before pickup.
* `POST /api/riders/{id}/location` (rider): JSON `{lat,lng}`. Location pings update the rider's latest coordinate and timestamp.
* `GET /api/riders/{id}/offers` and `POST /api/riders/{id}/offers/{offerId}/accept` (rider). An offer expires after 30 seconds.
* `GET /api/orders/{id}` and `GET /api/orders/{id}/track` (SSE). Tracking sends a current order snapshot, persisted order-state events and live rider locations/ETAs; clients can replay state events with `Last-Event-ID`.
* `POST /api/payments/webhook`: body `{"id":"event-id","type":"payment.succeeded","data":{"order_id":"...","amount":12.5}}` and `X-Signature: t=<unix seconds>,v1=<hex>`. The signature is HMAC-SHA256 of `<t>.<raw request body>` using `WEBHOOK_SECRET`; signatures outside the five-minute clock window and reused event IDs are rejected or treated idempotently.
* `POST /api/support/ask`: `{order_id,question}`. It reads persisted order state and rider location through `tool_lookup_order` and classifies delays through `tool_classify_delay`; it does not generate an order status.
* `GET /docs` serves the API documentation and `GET /openapi.json` serves its OpenAPI 3.0.3 document. `GET /health` is the health check.

The exact evaluation hook request and response examples are described in [openapi.json](openapi.json). The rider offer response remains `{"offers":[{"offer_id":"...","order_id":"..."}]}`. Paired orders are represented as two such offers to the same rider; the internal `batch_id` is not added to the required response shape.

## Dispatch, batching and surge

READY orders are added to an in-process queue and dispatched by a background worker, not by the request handler. The worker collects a short 500 ms batch window, prioritizes zones with the highest ratio of nearby READY orders to available riders (within 2 km), and still chooses the nearest eligible rider within the 10 km dispatch radius.

When that rider has enough capacity, the worker can offer two READY orders from the same restaurant whose delivery locations are within 1 km of each other as one internal route batch. Each order retains its own offer and must be accepted; capacity reservations include both open offers, so a rider is never offered more active work than their configured capacity. If an offer expires, the worker closes it and advances the order to another eligible rider.

Rider pings are designed for the required five-second interval: each ping updates one actor row. The SSE gateway reads the latest location and emits a live location/ETA event without appending a durable event for every ping. Riders with no ping in the last 60 seconds are excluded from dispatch. SQLite WAL and the location/dispatch indexes support the single-instance deployment; the queue, rate limiter, and live event stream are process-local, so do not run multiple replicas against this database.

## Tests and simulator

Run the complete local integration suite using temporary databases:

```powershell
python -m unittest -v
```

The suite covers authentication and authorization, validation and rate limiting, payment verification/idempotency, order state and cancellation, dispatch races, offer expiry, batch pairing, surge ordering, SSE/ETA, the 200-order/100-rider simulator, and 300-order dispatch and accepted-assignment benchmarks.

`python simulator.py --base http://localhost:8000` creates 200 orders and 100 riders that send location pings. Add `--dispatch` to pay the orders and verify rider offers, or `--accept` to accept offers and verify persisted assignments, uniqueness and rider capacity. Set `RATE_LIMIT_PER_MINUTE=2000` for the intentional dispatch burst.

## Deployment

See [deploy/railway/README.md](deploy/railway/README.md) for the Docker build, one-replica Railway service, `/data` persistent volume, environment settings and `/health` check. Railway deployment is a separate manual action; running tests or building the Docker image does not deploy anything.

The repository also retains a Render example in [render.yaml](render.yaml) and OCI instructions in [deploy/oci/README.md](deploy/oci/README.md).
