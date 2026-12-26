# Tomato Live Backend

Tomato Live is a single-instance Python 3.11 API for restaurant orders and rider dispatch. It uses the standard-library `http.server`, SQLite in WAL mode, a background dispatch worker, and Server-Sent Events (SSE). No third-party Python packages are required.

## Run locally

Install Python 3.11 or newer. The server reads configuration from process environment variables; it does not load `.env` files itself. `.env.example` is a reference template.

In PowerShell, set local values and start the service:

```powershell
$env:HOST = '127.0.0.1'
$env:PORT = '8000'
$env:TOMATO_DB = '.\tomato-local.sqlite3'
$env:JWT_SECRET = 'replace-with-a-random-value-at-least-32-bytes-long'
$env:WEBHOOK_SECRET = 'replace-with-a-local-only-webhook-secret'
$env:ENABLE_EVAL_ACTORS = 'false'
$env:RATE_LIMIT_PER_MINUTE = '120'
python server.py
```

`JWT_SECRET` must contain at least 32 bytes and `WEBHOOK_SECRET` must be non-empty. Generate unique local secrets; never copy production credentials into a local file or commit them. The server defaults to `HOST=0.0.0.0`, `PORT=8000`, `TOMATO_DB=tomato.sqlite3`, `ENABLE_EVAL_ACTORS=false`, and `RATE_LIMIT_PER_MINUTE=120`. `CORS_ORIGIN` is optional and defaults to empty. Railway supplies `PORT`; the Dockerfile sets `HOST` and `TOMATO_DB` for the mounted volume.

Check the service:

```powershell
Invoke-RestMethod http://localhost:8000/health
```

The API docs are at `http://localhost:8000/docs`; the OpenAPI document is at `http://localhost:8000/openapi.json`.

## Local evaluation actors

For a disposable local database only, enable the evaluation actor endpoint and request temporary actors:

```powershell
$env:ENABLE_EVAL_ACTORS = 'true'
$actorRequest = @{
  riders = 1
  restaurants = 1
  customers = 1
  near = @{ lat = 40.7128; lng = -74.0060 }
  rider_capacity = 2
} | ConvertTo-Json -Depth 4

$actors = Invoke-RestMethod `
  -Method Post `
  -Uri 'http://localhost:8000/api/eval/actors' `
  -ContentType 'application/json' `
  -Body $actorRequest

$customerId = $actors.customers[0].id
$customerToken = $actors.customers[0].token
$restaurantId = $actors.restaurants[0].id
$restaurantToken = $actors.restaurants[0].token
$riderId = $actors.riders[0].id
$riderToken = $actors.riders[0].token
$customerHeaders = @{ Authorization = "Bearer $customerToken" }
```

The endpoint returns actor IDs and bearer tokens; it does not provide fixed test logins. Do not print or commit the returned tokens. **Do not use actor provisioning against a populated production database:** the current handler assigns coordinates to every rider and restaurant row whose latitude is null, not only the actors created by that request. Use a new disposable local database for this workflow.

## API contract

All JSON errors use `{"error":{"code":"...","message":"..."}}`. Protected routes use `Authorization: Bearer <token>`. The exact request and response schemas are in [openapi.json](openapi.json).

| Method and path | Purpose |
| --- | --- |
| `POST /api/eval/actors` | Optional evaluation actors; disabled unless `ENABLE_EVAL_ACTORS=true`. |
| `POST /api/orders` | Customer creates an order with `{restaurant_id,lat,lng,total}` and an `Idempotency-Key` header. |
| `GET /api/orders/{id}` | Read an order by ID, subject to role and ownership checks. |
| `POST /api/orders/{id}/status` | Advance or cancel an order using `{status}`. |
| `POST /api/riders/{id}/location` | Rider submits `{lat,lng}`. |
| `GET /api/riders/{id}/offers` | Return `{"offers":[{"offer_id":"...","order_id":"..."}]}` for that rider. |
| `POST /api/riders/{id}/offers/{offerId}/accept` | Accept an open offer; the offer is bound to that rider. |
| `GET /api/orders/{id}/track` | Authorized SSE order snapshot, status events, rider locations, and ETA. Supports `Last-Event-ID` replay for persisted events. |
| `POST /api/payments/webhook` | Verify and process a signed `payment.succeeded` event. |
| `POST /api/support/ask` | Answer order questions from persisted order and rider data. |
| `GET /docs`, `GET /openapi.json`, `GET /health` | API documentation, OpenAPI schema, and health check. |

Order creation is idempotent per customer and idempotency key. A new order is `PENDING_PAYMENT`; a valid payment webhook moves it to `PLACED`. The fulfillment path is:

```text
PENDING_PAYMENT -> PLACED -> ACCEPTED -> READY -> PICKED_UP -> DELIVERED
```

Cancellation is allowed before pickup according to the caller's role and current state. Invalid transitions are rejected.

### Payment webhook

The body is `{"id":"event-id","type":"payment.succeeded","data":{"order_id":"...","amount":12.5}}`. The `X-Signature` header is `t=<unix-seconds>,v1=<hex>` where `v1` is HMAC-SHA256 over the exact raw request bytes prefixed by `<t>.`, using `WEBHOOK_SECRET`. Timestamps outside the five-minute window and invalid signatures are rejected. Event IDs are idempotent; reusing an event ID for a different order is rejected. Orders are not placed until payment succeeds.

## AI support and usage trace

`POST /api/support/ask` accepts `{"order_id":"...","question":"Where is my order?"}`. The handler calls the database-backed `tool_lookup_order` and `tool_classify_delay` helpers; it does not call an external language model or invent a missing order status. The response's `tool_calls` field reports `lookup_order` and `classify_delay`. A missing order returns an error rather than a fabricated answer.

There is no separate persistent AI prompt or usage log. The response's `tool_calls` field is the per-request tool trace; order and tracking events are stored separately in SQLite.

## Feature and test status

| Feature | Implementation and local evidence |
| --- | --- |
| Authentication and roles | HS256 bearer tokens, role and ownership checks; covered by `test_auth_roles_and_input_validation`. |
| Order lifecycle and idempotency | Payment-gated state machine, cancellation, and per-customer idempotency; covered by integration tests. |
| Rider locations | Latest coordinate stored per rider; riders without a ping for 60 seconds are excluded from dispatch; covered by offline-rider and location tests. |
| Dispatch | Background queue/worker, 30-second offers, nearest eligible rider within 10 km of the restaurant location (falling back to the order coordinates), capacity reservation, and atomic acceptance; race and late-acceptance tests included. |
| Tracking and ETA | Authorized SSE snapshot, persisted order events, rider location updates, replay, and ETA; covered by integration tests. |
| Payments | Raw-body HMAC verification, timestamp window, amount validation, event idempotency; covered locally. No production webhook was sent for verification. |
| AI support | Database-backed order lookup and delay classification; covered locally. No external LLM is used. |
| Bonus features | Two-order same-route offers, surge-based queue priority, and per-process rate limiting; covered by local tests. |

Run the complete local suite (it starts local servers with temporary databases):

```powershell
python -m unittest -v
```

The suite includes dispatch race and expiry checks, payment and idempotency checks, SSE/ETA and support checks, the 200-order/100-rider simulator, and 300-order dispatch and accepted-assignment benchmarks. The latest recorded run on 2026-12-26 passed 11/11 tests, including both benchmarks. This is local test evidence, not proof that every authenticated workflow has been exercised against production.

Run the simulator against a local server:

```powershell
python simulator.py --base http://localhost:8000
```

Add `--dispatch` to exercise payment and dispatch or `--accept` to accept offers and verify persisted assignments. For intentional benchmark bursts, configure `RATE_LIMIT_PER_MINUTE=2000` on the local test process only.

## Deployment and operational limits

See [deploy/railway/README.md](deploy/railway/README.md) for Railway setup. The supported Railway configuration uses a single replica, a persistent volume mounted at `/data`, and `TOMATO_DB=/data/tomato.sqlite3`. Multiple replicas are not supported: the queue, rate limiter, and live event polling are process-local.

The runtime was last live-verified on 2026-12-26 at commit `b833187ae9fa289c2346d6575c570c3b8c0e419d`: `/health`, `/docs`, and `/openapi.json` returned HTTP 200 and all required paths were present. Authenticated production order/dispatch/tracking/payment/support flows were not fully exercised; see the test-actor safety warning above. Documentation-only changes do not imply a Railway deployment.

The repository also contains a Render example in [render.yaml](render.yaml) and OCI instructions in [deploy/oci/README.md](deploy/oci/README.md).
