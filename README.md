# Tomato Live dispatch backend

Small deployable Python 3.11 backend using SQLite WAL, a background dispatch queue, and server sent events. No package installation is required.

## Run

```powershell
$env:JWT_SECRET = 'replace-with-a-long-random-secret'
$env:WEBHOOK_SECRET = 'whsec_aiopen_r2_test'
$env:ENABLE_EVAL_ACTORS = 'true'
python server.py
```

The service listens on port 8000 by default. Set `PORT`, `HOST`, `TOMATO_DB`, `JWT_SECRET`, `WEBHOOK_SECRET`, `ENABLE_EVAL_ACTORS`, and `RATE_LIMIT_PER_MINUTE` through the deployment environment. The evaluation actor hook is disabled by default. `/docs` links to `/openapi.json`.

## Evaluation actors and authentication

When `ENABLE_EVAL_ACTORS=true`, `POST /api/eval/actors` accepts `{"riders":n,"restaurants":n,"customers":n,"near":{"lat":0,"lng":0},"rider_capacity":2}`. It returns actor IDs and bearer tokens. Use `Authorization: Bearer <token>` for protected calls. The endpoint should be disabled after evaluation. Normal deployments can provision rows in `actors` through their own onboarding flow.

## API

All errors use `{"error":{"code":"...","message":"..."}}`.

* `POST /api/orders` (customer): `{restaurant_id,lat,lng,total}` with `Idempotency-Key`. New orders remain `PENDING_PAYMENT` until the signed payment event succeeds.
* `POST /api/orders/{id}/status` (restaurant or assigned rider): `{status}`. Permitted transitions are `PLACED → ACCEPTED → READY → PICKED_UP → DELIVERED`; cancellation is allowed before pickup.
* `POST /api/riders/{id}/location` (rider): `{lat,lng}`. Pings update one actor row; riders with no ping for 60 seconds are excluded.
* `GET /api/riders/{id}/offers` and `POST /api/riders/{id}/offers/{offerId}/accept` (rider). Offers expire after 30 seconds and are advanced to the next eligible rider.
* `GET /api/orders/{id}` and `GET /api/orders/{id}/track` (SSE).
* `POST /api/payments/webhook` with body `{"id":"event-id","type":"payment.succeeded","data":{"order_id":"...","amount":12.5}}` and header `X-Signature: t=<unix seconds>,v1=<hex>`. Signature is HMAC-SHA256 of `<t>.<raw request body>` using `WEBHOOK_SECRET`. A five minute clock window and unique event ID prevent stale and replayed events.
* `POST /api/support/ask` with `{order_id,question}` returns current database status and a deterministic delay classification; it never makes up an order state.

Dispatch runs outside the HTTP request. SQLite `BEGIN IMMEDIATE`, conditional state updates, unique offer constraints, and capacity checks serialize competing workers and accepts. Initial dispatch radius is 10 km. Order events are persisted in SQLite and SSE clients can resume with `Last-Event-ID`. Rate limiting defaults to 120 POST requests per minute per actor, or per source IP for unauthenticated calls.

## Scale simulator

`python simulator.py --base http://localhost:8000` creates 200 orders and sends location pings from 100 moving riders. Add `--dispatch` to also send signed payments, mark the orders ready, and check for rider offers. Use `--orders` and `--riders` to adjust the scenario. For dispatch load runs, set `RATE_LIMIT_PER_MINUTE=2000` so the intentional burst is not throttled. The integration checks cover payment, state transitions, and parallel offer acceptance.

## Notes

The built-in HMAC tokens are for the challenge and should be replaced with the deployment's JWT issuer. The mock payment signature verifies the exact raw request body and rejects stale signatures, mismatched amounts, and replays.

## OCI deployment

See [deploy/oci/README.md](deploy/oci/README.md) for the Ubuntu ARM64 Always Free setup, systemd service, SQLite persistence, Nginx proxy, and HTTPS steps. The application binds to localhost on the VM, while Nginx exposes the API. Set `CORS_ORIGIN` only when a browser frontend needs cross-origin access.

## Railway deployment

See [deploy/railway/README.md](deploy/railway/README.md) for the Dockerfile-based setup, persistent SQLite volume configuration, required variables, health check, and Railway plan limitations. Attach a Railway volume at `/data` and set `TOMATO_DB=/data/tomato.sqlite3` before using the service.
