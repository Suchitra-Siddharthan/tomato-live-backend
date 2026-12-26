# Railway deployment

This repository can run on Railway as a single Python service. The included `Dockerfile` starts the existing `server.py` process directly. That process starts the HTTP server and the dispatch worker together, and reads Railway's `PORT` environment variable.

## Persistent SQLite setup

Attach one Railway volume to the service and set its mount path to `/data`. Set `TOMATO_DB=/data/tomato.sqlite3` in the service variables. SQLite stays in WAL mode and the database, WAL, and shared-memory files are stored on that volume across redeployments.

Do not run multiple replicas for this SQLite deployment. Railway volumes can only be mounted by one active deployment at a time, and SQLite is intended for this single-process/single-instance setup.

## Deploy from GitHub

1. In Railway, create a project and choose **Deploy from GitHub repo**, then select `Suchitra-Siddharthan/tomato-live-backend`.
2. Let Railway build using the repository's `Dockerfile`.
3. In the service's **Settings → Networking**, generate a public domain.
4. In **Settings → Healthcheck**, set the path to `/health`.
5. Add a volume to this service with mount path `/data`.
6. In **Variables**, set:

   ```text
   TOMATO_DB=/data/tomato.sqlite3
   JWT_SECRET=<a unique random secret of at least 32 random bytes>
   WEBHOOK_SECRET=whsec_aiopen_r2_test
   ENABLE_EVAL_ACTORS=true
   RATE_LIMIT_PER_MINUTE=2000
   ```

   Railway supplies `PORT`; do not set a fixed production port. `HOST` is already set to `0.0.0.0` by the Dockerfile. Keep the challenge webhook secret exact so evaluator-signed events validate. `ENABLE_EVAL_ACTORS=true` exposes the required test actor bootstrap endpoint; turn it off after evaluation.

7. Deploy, then check `https://<your-generated-domain>/health` and `https://<your-generated-domain>/docs`.

The server binds to the assigned port, so Railway's generated HTTPS domain terminates TLS at Railway's edge. No Nginx or Let's Encrypt setup is needed on the service.

## Cost and availability

Railway's current $0 Free plan includes $5 of monthly usage, but container services sleep after 5–10 minutes without outbound traffic and wake on the next request. The new-account 30-day Trial has a one-time $5 credit and does not sleep, but it is not a guaranteed free always-on plan; usage can exhaust the credit, and Trial volumes are deleted 30 days after the trial credits expire. Keep the service within the available credit and confirm the workspace's plan and usage in Railway before relying on it for evaluation.

If the evaluation requires guaranteed always-on operation after the Trial, Railway's current Hobby plan is $5/month with $5 of usage included. That is not ₹0/month. Check Railway's live pricing before upgrading.

## Local Docker smoke check

```sh
docker build -t tomato-live-backend .
docker run --rm -p 8000:8000 \
  -e PORT=8000 \
  -e TOMATO_DB=/data/tomato.sqlite3 \
  -e JWT_SECRET=replace-with-a-long-random-secret \
  -e WEBHOOK_SECRET=whsec_aiopen_r2_test \
  -e ENABLE_EVAL_ACTORS=true \
  -v tomato-live-data:/data \
  tomato-live-backend
```

Then request `http://localhost:8000/health` from another terminal. This local check does not create or deploy any Railway resources.
