# Migration notes (from reviewing ebench-campus-ai and eBench-Campus-Backend)

## ebench-campus-ai
1. Replace `app/celery_app.py` + the `task_routes` dict with `sdk = SDK.from_env("ai")` and declarations.
   Existing task names start with `jobs.`: set `CELERY_SDK_ENFORCE_TASK_PREFIX=false` first, rename later.
2. **Fix first:** `docker-compose` runs `-Q celery,bulk-import,behaviour-analytics,ai-recommendations,notifications`, but tasks
   route to `signal-normalization`, `report-generation`, `cognitive-scoring`, `analytics.behaviour`: nobody consumes them.
   Declare every queue in a profile; `topology --strict` now catches this.
3. `batch_scoring` is commented "hourly" but is `crontab(minute="*")`. Decide the real cadence; the SDK warns above 1 run / 5 min.
4. Convert `RETRY_KWARGS` to `Retry.transient(...)` and `DeadLetterTask` to the built-in DLQ (`dlq=True`).
   Add `time_limit` to every task (none exist today) and `idempotency_key` where `acks_late` is on.
5. Split the single worker into profiles: `light` (notifications/I-O, threads), `ml` (proctoring, NLP; prefork, `max_memory_mb`),
   `reports`. Remove `init_db()` from `worker_ready`; run migrations at deploy time.
6. Replace its beat with `@sdk.periodic` and run the platform scheduler.

## eBench-Campus-Backend
1. Code-run worker: replace the 1-second Postgres poll with `sdk.send("backend.run_submission", ...)` to a `sandbox` profile.
   Build its image from a slim requirements file (it currently installs whisper/mediapipe/opencv just to start containers).
   Replace the mounted `docker.sock` with an isolated runner (rootless/gVisor/sandbox service): that mount is host-root equivalent.
2. APScheduler starts in the FastAPI lifespan under `gunicorn --workers 4`, so sweepers likely run 4x per interval. Move them to `@sdk.periodic`.
3. Heavy `BackgroundTasks` (video/audio analysis, email) become queued tasks; the API depends on `SDKClient` only.

## Rollout order
Pick one low-risk project, ship it with `topology --strict` in CI, compare queue-depth/idle-CPU dashboards for a week, then migrate the AI project.
