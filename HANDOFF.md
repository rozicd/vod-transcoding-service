# transcoding-service — handoff summary (updated 2026-08-28)

Point-in-time summary of what's built in `transcoding-service`, for briefing
other agents/sessions working on `catalog-service`, `notification-service`,
or `vod-infra/`. See `vod-transcoding-service/CLAUDE.md` for full conventions —
this file is the "what exists, what's the contract, what's still open" cut.

## What's built

The full pipeline works end to end, locally testable (not yet verified in a
real `docker compose up` — see "Open items" below):

`upload-service` → SNS (`upload-events`) → SQS (`transcoding-jobs`) →
this service's worker → downloads source from S3 → FFmpeg-encodes every
rendition in the ladder → uploads each rendition to S3 → publishes
completion event → SNS (`transcoding-events`) → two SQS queues, both
**currently unconsumed**.

- `worker.py` — SQS consumer for `transcoding-jobs`, `poll_once`/`main`
  shape (same pattern as `catalog-service-worker`), `MaxNumberOfMessages=1`.
- `services/transcoding.py` — `process_transcoding_job` (parse → transcode →
  publish), `run_transcoding_job` (download, per-rendition FFmpeg + upload,
  idempotent via S3-object-existence check), `_publish_completion_event`.
- No API surface beyond `GET /health/live`/`GET /health/ready` — nothing
  needs to synchronously query a transcoding job.
- OTel: `transcode_job` trace span per job; metrics
  `transcoding_jobs_total{status}` (`validation_error`/`storage_error`/
  `execution_error`/`completed`), `transcoding_job_duration_seconds`
  (histogram), `transcoding_events_published_total{status}` (`ok`/`failed`).
- Tests: 15, all mocking AWS via `moto` and FFmpeg via a `fake_ffmpeg`
  fixture (never shells out to real `ffmpeg` in the suite) — `uv run pytest`.

## Inbound contract: consumes `transcoding-jobs` (SQS)

Queue: `http://localstack:4566/000000000000/transcoding-jobs`
(`sqs_queue_url` config). Subscribed to the `upload-events` SNS topic with
`RawMessageDelivery=true`, so the message Body is upload-service's
`upload.created` payload verbatim — same event catalog-service's worker
reads. This service only extracts what it needs
(`services/transcoding.py::_from_upload_event`):

```json
{
  "upload_id": "uuid",
  "content": {"s3_bucket": "upload-service-media", "s3_key": "{upload_id}/content/movie.mp4", "content_type": "video/mp4"}
}
```

Any other fields in the event (`title`, `tags`, `thumbnail`, ...) are
ignored. DLQ: `transcoding-jobs-dlq`, `maxReceiveCount: 3`,
`VisibilityTimeout: 900s`.

## Outbound contract: publishes to `transcoding-events` (SNS) — **this is the important part for whoever builds catalog-service's or notification-service's consumer**

Topic: `arn:aws:sns:eu-central-1:000000000000:transcoding-events`
(`sns_topic_arn` config). Published once per job, from
`process_transcoding_job` (`services/transcoding.py`), after
`run_transcoding_job` either succeeds or fails terminally for that attempt:

```json
{
  "event_type": "transcoding.completed",
  "upload_id": "uuid",
  "status": "completed",
  "renditions": [
    {"resolution": "1080p", "s3_bucket": "upload-service-media", "s3_key": "{upload_id}/renditions/1080p/1080p.mp4", "content_type": "video/mp4"},
    {"resolution": "720p", "s3_bucket": "upload-service-media", "s3_key": "{upload_id}/renditions/720p/720p.mp4", "content_type": "video/mp4"},
    {"resolution": "480p", "s3_bucket": "upload-service-media", "s3_key": "{upload_id}/renditions/480p/480p.mp4", "content_type": "video/mp4"}
  ],
  "failure_reason": null
}
```

On failure, `event_type: "transcoding.failed"`, `status: "failed"`,
`renditions: []`, `failure_reason` a human-readable string (not a stable
error code — don't pattern-match on its contents).

**Decided:**
- **Fail-open**, same as upload-service's own publisher — a dropped publish
  is logged/metriced (`transcoding_events_published_total{status="failed"}`),
  never fails the job or raises back into `worker.py`.
- **No event for a malformed inbound job** (`TranscodingJobError`) — parsing
  can fail before a usable `upload_id` even exists, so there's nothing
  meaningful to publish.
- **A failed job still publishes, and the message is still left for SQS
  redelivery** — if a later retry on the same message succeeds, a
  `"completed"` event follows the earlier `"failed"` one. Consumers should
  treat these idempotently (ingest by `upload_id`, last-write-wins), same as
  catalog-service already does for `upload.created`.
- **Two subscriber queues exist, both currently unconsumed**:
  `catalog-service-transcoding-events`/`-dlq` (redrive `maxReceiveCount: 5`,
  `VisibilityTimeout: 30s`) and
  `notification-service-transcoding-events`/`-dlq` (same). Provisioned by
  `vod-infra/localstack-init/init-aws.sh`, subscribed with
  `RawMessageDelivery=true` — a worker built against these queues reads
  plain JSON, no SNS envelope, same as `transcoding-jobs` today.
  **catalog-service's intended use**: flip `availability_status` from
  `"processing"` to `"ready"`/`"failed"` on its own `CatalogEntry`
  (`services/catalog.py`) — mirrors `ingest_upload_event`'s shape almost
  exactly, just a different event/queue.

## Open items (not yet done)

- **SQS visibility-timeout heartbeat — the most concrete gap.**
  `transcoding-jobs`' `VisibilityTimeout` is 900s, but
  `ffmpeg_timeout_seconds` defaults to 1800s **per rendition**, 3 renditions
  in the default ladder — a legitimately slow (not even stuck) job can run
  past 900s and get redelivered to a second worker mid-job. Not
  data-corrupting (idempotent via S3-existence checks — see
  `_rendition_exists`), but wastes a full re-encode. Fix: either a periodic
  `change_message_visibility` call in `worker.py` while a job is in flight,
  or shrink `ffmpeg_timeout_seconds`/grow `VisibilityTimeout` to close the
  gap. Not done because nothing in the current test fixtures runs anywhere
  close to 900s.
- **`libx264` encoder choice unverified against a real Docker build.** The
  video codec in `services/transcoding.py::_run_ffmpeg` is `libx264`, chosen
  because Debian's `ffmpeg` package builds with `--enable-libx264` in its
  normal (non-bootstrap) flavor (verified against Debian's packaging source,
  `sources.debian.org`) — but this was never confirmed by actually running
  `docker build` + a real encode, since Docker wasn't available in the
  sandbox this was built in. If a real build surfaces `Unknown encoder
  'libx264'`, `libopenh264` is the confirmed-working fallback (tested
  end-to-end against a real ffmpeg build in that same sandbox) — swap the
  `-c:v` value.
- **Full stack never run via `docker compose up`.** Everything below unit-test
  level (SQS long-poll timing, SNS→SQS raw delivery, LocalStack init script
  ordering, the actual `ffmpeg` binary) is verified only via `moto` mocks +
  one manual `ffmpeg` smoke test outside Docker. Worth a real
  `docker compose up` + `POST /uploads` before trusting this in an
  evaluation run.
- **No consumer for `transcoding-events`.** Both subscriber queues just
  accumulate messages. This is catalog-service's and notification-service's
  own future work (see "Outbound contract" above for the exact payload) —
  not something to build in this repo.
