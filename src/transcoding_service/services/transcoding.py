import json
import logging
import shutil
import subprocess
import tempfile
import time
from pathlib import Path

from botocore.exceptions import BotoCoreError, ClientError
from opentelemetry import metrics, trace
from pydantic import ValidationError

from transcoding_service.clients.aws import get_s3_transfer_client, get_sns_client
from transcoding_service.config import settings
from transcoding_service.schemas import MediaAssetRef, Rendition, TranscodingJob, TranscodingResult

logger = logging.getLogger(__name__)

_tracer = trace.get_tracer(__name__)
_meter = metrics.get_meter(__name__)
_transcoding_jobs_total = _meter.create_counter(
    "transcoding_jobs_total",
    unit="1",
    description="Number of transcoding jobs read off transcoding-jobs, by outcome",
)
_transcoding_job_duration_seconds = _meter.create_histogram(
    "transcoding_job_duration_seconds",
    unit="s",
    description="Wall-clock time to transcode one upload's full rendition ladder",
)
_transcoding_events_published_total = _meter.create_counter(
    "transcoding_events_published_total",
    unit="1",
    description="Number of transcoding.completed/failed events published to the transcoding-events SNS topic, by outcome",
)

_RENDITION_CONTENT_TYPE = "video/mp4"
_COMPLETED_EVENT_TYPE = "transcoding.completed"
_FAILED_EVENT_TYPE = "transcoding.failed"


class TranscodingJobError(Exception):
    """The event read off transcoding-jobs was malformed/missing required fields."""


class TranscodingStorageError(Exception):
    """Reading the source from/writing a rendition to S3 failed."""


class TranscodingExecutionError(Exception):
    """The ffmpeg subprocess failed or timed out."""


def process_transcoding_job(event: dict) -> TranscodingResult:
    """Entry point called by the worker (worker.py) for each message on
    transcoding-jobs: parse the event, transcode, then publish the outcome.

    No event is published for a TranscodingJobError — a malformed event may
    not even carry a usable upload_id, so there's nothing meaningful to
    report. A storage/execution failure *does* publish a "failed" event
    (still raising afterwards, so worker.py's existing redelivery/DLQ
    behavior is unchanged) — if a later retry succeeds, a "completed" event
    follows too; consumers ingest by upload_id so this is safe to overwrite."""
    try:
        job = _from_upload_event(event)
    except TranscodingJobError:
        _transcoding_jobs_total.add(1, {"status": "validation_error"})
        raise

    try:
        result = run_transcoding_job(job)
    except TranscodingStorageError as exc:
        _transcoding_jobs_total.add(1, {"status": "storage_error"})
        _publish_completion_event(
            TranscodingResult(upload_id=job.upload_id, status="failed", renditions=[], failure_reason=str(exc))
        )
        raise
    except TranscodingExecutionError as exc:
        _transcoding_jobs_total.add(1, {"status": "execution_error"})
        _publish_completion_event(
            TranscodingResult(upload_id=job.upload_id, status="failed", renditions=[], failure_reason=str(exc))
        )
        raise

    _transcoding_jobs_total.add(1, {"status": "completed"})
    _publish_completion_event(result)
    return result


def _publish_completion_event(result: TranscodingResult) -> None:
    """Fail-open, like upload-service's own event publish (see its
    CLAUDE.md) — a dropped publish here must not turn an already-finished
    (or already-failed) job into a retried one. worker.py's redelivery
    decision is driven entirely by process_transcoding_job's own exception,
    not by whether this publish succeeds."""
    event_type = _COMPLETED_EVENT_TYPE if result.status == "completed" else _FAILED_EVENT_TYPE
    payload = {
        "event_type": event_type,
        "upload_id": result.upload_id,
        "status": result.status,
        "renditions": [rendition.model_dump() for rendition in result.renditions],
        "failure_reason": result.failure_reason,
    }
    try:
        get_sns_client().publish(TopicArn=settings.sns_topic_arn, Message=json.dumps(payload))
    except (BotoCoreError, ClientError):
        logger.exception("failed to publish %s event for upload %s", event_type, result.upload_id)
        _transcoding_events_published_total.add(1, {"status": "failed"})
        return
    _transcoding_events_published_total.add(1, {"status": "ok"})


def run_transcoding_job(job: TranscodingJob) -> TranscodingResult:
    """Downloads the source, encodes every rendition in settings.rendition_ladder
    that doesn't already exist in S3 (idempotent by construction — a message
    redelivered after a crash mid-job just skips the renditions already
    written), uploads each, and cleans up the scratch dir. Doesn't publish
    the completion event itself — see process_transcoding_job, the caller."""
    start = time.monotonic()
    s3_client = get_s3_transfer_client()
    scratch_dir = Path(tempfile.mkdtemp(prefix=f"transcode-{job.upload_id}-"))
    try:
        with _tracer.start_as_current_span("transcode_job", attributes={"upload_id": job.upload_id}):
            source_path = scratch_dir / "source"
            _download_source(s3_client, job, source_path)
            renditions = [
                _ensure_rendition(s3_client, job, source_path, scratch_dir, resolution, height)
                for resolution, height in settings.rendition_ladder.items()
            ]
        return TranscodingResult(upload_id=job.upload_id, status="completed", renditions=renditions)
    finally:
        shutil.rmtree(scratch_dir, ignore_errors=True)
        _transcoding_job_duration_seconds.record(time.monotonic() - start)


def _download_source(s3_client, job: TranscodingJob, dest: Path) -> None:
    try:
        s3_client.download_file(job.content.s3_bucket, job.content.s3_key, str(dest))
    except (BotoCoreError, ClientError) as exc:
        logger.exception("failed to download source for upload %s", job.upload_id)
        raise TranscodingStorageError(f"failed to download source for upload {job.upload_id}") from exc


def _ensure_rendition(
    s3_client, job: TranscodingJob, source_path: Path, scratch_dir: Path, resolution: str, height: int
) -> Rendition:
    output_key = _rendition_key(job.upload_id, resolution)
    if _rendition_exists(s3_client, output_key):
        logger.info("rendition %s for upload %s already exists, skipping re-encode", resolution, job.upload_id)
    else:
        output_path = scratch_dir / f"{resolution}.mp4"
        _run_ffmpeg(source_path, output_path, height, upload_id=job.upload_id, resolution=resolution)
        _upload_rendition(s3_client, output_path, output_key, upload_id=job.upload_id, resolution=resolution)
    return Rendition(
        resolution=resolution,
        s3_bucket=settings.s3_bucket_name,
        s3_key=output_key,
        content_type=_RENDITION_CONTENT_TYPE,
    )


def _rendition_exists(s3_client, key: str) -> bool:
    try:
        s3_client.head_object(Bucket=settings.s3_bucket_name, Key=key)
        return True
    except ClientError as exc:
        error_code = exc.response.get("Error", {}).get("Code", "")
        if error_code in ("404", "NoSuchKey", "NotFound"):
            return False
        raise TranscodingStorageError(f"failed to check for existing rendition {key}") from exc
    except BotoCoreError as exc:
        raise TranscodingStorageError(f"failed to check for existing rendition {key}") from exc


def _run_ffmpeg(source_path: Path, output_path: Path, height: int, *, upload_id: str, resolution: str) -> None:
    # scale=-2:{height}: preserve aspect ratio, width rounded to a multiple
    # of 2 (libx264 requires even dimensions). libx264/aac -> a broadly
    # compatible mp4 rendition regardless of the source codec/container.
    #
    # NOTE on encoder availability: Debian's own ffmpeg packaging (the base
    # of this service's Dockerfile, python:3.12-slim) builds with
    # --enable-libx264 in its normal (non-bootstrap) flavor, so `apt-get
    # install ffmpeg` is expected to include it — verified against Debian's
    # packaging source (sources.debian.org), not by actually building this
    # image. If a real `docker build` + encode ever surfaces "Unknown
    # encoder 'libx264'", the fallback is `libopenh264` (BSD-licensed,
    # designed for exactly this redistribution situation) — confirmed
    # working end-to-end in this sandbox's own (differently-built) ffmpeg.
    command = [
        "ffmpeg",
        "-y",
        "-i",
        str(source_path),
        "-vf",
        f"scale=-2:{height}",
        "-c:v",
        "libx264",
        "-c:a",
        "aac",
        str(output_path),
    ]
    try:
        subprocess.run(command, check=True, capture_output=True, timeout=settings.ffmpeg_timeout_seconds)
    except subprocess.CalledProcessError as exc:
        stderr = exc.stderr.decode(errors="replace") if exc.stderr else ""
        logger.error("ffmpeg failed for upload %s rendition %s: %s", upload_id, resolution, stderr)
        raise TranscodingExecutionError(f"ffmpeg failed for upload {upload_id} rendition {resolution}") from exc
    except subprocess.TimeoutExpired as exc:
        logger.error("ffmpeg timed out for upload %s rendition %s", upload_id, resolution)
        raise TranscodingExecutionError(f"ffmpeg timed out for upload {upload_id} rendition {resolution}") from exc


def _upload_rendition(s3_client, output_path: Path, output_key: str, *, upload_id: str, resolution: str) -> None:
    try:
        s3_client.upload_file(
            str(output_path),
            settings.s3_bucket_name,
            output_key,
            ExtraArgs={"ContentType": _RENDITION_CONTENT_TYPE},
        )
    except (BotoCoreError, ClientError) as exc:
        logger.exception("failed to upload rendition %s for upload %s", resolution, upload_id)
        raise TranscodingStorageError(f"failed to upload rendition {resolution} for upload {upload_id}") from exc


def _rendition_key(upload_id: str, resolution: str) -> str:
    return f"{upload_id}/renditions/{resolution}/{resolution}.mp4"


def _from_upload_event(event: dict) -> TranscodingJob:
    # Extract only the fields this service actually owns, rather than
    # trusting the event's shape wholesale — same convention as
    # catalog-service's _from_upload_event, since upload-service's event
    # carries fields (title, tags, thumbnail, ...) this service has no use
    # for.
    try:
        return TranscodingJob(
            upload_id=event["upload_id"],
            content=MediaAssetRef(
                s3_bucket=event["content"]["s3_bucket"],
                s3_key=event["content"]["s3_key"],
                content_type=event["content"]["content_type"],
            ),
        )
    except (KeyError, TypeError, ValidationError) as exc:
        raise TranscodingJobError(f"malformed upload.created event: {exc}") from exc
