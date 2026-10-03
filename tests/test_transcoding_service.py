import json
import subprocess

import pytest

from transcoding_service.clients.aws import get_s3_transfer_client, get_sqs_client
from transcoding_service.config import settings
from transcoding_service.services.transcoding import (
    TranscodingExecutionError,
    TranscodingJobError,
    TranscodingStorageError,
    process_transcoding_job,
)


def _put_source(upload_id: str = "u1") -> None:
    get_s3_transfer_client().put_object(
        Bucket=settings.s3_bucket_name,
        Key=f"{upload_id}/content/movie.mp4",
        Body=b"fake-source-video",
    )


def test_process_transcoding_job_encodes_every_rendition(s3_bucket, fake_ffmpeg, make_upload_event):
    _put_source("u1")

    result = process_transcoding_job(make_upload_event("u1"))

    assert result.status == "completed"
    assert {r.resolution for r in result.renditions} == set(settings.rendition_ladder)
    assert len(fake_ffmpeg) == len(settings.rendition_ladder)
    for rendition in result.renditions:
        head = get_s3_transfer_client().head_object(Bucket=rendition.s3_bucket, Key=rendition.s3_key)
        assert head["ContentType"] == "video/mp4"


def test_process_transcoding_job_skips_already_encoded_rendition(s3_bucket, fake_ffmpeg, make_upload_event):
    _put_source("u1")
    # Pre-seed one rendition as if a previous, interrupted attempt already
    # wrote it — idempotency should skip re-encoding it on redelivery.
    resolution = next(iter(settings.rendition_ladder))
    get_s3_transfer_client().put_object(
        Bucket=settings.s3_bucket_name,
        Key=f"u1/renditions/{resolution}/{resolution}.mp4",
        Body=b"already-there",
    )

    result = process_transcoding_job(make_upload_event("u1"))

    assert result.status == "completed"
    assert len(fake_ffmpeg) == len(settings.rendition_ladder) - 1


def test_process_transcoding_job_rejects_event_missing_content():
    with pytest.raises(TranscodingJobError):
        process_transcoding_job({"upload_id": "u1"})


def test_process_transcoding_job_rejects_event_missing_upload_id(make_upload_event):
    event = make_upload_event("u1")
    del event["upload_id"]

    with pytest.raises(TranscodingJobError):
        process_transcoding_job(event)


def test_process_transcoding_job_raises_storage_error_when_source_missing(s3_bucket, make_upload_event):
    # No _put_source() call — the source object doesn't exist in the mocked bucket.
    with pytest.raises(TranscodingStorageError):
        process_transcoding_job(make_upload_event("u1"))


def test_process_transcoding_job_raises_execution_error_on_ffmpeg_failure(s3_bucket, monkeypatch, make_upload_event):
    _put_source("u1")

    def _failing_run(command, *, check, capture_output, timeout):
        raise subprocess.CalledProcessError(1, command, stderr=b"corrupt input")

    monkeypatch.setattr("transcoding_service.services.transcoding.subprocess.run", _failing_run)

    with pytest.raises(TranscodingExecutionError):
        process_transcoding_job(make_upload_event("u1"))


def test_process_transcoding_job_raises_execution_error_on_ffmpeg_timeout(s3_bucket, monkeypatch, make_upload_event):
    _put_source("u1")

    def _hanging_run(command, *, check, capture_output, timeout):
        raise subprocess.TimeoutExpired(command, timeout)

    monkeypatch.setattr("transcoding_service.services.transcoding.subprocess.run", _hanging_run)

    with pytest.raises(TranscodingExecutionError):
        process_transcoding_job(make_upload_event("u1"))


def _receive_one(queue_url: str) -> dict:
    messages = get_sqs_client().receive_message(QueueUrl=queue_url, WaitTimeSeconds=0).get("Messages", [])
    assert len(messages) == 1
    return json.loads(messages[0]["Body"])


def test_process_transcoding_job_publishes_completed_event(sns_topic, fake_ffmpeg, make_upload_event):
    _put_source("u1")

    result = process_transcoding_job(make_upload_event("u1"))

    published = _receive_one(sns_topic)
    assert published["event_type"] == "transcoding.completed"
    assert published["upload_id"] == "u1"
    assert published["status"] == "completed"
    assert published["failure_reason"] is None
    assert len(published["renditions"]) == len(result.renditions) == len(settings.rendition_ladder)


def test_process_transcoding_job_publishes_failed_event_on_storage_error(sns_topic, make_upload_event):
    # No _put_source() call — the source object doesn't exist, so
    # run_transcoding_job raises TranscodingStorageError before encoding
    # anything.
    with pytest.raises(TranscodingStorageError):
        process_transcoding_job(make_upload_event("u1"))

    published = _receive_one(sns_topic)
    assert published["event_type"] == "transcoding.failed"
    assert published["upload_id"] == "u1"
    assert published["status"] == "failed"
    assert published["renditions"] == []
    assert published["failure_reason"] is not None


def test_process_transcoding_job_publishes_no_event_on_validation_error(sns_topic):
    with pytest.raises(TranscodingJobError):
        process_transcoding_job({"upload_id": "u1"})

    messages = get_sqs_client().receive_message(QueueUrl=sns_topic, WaitTimeSeconds=0).get("Messages", [])
    assert messages == []
