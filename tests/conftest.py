import subprocess

import pytest
from moto import mock_aws

from transcoding_service.clients.aws import get_s3_client, get_s3_transfer_client, get_sns_client, get_sqs_client
from transcoding_service.config import settings


@pytest.fixture
def s3_bucket():
    # moto intercepts boto3 calls by pattern-matching real AWS endpoints — a
    # client built with settings.aws_endpoint_url (LocalStack) bypasses that
    # and makes a real, hanging network call. Clear it for the duration of
    # the test, and clear the cached clients since they're lru_cache'd
    # singletons that may have been built with the real URL. mock_aws()
    # patches all AWS services while active, not just S3, so a test that
    # also needs SQS/SNS (see sqs_queue/sns_topic below) can use those
    # fixtures together within the same mocked context.
    original_endpoint_url = settings.aws_endpoint_url
    settings.aws_endpoint_url = None
    get_s3_client.cache_clear()
    get_s3_transfer_client.cache_clear()
    get_sqs_client.cache_clear()
    get_sns_client.cache_clear()

    with mock_aws():
        client = get_s3_transfer_client()
        client.create_bucket(
            Bucket=settings.s3_bucket_name,
            CreateBucketConfiguration={"LocationConstraint": settings.aws_region},
        )
        yield client

    settings.aws_endpoint_url = original_endpoint_url
    get_s3_client.cache_clear()
    get_s3_transfer_client.cache_clear()
    get_sqs_client.cache_clear()
    get_sns_client.cache_clear()


@pytest.fixture
def sqs_queue(s3_bucket):
    # Depends on s3_bucket for the shared mock_aws()/endpoint-url context,
    # not for the bucket itself — worker-level tests need both S3 (job
    # processing reads/writes S3) and SQS (the queue itself) mocked
    # together.
    client = get_sqs_client()
    queue_url = client.create_queue(QueueName="transcoding-jobs")["QueueUrl"]
    original_queue_url = settings.sqs_queue_url
    settings.sqs_queue_url = queue_url

    # moto's receive_message genuinely sleeps for WaitTimeSeconds (it's not
    # simulated), so the real ~20s default would make every poll_once() test
    # take 20+ seconds. 0 keeps long-polling behavior in worker.py itself
    # (still the production default) while keeping tests fast.
    original_wait_time = settings.sqs_wait_time_seconds
    settings.sqs_wait_time_seconds = 0

    yield queue_url

    settings.sqs_queue_url = original_queue_url
    settings.sqs_wait_time_seconds = original_wait_time


@pytest.fixture
def sns_topic(s3_bucket):
    """Creates the transcoding-events SNS topic plus a subscriber SQS queue
    (RawMessageDelivery=true, same as the real infra fan-out — see
    vod-infra/localstack-init/init-aws.sh), so a test can assert on exactly what
    _publish_completion_event actually sent by receiving off the yielded
    queue URL. Depends on s3_bucket for the shared mock_aws()/endpoint-url
    context, not the bucket itself."""
    sns_client = get_sns_client()
    topic_arn = sns_client.create_topic(Name="transcoding-events")["TopicArn"]
    original_topic_arn = settings.sns_topic_arn
    settings.sns_topic_arn = topic_arn

    sqs_client = get_sqs_client()
    queue_url = sqs_client.create_queue(QueueName="transcoding-events-subscriber")["QueueUrl"]
    queue_arn = sqs_client.get_queue_attributes(QueueUrl=queue_url, AttributeNames=["QueueArn"])["Attributes"][
        "QueueArn"
    ]
    sns_client.subscribe(
        TopicArn=topic_arn,
        Protocol="sqs",
        Endpoint=queue_arn,
        Attributes={"RawMessageDelivery": "true"},
    )

    yield queue_url

    settings.sns_topic_arn = original_topic_arn


@pytest.fixture
def fake_ffmpeg(monkeypatch):
    """Replaces the real ffmpeg subprocess call with one that just writes an
    empty file at the expected output path, so tests exercise this service's
    own S3/idempotency/error-handling logic without needing the ffmpeg
    binary or a real video fixture. Returns the list of commands invoked, so
    a test can assert how many (and which) renditions were actually
    encoded."""
    calls: list[list[str]] = []

    def _fake_run(command, *, check, capture_output, timeout):
        calls.append(command)
        with open(command[-1], "wb") as f:
            f.write(b"fake-encoded-video")
        return subprocess.CompletedProcess(command, returncode=0)

    monkeypatch.setattr("transcoding_service.services.transcoding.subprocess.run", _fake_run)
    return calls


@pytest.fixture
def make_upload_event():
    """Factory for a sample upload.created event payload — the same shape
    upload-service publishes and catalog-service also consumes, trimmed to
    just the fields this service reads (see schemas.TranscodingJob)."""

    def _make(upload_id: str = "u1") -> dict:
        return {
            "event_type": "upload.created",
            "upload_id": upload_id,
            "title": "Space Odyssey",
            "description": "a movie",
            "tags": ["scifi", "classic"],
            "content": {
                "s3_bucket": settings.s3_bucket_name,
                "s3_key": f"{upload_id}/content/movie.mp4",
                "content_type": "video/mp4",
            },
            "thumbnail": {
                "s3_bucket": settings.s3_bucket_name,
                "s3_key": f"{upload_id}/thumbnail/thumb.jpg",
                "content_type": "image/jpeg",
            },
            "created_at": "2026-08-27T21:18:27.961090Z",
        }

    return _make
