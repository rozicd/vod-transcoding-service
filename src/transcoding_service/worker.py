import json
import logging
import signal
import time
from typing import Any

from botocore.exceptions import BotoCoreError, ClientError

from transcoding_service.clients.aws import get_sqs_client
from transcoding_service.config import settings
from transcoding_service.services.transcoding import (
    TranscodingExecutionError,
    TranscodingJobError,
    TranscodingStorageError,
    process_transcoding_job,
)
from transcoding_service.telemetry import setup_telemetry

logger = logging.getLogger(__name__)

_shutdown = False


def poll_once(sqs_client) -> int:
    """Long-poll for one message and process it. Returns the number of
    messages received, so the caller can loop on it.

    MaxNumberOfMessages=1, not catalog-service-worker's 10 — a transcoding
    job is expected to run for minutes (CPU-bound FFmpeg work), not
    milliseconds like a DynamoDB write, so pulling a batch would just starve
    later messages behind one already-in-flight job for no benefit."""
    response = sqs_client.receive_message(
        QueueUrl=settings.sqs_queue_url,
        MaxNumberOfMessages=1,
        WaitTimeSeconds=settings.sqs_wait_time_seconds,
    )
    messages = response.get("Messages", [])
    for message in messages:
        _process_message(sqs_client, message)
    return len(messages)


def _process_message(sqs_client, message: dict[str, Any]) -> None:
    message_id = message.get("MessageId")
    try:
        event = json.loads(message["Body"])
        process_transcoding_job(event)
    except (
        json.JSONDecodeError,
        KeyError,
        TranscodingJobError,
        TranscodingStorageError,
        TranscodingExecutionError,
    ):
        # Don't delete: the message becomes visible again after the queue's
        # visibility timeout and is retried, up to the queue's
        # maxReceiveCount redrive policy before landing on the DLQ. A
        # TranscodingExecutionError on a genuinely bad input will just fail
        # the same way on redelivery too — that's fine, maxReceiveCount: 3
        # (lower than catalog-service's 5, see init-aws.sh) sends it to the
        # DLQ sooner since a retry here means redoing real FFmpeg work.
        logger.exception("failed to process message %s; leaving for redelivery", message_id)
        return

    try:
        sqs_client.delete_message(QueueUrl=settings.sqs_queue_url, ReceiptHandle=message["ReceiptHandle"])
    except (BotoCoreError, ClientError):
        logger.exception("failed to delete message %s after successful processing", message_id)


def _request_shutdown(signum, frame) -> None:
    global _shutdown
    logger.info("received signal %s, shutting down after current poll", signum)
    _shutdown = True


def main() -> None:
    signal.signal(signal.SIGTERM, _request_shutdown)
    signal.signal(signal.SIGINT, _request_shutdown)

    setup_telemetry()
    sqs_client = get_sqs_client()
    logger.info("transcoding-service worker started, polling %s", settings.sqs_queue_url)
    while not _shutdown:
        try:
            poll_once(sqs_client)
        except (BotoCoreError, ClientError):
            # A transient AWS-side failure (e.g. the queue not existing yet
            # for the few seconds between this container starting and
            # infra's init script finishing) must not kill the whole worker
            # process — see vod-catalog-service/CLAUDE.md for the bug this
            # exact handling was added to fix there; don't reintroduce it
            # here by letting poll_once's caller die on a transient error.
            logger.exception("poll_once failed, backing off before retrying")
            time.sleep(5)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    main()
