from functools import lru_cache

import boto3
from botocore.config import Config

from transcoding_service.config import settings

# Fail fast: this is used on the /health/ready path, which must not hang for
# boto3's much longer default timeouts if S3 is unreachable.
_BOTO_CONFIG = Config(connect_timeout=2, read_timeout=2, retries={"max_attempts": 1})

# A long-polling receive_message genuinely blocks for up to WaitTimeSeconds —
# reusing _BOTO_CONFIG's 2s read_timeout would abort the long-poll itself,
# not just a slow request. See catalog-service's clients/aws.py for the same
# pattern.
_SQS_BOTO_CONFIG = Config(
    connect_timeout=5,
    read_timeout=settings.sqs_wait_time_seconds + 5,
    retries={"max_attempts": 1},
)

# Downloading a source video / uploading a rendition (services/transcoding.py)
# can each take far longer than _BOTO_CONFIG's 2s read_timeout — that config
# is tuned for the /health/ready fail-fast check, not a real multi-GB
# transfer; reusing it here risks aborting a real transfer, not just a slow
# one. Retries enabled (unlike the other two configs) since a transient
# blip mid-transfer shouldn't fail an otherwise-healthy job.
_S3_TRANSFER_BOTO_CONFIG = Config(connect_timeout=10, read_timeout=300, retries={"max_attempts": 3})


@lru_cache
def get_s3_client():
    """Fail-fast client for /health/ready only — see _BOTO_CONFIG. Don't use
    this for downloading/uploading actual media; see get_s3_transfer_client."""
    return boto3.client(
        "s3",
        region_name=settings.aws_region,
        endpoint_url=settings.aws_endpoint_url,
        aws_access_key_id=settings.aws_access_key_id,
        aws_secret_access_key=settings.aws_secret_access_key,
        config=_BOTO_CONFIG,
    )


@lru_cache
def get_s3_transfer_client():
    """For actual media transfer (services/transcoding.py's source download
    and rendition upload) — see _S3_TRANSFER_BOTO_CONFIG."""
    return boto3.client(
        "s3",
        region_name=settings.aws_region,
        endpoint_url=settings.aws_endpoint_url,
        aws_access_key_id=settings.aws_access_key_id,
        aws_secret_access_key=settings.aws_secret_access_key,
        config=_S3_TRANSFER_BOTO_CONFIG,
    )


@lru_cache
def get_sqs_client():
    return boto3.client(
        "sqs",
        region_name=settings.aws_region,
        endpoint_url=settings.aws_endpoint_url,
        aws_access_key_id=settings.aws_access_key_id,
        aws_secret_access_key=settings.aws_secret_access_key,
        config=_SQS_BOTO_CONFIG,
    )


@lru_cache
def get_sns_client():
    # Publish-only (send_message-equivalent), not a long-polling consumer —
    # the fail-fast _BOTO_CONFIG is fine here, unlike get_sqs_client's long
    # read timeout which exists specifically for a receive_message long-poll.
    return boto3.client(
        "sns",
        region_name=settings.aws_region,
        endpoint_url=settings.aws_endpoint_url,
        aws_access_key_id=settings.aws_access_key_id,
        aws_secret_access_key=settings.aws_secret_access_key,
        config=_BOTO_CONFIG,
    )
