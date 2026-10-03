from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_prefix="", extra="ignore")

    service_name: str = "transcoding-service"
    environment: str = "local"

    # AWS / local emulation (LocalStack).
    aws_region: str = "eu-central-1"
    aws_endpoint_url: str | None = "http://localstack:4566"
    aws_access_key_id: str = "test"
    aws_secret_access_key: str = "test"

    # Shared with upload-service — this service reads uploaded source files
    # and writes transcoded renditions into the same bucket, under different
    # key prefixes. S3 is the deliberate database-per-service exception (see
    # root CLAUDE.md → Inter-Service Communication Convention); there is no
    # separate transcoding-service bucket.
    s3_bucket_name: str = "upload-service-media"

    # This service's own subscriber queue on the `upload-events` SNS topic
    # (see vod-upload-service/CLAUDE.md and vod-infra/localstack-init/init-aws.sh) —
    # not the `upload-events` queue itself, that one is catalog-service's.
    # LocalStack's account ID is always 000000000000, so this is predictable
    # without a runtime lookup, same as the bucket name above.
    sqs_queue_url: str = "http://localstack:4566/000000000000/transcoding-jobs"
    sqs_wait_time_seconds: int = 20

    # FFmpeg rendition ladder: label -> target height in pixels, width
    # scaled to preserve aspect ratio (see services/transcoding.py's ffmpeg
    # scale filter). Fixed per deployment, not per-job — this service has no
    # persistent store to record a job-specific ladder, and nothing upstream
    # asks for one; every job gets the same renditions.
    rendition_ladder: dict[str, int] = {"1080p": 1080, "720p": 720, "480p": 480}

    # Ceiling per rendition, not per job — a hung/pathological input (or a
    # deliberately chaos-injected slow one) must not wedge a worker forever.
    # 30 min is generous for local-dev-scale test fixtures; tune down for a
    # tighter chaos-scenario feedback loop if needed.
    ffmpeg_timeout_seconds: int = 1800

    # This service's own outbound fan-out topic: transcoding.completed /
    # transcoding.failed, published once run_transcoding_job finishes (or a
    # job fails terminally for this attempt). catalog-service and
    # notification-service each get their own subscriber SQS queue on this
    # topic, mirroring upload-service's own upload-events fan-out — see
    # vod-upload-service/CLAUDE.md and vod-infra/localstack-init/init-aws.sh.
    sns_topic_arn: str = "arn:aws:sns:eu-central-1:000000000000:transcoding-events"

    # OpenTelemetry
    otel_exporter_otlp_endpoint: str = "http://jaeger:4317"
    otel_metrics_port: int = 9464


settings = Settings()
