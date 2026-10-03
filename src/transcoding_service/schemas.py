from pydantic import BaseModel


class MediaAssetRef(BaseModel):
    s3_bucket: str
    s3_key: str
    content_type: str


class TranscodingJob(BaseModel):
    """Parsed from an `upload.created` event read off the `transcoding-jobs`
    SQS queue (see config.py). Only the fields this service actually reads —
    upload-service's event carries more (title/description/tags/thumbnail),
    catalog-service's concern, not this service's."""

    upload_id: str
    content: MediaAssetRef


class Rendition(BaseModel):
    """One output of a transcoding job — a single resolution's encoded file,
    already written to S3."""

    resolution: str
    s3_bucket: str
    s3_key: str
    content_type: str


class TranscodingResult(BaseModel):
    """Outcome of run_transcoding_job for one upload — also the payload
    published as a transcoding.completed/transcoding.failed event (see
    services/transcoding.py::_publish_completion_event)."""

    upload_id: str
    status: str
    renditions: list[Rendition]
    failure_reason: str | None = None
