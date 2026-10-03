import json

from transcoding_service.clients.aws import get_s3_transfer_client, get_sqs_client
from transcoding_service.config import settings
from transcoding_service.worker import poll_once


def test_poll_once_processes_and_deletes_well_formed_message(sqs_queue, sns_topic, fake_ffmpeg, make_upload_event):
    upload_id = "u1"
    get_s3_transfer_client().put_object(
        Bucket=settings.s3_bucket_name,
        Key=f"{upload_id}/content/movie.mp4",
        Body=b"fake-source-video",
    )
    client = get_sqs_client()
    client.send_message(QueueUrl=sqs_queue, MessageBody=json.dumps(make_upload_event(upload_id)))

    processed = poll_once(client)

    assert processed == 1
    assert len(fake_ffmpeg) == len(settings.rendition_ladder)
    remaining = client.receive_message(QueueUrl=sqs_queue, WaitTimeSeconds=0)
    assert "Messages" not in remaining

    # process_transcoding_job also published a completion event — confirm
    # it actually made it out via the SNS fan-out, not just that the job
    # itself succeeded.
    published_messages = client.receive_message(QueueUrl=sns_topic, WaitTimeSeconds=0).get("Messages", [])
    assert len(published_messages) == 1
    published = json.loads(published_messages[0]["Body"])
    assert published["event_type"] == "transcoding.completed"
    assert published["upload_id"] == upload_id


def test_poll_once_leaves_invalid_json_for_redelivery(sqs_queue):
    client = get_sqs_client()
    client.send_message(QueueUrl=sqs_queue, MessageBody="not valid json")

    processed = poll_once(client)

    assert processed == 1
    # not deleted — still owned by this receive's visibility timeout.
    # ApproximateNumberOfMessagesNotVisible reflects messages held by an
    # unacked receive, which is what proves it wasn't removed from the queue.
    attrs = client.get_queue_attributes(
        QueueUrl=sqs_queue, AttributeNames=["ApproximateNumberOfMessagesNotVisible"]
    )
    assert int(attrs["Attributes"]["ApproximateNumberOfMessagesNotVisible"]) == 1


def test_poll_once_leaves_incomplete_event_for_redelivery(sqs_queue):
    client = get_sqs_client()
    client.send_message(QueueUrl=sqs_queue, MessageBody=json.dumps({"upload_id": "u1"}))  # missing "content"

    processed = poll_once(client)

    assert processed == 1
    attrs = client.get_queue_attributes(
        QueueUrl=sqs_queue, AttributeNames=["ApproximateNumberOfMessagesNotVisible"]
    )
    assert int(attrs["Attributes"]["ApproximateNumberOfMessagesNotVisible"]) == 1


def test_poll_once_leaves_message_for_redelivery_when_source_missing(sqs_queue, make_upload_event):
    # No source object put in S3 — process_transcoding_job raises
    # TranscodingStorageError, which worker.py should also leave for redelivery.
    client = get_sqs_client()
    client.send_message(QueueUrl=sqs_queue, MessageBody=json.dumps(make_upload_event("u1")))

    processed = poll_once(client)

    assert processed == 1
    attrs = client.get_queue_attributes(
        QueueUrl=sqs_queue, AttributeNames=["ApproximateNumberOfMessagesNotVisible"]
    )
    assert int(attrs["Attributes"]["ApproximateNumberOfMessagesNotVisible"]) == 1


def test_poll_once_no_messages_returns_zero(sqs_queue):
    client = get_sqs_client()

    processed = poll_once(client)

    assert processed == 0
