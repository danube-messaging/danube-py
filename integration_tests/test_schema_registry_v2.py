"""Schema registry v2: subject lookups, soft and permanent deletes, version 0,
primitive types and raw Avro payloads."""

from __future__ import annotations

import asyncio
import io
import json

import grpc
import pytest

from danube import DanubeClient, SchemaError, SchemaType, SubType
from integration_tests.conftest import receive_one, unique_topic

JSON_V1 = b'{"type": "object", "properties": {"id": {"type": "integer"}}}'


async def _register(client: DanubeClient, subject: str, data: bytes = JSON_V1) -> int:
    return await (
        client.schema()
        .register_schema(subject)
        .with_type(SchemaType.JSON_SCHEMA)
        .with_schema_data(data)
        .execute()
    )


@pytest.mark.asyncio
async def test_soft_deleted_version_still_readable_by_subject(client: DanubeClient):
    """A soft delete hides a version from "latest" but keeps it readable."""
    schema_client = client.schema()
    subject = unique_topic("soft-delete-py")
    await _register(client, subject)

    ok, _ = await schema_client.delete_subject(subject)
    assert ok

    info = await schema_client.get_subject_version(subject, 1)
    assert info.version == 1
    assert info.schema_definition == JSON_V1, "schema comes back exactly as registered"
    assert subject not in [s.subject for s in await schema_client.list_subjects()]


@pytest.mark.asyncio
async def test_permanent_delete_refused_while_topic_uses_subject(client: DanubeClient):
    """A permanent delete of a subject bound to a topic needs force."""
    schema_client = client.schema()
    subject = unique_topic("in-use-py")
    topic = unique_topic("/default/in_use_py")
    await _register(client, subject)

    producer = client.new_producer().with_topic(topic).with_name("in_use_producer").build()
    await producer.create()
    await producer.close()
    await schema_client.configure_topic_schema(topic, subject, "none")

    with pytest.raises(grpc.aio.AioRpcError) as err:
        await schema_client.delete_subject(subject, permanent=True)
    assert err.value.code() == grpc.StatusCode.FAILED_PRECONDITION

    ok, _ = await schema_client.delete_subject(subject, permanent=True, force=True)
    assert ok


@pytest.mark.asyncio
async def test_version_zero_is_rejected_before_any_rpc(client: DanubeClient):
    producer = (
        client.new_producer()
        .with_topic(unique_topic("/default/zero_version_py"))
        .with_name("zero_version_producer")
        .with_schema_version("any-subject", 0)
        .build()
    )
    with pytest.raises(SchemaError, match="versions start at 1"):
        await producer.create()


@pytest.mark.asyncio
async def test_primitive_types_register_without_data(client: DanubeClient):
    schema_client = client.schema()
    subject = unique_topic("number-py")
    await schema_client.register_schema(subject).with_type(SchemaType.NUMBER).execute()
    info = await schema_client.get_latest_schema(subject)
    assert info.schema_type == "number"
    assert info.schema_definition == b""


@pytest.mark.asyncio
async def test_avro_raw_datum_round_trip(client: DanubeClient):
    """Producer sends raw Avro datums; the consumer decodes with the message's version."""
    fastavro = pytest.importorskip("fastavro")
    schema_client = client.schema()
    subject = unique_topic("avro-raw-py")
    topic = unique_topic("/default/avro_raw_py")
    avro_schema = {
        "type": "record",
        "name": "Reading",
        "fields": [{"name": "sensor", "type": "string"}, {"name": "value", "type": "double"}],
    }
    await (
        schema_client.register_schema(subject)
        .with_type(SchemaType.AVRO)
        .with_schema_data(json.dumps(avro_schema).encode())
        .execute()
    )

    producer = (
        client.new_producer()
        .with_topic(topic)
        .with_name("avro_raw_producer")
        .with_schema_subject(subject)
        .build()
    )
    await producer.create()
    consumer = (
        client.new_consumer()
        .with_topic(topic)
        .with_consumer_name("avro_raw_consumer")
        .with_subscription("avro_raw_sub")
        .with_subscription_type(SubType.EXCLUSIVE)
        .build()
    )
    await consumer.subscribe()
    try:
        queue = await consumer.receive()
        await asyncio.sleep(0.2)

        buf = io.BytesIO()
        fastavro.schemaless_writer(buf, fastavro.parse_schema(avro_schema), {"sensor": "t1", "value": 21.5})
        await producer.send(buf.getvalue())

        msg = await receive_one(queue, timeout=5.0)
        info = await schema_client.get_schema_version(msg.schema_id, msg.schema_version)
        writer = fastavro.parse_schema(json.loads(info.schema_definition_as_string()))
        assert fastavro.schemaless_reader(io.BytesIO(msg.payload), writer) == {"sensor": "t1", "value": 21.5}
        await consumer.ack(msg)
    finally:
        await producer.close()
        await consumer.close()
