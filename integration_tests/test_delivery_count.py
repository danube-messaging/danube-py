"""Integration test verifying StreamMessage.delivery_count increments on redelivery."""

from __future__ import annotations

import asyncio

import pytest

from danube import DanubeClient, SubType
from integration_tests.conftest import receive_one, unique_topic


@pytest.mark.asyncio
async def test_delivery_count_increments_on_redelivery(client: DanubeClient):
    topic = unique_topic("/default/delivery_count_py")

    producer = (
        client.new_producer()
        .with_topic(topic)
        .with_name("dc-prod")
        .with_reliable_dispatch()
        .build()
    )
    await producer.create()

    consumer = (
        client.new_consumer()
        .with_topic(topic)
        .with_consumer_name("dc-cons")
        .with_subscription("dc-sub")
        .with_subscription_type(SubType.EXCLUSIVE)
        .build()
    )
    await consumer.subscribe()

    try:
        q = await consumer.receive()
        await asyncio.sleep(0.3)

        await producer.send(b"check-delivery-count")

        first = await receive_one(q, timeout=10.0)
        assert first.delivery_count == 1
        await consumer.nack(first, delay_ms=100, reason="trigger redelivery")

        second = await receive_one(q, timeout=10.0)
        assert second.delivery_count >= 2
        assert second.msg_id.topic_offset == first.msg_id.topic_offset
        await consumer.ack(second)
    finally:
        await producer.close()
        await consumer.close()

