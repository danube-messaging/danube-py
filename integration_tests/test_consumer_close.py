"""Integration test for graceful CloseConsumer RPC enabling immediate handover."""

from __future__ import annotations

import asyncio

import pytest

from danube import DanubeClient, SubType
from integration_tests.conftest import receive_one, unique_topic


@pytest.mark.asyncio
async def test_exclusive_handover_immediate_after_close(client: DanubeClient):
    topic = unique_topic("/default/consumer_close_py")
    sub = "exclusive-handover-sub"

    producer = client.new_producer().with_topic(topic).with_name("close-prod").build()
    await producer.create()

    first = (
        client.new_consumer()
        .with_topic(topic)
        .with_consumer_name("consumer-1")
        .with_subscription(sub)
        .with_subscription_type(SubType.EXCLUSIVE)
        .build()
    )
    await first.subscribe()
    q1 = await first.receive()
    await asyncio.sleep(0.3)

    await producer.send(b"first")
    m1 = await receive_one(q1, timeout=10.0)
    assert m1.payload == b"first"
    await first.ack(m1)

    # Sends CloseConsumer so exclusive lock releases immediately
    await first.close()

    second = (
        client.new_consumer()
        .with_topic(topic)
        .with_consumer_name("consumer-2")
        .with_subscription(sub)
        .with_subscription_type(SubType.EXCLUSIVE)
        .build()
    )
    try:
        await second.subscribe()
        q2 = await second.receive()
        await asyncio.sleep(0.3)

        await producer.send(b"second")
        m2 = await receive_one(q2, timeout=10.0)
        assert m2.payload == b"second"
        await second.ack(m2)
    finally:
        await producer.close()
        await second.close()

