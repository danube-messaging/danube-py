"""Integration tests for InitialPosition (LATEST vs EARLIEST)."""

from __future__ import annotations

import asyncio

import grpc
import pytest

from danube import DanubeClient, InitialPosition, SubType
from integration_tests.conftest import receive_messages, receive_one, unique_topic


@pytest.mark.asyncio
async def test_earliest_reads_retained_messages_while_latest_skips(client: DanubeClient):
    topic = unique_topic("/default/initial_position_reliable_py")

    producer = (
        client.new_producer()
        .with_topic(topic)
        .with_name("init-pos-prod")
        .with_reliable_dispatch()
        .build()
    )
    await producer.create()
    for i in range(3):
        await producer.send(f"msg-{i}".encode())
    await producer.close()

    earliest = (
        client.new_consumer()
        .with_topic(topic)
        .with_consumer_name("c-earliest")
        .with_subscription("sub-earliest")
        .with_subscription_type(SubType.EXCLUSIVE)
        .with_initial_position(InitialPosition.EARLIEST)
        .build()
    )
    await earliest.subscribe()
    try:
        q = await earliest.receive()
        msgs = await receive_messages(q, 3, timeout=10.0)
        assert [m.payload for m in msgs] == [b"msg-0", b"msg-1", b"msg-2"]
        for m in msgs:
            await earliest.ack(m)
    finally:
        await earliest.close()

    latest = (
        client.new_consumer()
        .with_topic(topic)
        .with_consumer_name("c-latest")
        .with_subscription("sub-latest")
        .with_subscription_type(SubType.EXCLUSIVE)
        .with_initial_position(InitialPosition.LATEST)
        .build()
    )
    await latest.subscribe()
    try:
        q_latest = await latest.receive()
        await asyncio.sleep(0.5)
        assert q_latest.empty(), "LATEST subscription should skip messages published before subscribe"

        tail = (
            client.new_producer()
            .with_topic(topic)
            .with_name("init-pos-tail")
            .with_reliable_dispatch()
            .build()
        )
        await tail.create()
        await tail.send(b"after-subscribe")
        await tail.close()

        msg = await receive_one(q_latest, timeout=10.0)
        assert msg.payload == b"after-subscribe"
        await latest.ack(msg)
    finally:
        await latest.close()


@pytest.mark.asyncio
async def test_earliest_rejected_on_non_reliable_topic(client: DanubeClient):
    topic = unique_topic("/default/initial_position_non_reliable_py")

    producer = client.new_producer().with_topic(topic).with_name("non-rel-prod").build()
    await producer.create()
    await producer.close()

    consumer = (
        client.new_consumer()
        .with_topic(topic)
        .with_consumer_name("c-earliest-invalid")
        .with_subscription("sub-earliest-invalid")
        .with_subscription_type(SubType.EXCLUSIVE)
        .with_initial_position(InitialPosition.EARLIEST)
        .build()
    )
    with pytest.raises(grpc.aio.AioRpcError):
        await consumer.subscribe()
    await consumer.close()

