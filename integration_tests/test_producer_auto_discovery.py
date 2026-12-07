"""Integration test for Producer partition auto-discovery when with_partitions is omitted."""

from __future__ import annotations

import asyncio

import pytest

from danube import DanubeClient, SubType
from integration_tests.conftest import receive_messages, unique_topic


@pytest.mark.asyncio
async def test_producer_auto_discovers_existing_partitions(client: DanubeClient):
    topic = unique_topic("/default/auto_discover_parts_py")

    init = client.new_producer().with_topic(topic).with_name("part-init").with_partitions(3).build()
    await init.create()
    await init.close()

    consumer = (
        client.new_consumer()
        .with_topic(topic)
        .with_consumer_name("part-auto-cons")
        .with_subscription("part-auto-sub")
        .with_subscription_type(SubType.EXCLUSIVE)
        .build()
    )
    await consumer.subscribe()
    q = await consumer.receive()
    await asyncio.sleep(0.4)

    auto_prod = client.new_producer().with_topic(topic).with_name("part-auto-prod").build()
    try:
        await auto_prod.create()
        for i in range(9):
            await auto_prod.send(f"msg-{i}".encode())

        msgs = await receive_messages(q, 9, timeout=15.0)
        seen_partitions = {m.msg_id.topic_name for m in msgs}
        assert len(seen_partitions) == 3, f"expected 3 partitions, got {seen_partitions}"

        for m in msgs:
            await consumer.ack(m)
    finally:
        await auto_prod.close()
        await consumer.close()

