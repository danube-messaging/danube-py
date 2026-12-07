"""Integration test for extend_lease, report_progress, and cancel_task_tree."""

from __future__ import annotations

import asyncio

import pytest

from danube import ATTR_ROOT_MSG_ID, DanubeClient, SubType
from integration_tests.conftest import receive_one, unique_topic


@pytest.mark.asyncio
async def test_agent_primitives_end_to_end(client: DanubeClient):
    topic = unique_topic("/default/agent_primitives_py")

    producer = (
        client.new_producer()
        .with_topic(topic)
        .with_name("agent-prod")
        .with_reliable_dispatch()
        .build()
    )
    await producer.create()

    consumer = (
        client.new_consumer()
        .with_topic(topic)
        .with_consumer_name("agent-worker")
        .with_subscription("agent-sub")
        .with_subscription_type(SubType.EXCLUSIVE)
        .build()
    )
    await consumer.subscribe()

    try:
        q = await consumer.receive()
        await asyncio.sleep(0.3)

        await producer.send(b"long-running-task", {ATTR_ROOT_MSG_ID: "root-task-123"})
        msg = await receive_one(q, timeout=10.0)

        ext = await consumer.extend_lease(msg, 30_000)
        assert ext.success
        assert ext.new_deadline_ms > 0

        prog = await consumer.report_progress(msg, b"checkpoint-step-1", extension_ms=30_000)
        assert prog.accepted

        cancel = await consumer.cancel_task_tree(topic, "root-task-123", reason="it-test")
        assert cancel is not None

        await consumer.ack(msg)
    finally:
        await producer.close()
        await consumer.close()

