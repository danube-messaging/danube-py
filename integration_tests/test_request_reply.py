"""Integration tests for DanubeClient.request_reply."""

from __future__ import annotations

import asyncio

import pytest

from danube import (
    ATTR_CORRELATION_ID,
    DanubeClient,
    SubType,
    UnrecoverableError,
    get_correlation_id,
    get_reply_to,
)
from integration_tests.conftest import unique_topic


@pytest.mark.asyncio
async def test_request_reply_round_trip_and_timeout(client: DanubeClient):
    request_topic = unique_topic("/default/rr_requests_py")
    reply_topic = unique_topic("/default/rr_replies_py")

    init = client.new_producer().with_topic(request_topic).with_name("rr-init").build()
    await init.create()
    await init.close()

    responder = (
        client.new_consumer()
        .with_topic(request_topic)
        .with_consumer_name("rr-worker")
        .with_subscription("rr-sub")
        .with_subscription_type(SubType.SHARED)
        .build()
    )
    await responder.subscribe()
    queue = await responder.receive()

    async def _worker() -> None:
        while True:
            msg = await queue.get()
            corr_id = get_correlation_id(msg) or ""
            target_reply = get_reply_to(msg) or reply_topic
            body = msg.payload.decode()

            rp = (
                client.new_producer()
                .with_topic(target_reply)
                .with_name(f"rr-reply-{corr_id}")
                .build()
            )
            await rp.create()
            await rp.send(f"echo:{body}".encode(), {ATTR_CORRELATION_ID: corr_id})
            await rp.close()
            await responder.ack(msg)

    worker_task = asyncio.create_task(_worker())
    try:
        reply = await client.request_reply(
            request_topic=request_topic,
            reply_topic=reply_topic,
            payload=b"ping",
            attributes={"trace": "t-1"},
            timeout=10.0,
        )
        assert reply.payload == b"echo:ping"
        assert get_correlation_id(reply)
    finally:
        worker_task.cancel()
        await asyncio.gather(worker_task, return_exceptions=True)
        await responder.close()

    with pytest.raises(UnrecoverableError):
        await client.request_reply(
            request_topic=unique_topic("/default/rr_timeout_req_py"),
            reply_topic=unique_topic("/default/rr_timeout_rep_py"),
            payload=b"nobody-listening",
            timeout=0.8,
        )

