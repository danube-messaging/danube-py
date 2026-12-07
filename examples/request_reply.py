"""Request-reply example using DanubeClient.request_reply."""

import asyncio
import os

from danube import (
    ATTR_CORRELATION_ID,
    DanubeClientBuilder,
    SubType,
    get_correlation_id,
    get_reply_to,
)

BROKER_URL = os.environ.get("DANUBE_BROKER_URL", "http://127.0.0.1:6650")
REQUEST_TOPIC = "/default/rr_requests"
REPLY_TOPIC = "/default/rr_replies"


async def main() -> None:
    async with await DanubeClientBuilder().service_url(BROKER_URL).build() as client:
        # Ensure the request topic exists before starting the responder
        req_init = client.new_producer().with_topic(REQUEST_TOPIC).with_name("rr-init").build()
        await req_init.create()
        await req_init.close()

        responder = (
            client.new_consumer()
            .with_topic(REQUEST_TOPIC)
            .with_consumer_name("rr-responder")
            .with_subscription("rr-workers")
            .with_subscription_type(SubType.SHARED)
            .build()
        )
        await responder.subscribe()
        queue = await responder.receive()

        async def _serve() -> None:
            while True:
                msg = await queue.get()
                corr_id = get_correlation_id(msg) or ""
                reply_to = get_reply_to(msg) or REPLY_TOPIC
                body = msg.payload.decode()

                reply_prod = (
                    client.new_producer()
                    .with_topic(reply_to)
                    .with_name(f"rr-reply-{corr_id}")
                    .build()
                )
                await reply_prod.create()
                await reply_prod.send(
                    f"echo:{body}".encode(),
                    {ATTR_CORRELATION_ID: corr_id},
                )
                await reply_prod.close()
                await responder.ack(msg)

        worker = asyncio.create_task(_serve())
        try:
            reply = await client.request_reply(
                request_topic=REQUEST_TOPIC,
                reply_topic=REPLY_TOPIC,
                payload=b"ping",
                attributes={"trace": "example-1"},
                timeout=10.0,
            )
            print(
                f"Received reply: payload={reply.payload.decode()!r}, "
                f"correlation_id={get_correlation_id(reply)!r}"
            )
        finally:
            worker.cancel()
            await responder.close()


if __name__ == "__main__":
    asyncio.run(main())

