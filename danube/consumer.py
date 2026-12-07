from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass
from enum import IntEnum
from typing import TYPE_CHECKING, Optional

from danube.errors import DanubeError, UnrecoverableError
from danube.proto import DanubeApi_pb2
from danube.retry_manager import RetryManager
from danube.topic_consumer import TopicConsumer

if TYPE_CHECKING:
    from danube.client import DanubeClient

logger = logging.getLogger(__name__)

RECEIVE_CHANNEL_BUFFER = 100
GRACEFUL_CLOSE_DELAY_SECS = 0.1


class SubType(IntEnum):
    """Subscription type."""
    EXCLUSIVE = 0
    SHARED = 1
    FAILOVER = 2
    KEY_SHARED = 3


class InitialPosition(IntEnum):
    """Where a new subscription starts reading messages."""
    LATEST = 0
    EARLIEST = 1


@dataclass
class ConsumerOptions:
    """Retry configuration for consumers."""
    max_retries: int = 0
    base_backoff_ms: int = 0
    max_backoff_ms: int = 0


class Consumer:
    """High-level consumer supporting partitioned and non-partitioned topics."""

    def __init__(
        self,
        client: DanubeClient,
        topic_name: str,
        consumer_name: str,
        subscription: str,
        subscription_type: SubType,
        options: ConsumerOptions,
        key_filters: Optional[list[str]] = None,
        initial_position: InitialPosition = InitialPosition.LATEST,
    ) -> None:
        self._client = client
        self._topic_name = topic_name
        self._consumer_name = consumer_name
        self._subscription = subscription
        self._subscription_type = subscription_type
        self._options = options
        self._key_filters = key_filters or []
        self._initial_position = initial_position
        self._consumers: dict[str, TopicConsumer] = {}
        self._shutdown = asyncio.Event()
        self._tasks: list[asyncio.Task] = []

    async def __aenter__(self) -> Consumer:
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        await self.close()

    async def subscribe(self) -> None:
        """Subscribe to all partitions of the topic."""
        partitions = await self._client.lookup_service.topic_partitions(
            self._client.uri, self._topic_name
        )

        async def _subscribe_one(partition: str) -> tuple[str, TopicConsumer]:
            tc = TopicConsumer(
                client=self._client,
                topic_name=partition,
                consumer_name=self._consumer_name,
                subscription=self._subscription,
                subscription_type=int(self._subscription_type),
                key_filters=self._key_filters,
                initial_position=int(self._initial_position),
                max_retries=self._options.max_retries,
                base_backoff_ms=self._options.base_backoff_ms,
                max_backoff_ms=self._options.max_backoff_ms,
            )
            await tc.subscribe()
            return partition, tc

        results = await asyncio.gather(*[_subscribe_one(p) for p in partitions])
        self._consumers = {name: tc for name, tc in results}

        if not self._consumers:
            raise DanubeError("no partitions found")

    async def receive(self) -> asyncio.Queue[DanubeApi_pb2.StreamMessage]:
        """Start receiving messages from all partitions. Returns an asyncio.Queue."""
        queue: asyncio.Queue[DanubeApi_pb2.StreamMessage] = asyncio.Queue(
            maxsize=RECEIVE_CHANNEL_BUFFER
        )

        retry_manager = RetryManager(
            self._options.max_retries,
            self._options.base_backoff_ms,
            self._options.max_backoff_ms,
        )

        for tc in self._consumers.values():
            task = asyncio.create_task(
                _partition_receive_loop(tc, queue, retry_manager, self._shutdown)
            )
            self._tasks.append(task)

        return queue

    async def ack(self, message: DanubeApi_pb2.StreamMessage) -> None:
        """Acknowledge a received message."""
        topic_name = message.msg_id.topic_name
        tc = self._consumers.get(topic_name)
        if tc is not None:
            await tc.send_ack(message.request_id, message.msg_id, self._subscription)

    async def nack(
        self,
        message: DanubeApi_pb2.StreamMessage,
        delay_ms: Optional[int] = None,
        reason: Optional[str] = None,
    ) -> None:
        """Send a negative acknowledgement for a received message."""
        topic_name = message.msg_id.topic_name
        tc = self._consumers.get(topic_name)
        if tc is not None:
            await tc.send_nack(
                message.request_id, message.msg_id, self._subscription, delay_ms, reason
            )

    async def extend_lease(
        self,
        message: DanubeApi_pb2.StreamMessage,
        extension_ms: int,
    ) -> DanubeApi_pb2.ExtendVisibilityResponse:
        """Extend the ack visibility deadline for an in-flight message."""
        topic_name = message.msg_id.topic_name
        tc = self._consumers.get(topic_name)
        if tc is None:
            raise UnrecoverableError(f"TopicConsumer not found for topic {topic_name}")
        return await tc.send_extend_visibility(
            message.request_id, message.msg_id, self._subscription, extension_ms
        )

    async def report_progress(
        self,
        message: DanubeApi_pb2.StreamMessage,
        checkpoint: bytes,
        extension_ms: int = 0,
    ) -> DanubeApi_pb2.ReportProgressResponse:
        """Report an incremental checkpoint (<= 64 KiB) and optionally extend visibility."""
        topic_name = message.msg_id.topic_name
        tc = self._consumers.get(topic_name)
        if tc is None:
            raise UnrecoverableError(f"TopicConsumer not found for topic {topic_name}")
        return await tc.send_report_progress(
            message.request_id, message.msg_id, self._subscription, checkpoint, extension_ms
        )

    async def cancel_task_tree(
        self,
        topic_name: str,
        root_msg_id: str,
        reason: Optional[str] = None,
    ) -> DanubeApi_pb2.CancelTaskTreeResponse:
        """Cancel all in-flight and queued tasks under root_msg_id on topic_name."""
        tc = self._consumers.get(topic_name)
        if tc is None:
            raise UnrecoverableError(f"TopicConsumer not found for topic {topic_name}")
        return await tc.send_cancel_task_tree(0, topic_name, root_msg_id, reason)

    async def close(self) -> None:
        """Gracefully stop all receive tasks, health checks, and deregister on broker."""
        self._shutdown.set()
        for task in self._tasks:
            task.cancel()
        if self._tasks:
            await asyncio.gather(*self._tasks, return_exceptions=True)
            self._tasks.clear()
        for tc in self._consumers.values():
            tc.stop()
            await tc.close_on_broker(timeout=2.0)


async def _partition_receive_loop(
    consumer: TopicConsumer,
    queue: asyncio.Queue,
    retry_manager: RetryManager,
    shutdown: asyncio.Event,
) -> None:
    attempts = 0

    while not shutdown.is_set():
        try:
            stream = await consumer.receive()
        except UnrecoverableError:
            try:
                await consumer.subscribe()
                attempts = 0
                continue
            except Exception:
                return
        except Exception as err:
            if retry_manager.is_retryable(err):
                attempts += 1
                if attempts > retry_manager.max_retries:
                    try:
                        await consumer.subscribe()
                        attempts = 0
                        continue
                    except Exception:
                        return
                backoff = retry_manager.calculate_backoff(attempts - 1)
                await asyncio.sleep(backoff)
                continue
            else:
                logger.error("non-retryable error in consumer receive: %s", err)
                return

        # Stream opened successfully
        attempts = 0
        try:
            async for message in stream:
                if shutdown.is_set():
                    return
                if consumer.stop_event.is_set():
                    break
                await queue.put(message)
        except Exception as exc:
            logger.warning("error receiving message: %s", exc)
            if shutdown.is_set():
                return
            if not consumer.stop_event.is_set():
                if retry_manager.is_retryable(exc):
                    attempts += 1
                    if attempts > retry_manager.max_retries:
                        try:
                            await consumer.subscribe()
                            attempts = 0
                        except Exception:
                            return
                    else:
                        await asyncio.sleep(retry_manager.calculate_backoff(attempts - 1))
                else:
                    return

        if shutdown.is_set():
            return

        # Broker signaled close via health check
        if consumer.stop_event.is_set():
            consumer.stop_event.clear()
            logger.warning("broker signaled topic close, triggering resubscription")
            try:
                await consumer.subscribe()
                continue
            except Exception as exc:
                logger.error("resubscription failed after broker close signal: %s", exc)
                return


class ConsumerBuilder:
    """Builder for creating Consumer instances."""

    def __init__(self, client: DanubeClient) -> None:
        self._client = client
        self._topic: str = ""
        self._consumer_name: str = ""
        self._subscription: str = ""
        self._subscription_type: SubType = SubType.SHARED
        self._options = ConsumerOptions()
        self._key_filters: list[str] = []
        self._initial_position: InitialPosition = InitialPosition.LATEST

    def with_topic(self, topic: str) -> ConsumerBuilder:
        self._topic = topic
        return self

    def with_consumer_name(self, name: str) -> ConsumerBuilder:
        self._consumer_name = name
        return self

    def with_subscription(self, subscription: str) -> ConsumerBuilder:
        self._subscription = subscription
        return self

    def with_subscription_type(self, sub_type: SubType) -> ConsumerBuilder:
        self._subscription_type = sub_type
        return self

    def with_options(self, options: ConsumerOptions) -> ConsumerBuilder:
        self._options = options
        return self

    def with_key_filter(self, pattern: str) -> ConsumerBuilder:
        """Add a key filter pattern for KEY_SHARED subscriptions.

        Uses glob syntax: ``"user-*"``, ``"eu-west-?"``, ``"*"``.
        """
        self._key_filters.append(pattern)
        return self

    def with_key_filters(self, patterns: list[str]) -> ConsumerBuilder:
        """Add multiple key filter patterns for KEY_SHARED subscriptions."""
        self._key_filters.extend(patterns)
        return self

    def with_initial_position(self, position: InitialPosition) -> ConsumerBuilder:
        """Set where a new subscription starts reading messages (default LATEST)."""
        self._initial_position = position
        return self

    def build(self) -> Consumer:
        if not self._topic or not self._consumer_name or not self._subscription:
            raise ValueError("topic, consumer_name, and subscription are required")

        return Consumer(
            client=self._client,
            topic_name=self._topic,
            consumer_name=self._consumer_name,
            subscription=self._subscription,
            subscription_type=self._subscription_type,
            options=self._options,
            key_filters=self._key_filters,
            initial_position=self._initial_position,
        )
