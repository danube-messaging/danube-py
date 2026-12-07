from __future__ import annotations

import asyncio
import itertools
import logging
from typing import TYPE_CHECKING, Optional

import grpc

from danube.errors import UnrecoverableError
from danube.proto import DanubeApi_pb2, DanubeApi_pb2_grpc
from danube.retry_manager import RetryManager, insert_proxy_header

if TYPE_CHECKING:
    from danube.client import DanubeClient

logger = logging.getLogger(__name__)


class TopicConsumer:
    """Low-level consumer bound to a single topic (or topic-partition)."""

    def __init__(
        self,
        client: DanubeClient,
        topic_name: str,
        consumer_name: str,
        subscription: str,
        subscription_type: int,
        key_filters: Optional[list[str]] = None,
        initial_position: int = 0,
        max_retries: int = 0,
        base_backoff_ms: int = 0,
        max_backoff_ms: int = 0,
    ) -> None:
        self.client = client
        self.topic_name = topic_name
        self.consumer_name = consumer_name
        self.consumer_id: int = 0
        self.subscription = subscription
        self.subscription_type = subscription_type
        self.key_filters = key_filters or []
        self.initial_position = initial_position
        self._request_id = itertools.count(1)
        self.retry_manager = RetryManager(max_retries, base_backoff_ms, max_backoff_ms)
        self._stub: Optional[DanubeApi_pb2_grpc.ConsumerServiceStub] = None
        self.stop_event = asyncio.Event()
        self._health_task: Optional[asyncio.Task] = None
        # dual-URL + proxy fields
        self.broker_addr: str = client.uri
        self.connect_url: str = client.uri
        self.proxy: bool = False

    def stop(self) -> None:
        self.stop_event.set()
        if self._health_task is not None:
            self._health_task.cancel()
            self._health_task = None

    async def subscribe(self) -> int:
        # Perform an initial topic lookup to discover the owning broker.
        # This sets broker_addr, connect_url, and proxy flag so that
        # proxy routing headers are present from the very first RPC.
        await self._lookup_new_broker()

        attempts = 0
        last_err: Optional[Exception] = None
        while True:
            try:
                return await self._try_subscribe()
            except Exception as err:
                last_err = err

            if not self.retry_manager.is_retryable(last_err):
                raise last_err

            attempts += 1
            if attempts > self.retry_manager.max_retries:
                raise last_err

            await self._lookup_new_broker()
            backoff = self.retry_manager.calculate_backoff(attempts - 1)
            await asyncio.sleep(backoff)

    async def _try_subscribe(self) -> int:
        await self._connect()

        request = DanubeApi_pb2.ConsumerRequest(
            request_id=next(self._request_id),
            topic_name=self.topic_name,
            consumer_name=self.consumer_name,
            subscription=self.subscription,
            subscription_type=self.subscription_type,
            key_filters=self.key_filters,
            initial_position=self.initial_position,
        )

        metadata = await self._metadata()

        try:
            resp = await self._stub.Subscribe(request, metadata=metadata)
        except grpc.aio.AioRpcError as err:
            if err.code() == grpc.StatusCode.ALREADY_EXISTS:
                raise UnrecoverableError(f"consumer already exists: {err}") from err
            raise

        self.consumer_id = resp.consumer_id

        if self._health_task is not None:
            self._health_task.cancel()
            self._health_task = None
        self.stop_event.clear()

        self._health_task = await self.client.health_check_service.start_health_check(
            self.connect_url,
            self.broker_addr,
            self.proxy,
            DanubeApi_pb2.HealthCheckRequest.Consumer,
            self.consumer_id,
            self.stop_event,
        )

        return self.consumer_id

    async def receive(self):
        """Open a streaming RPC for receiving messages."""
        if self._stub is None:
            raise UnrecoverableError("receive: consumer is not connected")

        request = DanubeApi_pb2.ReceiveRequest(
            request_id=next(self._request_id),
            consumer_id=self.consumer_id,
        )
        return self._stub.ReceiveMessages(request, metadata=await self._metadata())

    async def send_ack(self, request_id: int, msg_id, subscription_name: str):
        """Acknowledge a received message."""
        if self._stub is None:
            raise UnrecoverableError("send_ack: consumer is not connected")

        ack_request = DanubeApi_pb2.AckRequest(
            request_id=request_id,
            msg_id=msg_id,
            subscription_name=subscription_name,
        )
        return await self._stub.Ack(ack_request, metadata=await self._metadata())

    async def send_nack(
        self,
        request_id: int,
        msg_id,
        subscription_name: str,
        delay_ms: Optional[int] = None,
        reason: Optional[str] = None,
    ):
        """Send a negative acknowledgement for a received message."""
        if self._stub is None:
            raise UnrecoverableError("send_nack: consumer is not connected")

        kwargs = dict(
            request_id=request_id,
            msg_id=msg_id,
            subscription_name=subscription_name,
        )
        if delay_ms is not None:
            kwargs["delay_ms"] = delay_ms
        if reason is not None:
            kwargs["reason"] = reason

        nack_request = DanubeApi_pb2.NackRequest(**kwargs)
        return await self._stub.Nack(nack_request, metadata=await self._metadata())

    async def send_extend_visibility(
        self,
        request_id: int,
        msg_id,
        subscription_name: str,
        extension_ms: int,
    ) -> DanubeApi_pb2.ExtendVisibilityResponse:
        """Extend the ack visibility deadline for an in-flight message."""
        if self._stub is None:
            raise UnrecoverableError("send_extend_visibility: consumer is not connected")

        req = DanubeApi_pb2.ExtendVisibilityRequest(
            request_id=request_id,
            msg_id=msg_id,
            subscription_name=subscription_name,
            extension_ms=extension_ms,
        )
        return await self._stub.ExtendVisibility(req, metadata=await self._metadata())

    async def send_report_progress(
        self,
        request_id: int,
        msg_id,
        subscription_name: str,
        checkpoint: bytes,
        extension_ms: int = 0,
    ) -> DanubeApi_pb2.ReportProgressResponse:
        """Report an incremental progress checkpoint and optionally extend visibility."""
        if self._stub is None:
            raise UnrecoverableError("send_report_progress: consumer is not connected")

        req = DanubeApi_pb2.ReportProgressRequest(
            request_id=request_id,
            msg_id=msg_id,
            subscription_name=subscription_name,
            checkpoint=checkpoint,
            extension_ms=extension_ms,
        )
        return await self._stub.ReportProgress(req, metadata=await self._metadata())

    async def send_cancel_task_tree(
        self,
        request_id: int,
        topic_name: str,
        root_msg_id: str,
        reason: Optional[str] = None,
    ) -> DanubeApi_pb2.CancelTaskTreeResponse:
        """Cancel all in-flight and queued tasks under root_msg_id on topic_name."""
        if self._stub is None:
            raise UnrecoverableError("send_cancel_task_tree: consumer is not connected")

        req = DanubeApi_pb2.CancelTaskTreeRequest(
            request_id=request_id,
            topic_name=topic_name,
            root_msg_id=root_msg_id,
            reason=reason or "",
        )
        return await self._stub.CancelTaskTree(req, metadata=await self._metadata())

    async def close_on_broker(self, timeout: float = 2.0) -> None:
        """Notify the broker that this consumer is closing immediately."""
        cid = self.consumer_id
        self.consumer_id = 0
        if cid == 0 or self._stub is None:
            return

        req = DanubeApi_pb2.CloseConsumerRequest(
            request_id=next(self._request_id),
            consumer_id=cid,
        )
        try:
            metadata = await asyncio.wait_for(self._metadata(), timeout=timeout)
            await self._stub.CloseConsumer(req, metadata=metadata, timeout=timeout)
        except grpc.aio.AioRpcError as err:
            if err.code() != grpc.StatusCode.UNIMPLEMENTED:
                logger.debug("CloseConsumer failed for %s (consumer_id=%d): %s", self.topic_name, cid, err)
        except Exception as exc:
            logger.debug("CloseConsumer failed for %s (consumer_id=%d): %s", self.topic_name, cid, exc)

    async def _metadata(self):
        metadata = await self.client.auth_service.attach_token_if_needed(self.connect_url)
        return insert_proxy_header(metadata, self.broker_addr, self.proxy)

    async def _connect(self) -> None:
        conn = await self.client.connection_manager.get_connection(self.broker_addr, self.connect_url)
        self._stub = DanubeApi_pb2_grpc.ConsumerServiceStub(conn.channel)

    async def _lookup_new_broker(self) -> None:
        try:
            addr = await self.client.lookup_service.handle_lookup(self.connect_url, self.topic_name)
            self.broker_addr = addr.broker_url
            self.connect_url = addr.connect_url
            self.proxy = addr.proxy
        except Exception:
            pass
