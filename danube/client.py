from __future__ import annotations

import asyncio
import secrets
import time
from typing import Callable, Optional

import grpc

from danube.attributes import ATTR_CORRELATION_ID, ATTR_REPLY_TO, get_correlation_id
from danube.auth_service import AuthService
from danube.connection_manager import BrokerAddress, ConnectionManager, ConnectionOptions
from danube.consumer import ConsumerBuilder, SubType
from danube.errors import UnrecoverableError
from danube.health_check import HealthCheckService
from danube.lookup_service import LookupService
from danube.producer import ProducerBuilder
from danube.proto import DanubeApi_pb2
from danube.schema_registry_client import SchemaRegistryClient


def build_request_reply_attributes(
    attributes: Optional[dict[str, str]],
    correlation_id: str,
    reply_topic: str,
) -> dict[str, str]:
    merged = dict(attributes) if attributes else {}
    merged[ATTR_CORRELATION_ID] = correlation_id
    merged[ATTR_REPLY_TO] = reply_topic
    return merged


def matches_correlation_id(message: DanubeApi_pb2.StreamMessage, expected: str) -> bool:
    return get_correlation_id(message) == expected


class DanubeClient:
    """Main client for interacting with the Danube messaging system."""

    def __init__(
        self,
        uri: str,
        connection_manager: ConnectionManager,
        lookup_service: LookupService,
        health_check_service: HealthCheckService,
        auth_service: AuthService,
    ) -> None:
        self.uri = uri
        self.connection_manager = connection_manager
        self.lookup_service = lookup_service
        self.health_check_service = health_check_service
        self.auth_service = auth_service

    def new_producer(self) -> ProducerBuilder:
        return ProducerBuilder(self)

    def new_consumer(self) -> ConsumerBuilder:
        return ConsumerBuilder(self)

    def schema(self) -> SchemaRegistryClient:
        return SchemaRegistryClient(
            self.connection_manager, self.auth_service, self.uri
        )

    async def lookup_topic(
        self, addr: str, topic: str
    ) -> DanubeApi_pb2.TopicLookupResponse:
        """Query the broker responsible for a topic."""
        return await self.lookup_service.lookup_topic(addr, topic)

    async def resolve_topic_broker(self, topic: str) -> BrokerAddress:
        """Resolve which broker owns a topic in the cluster, following redirects."""
        return await self.lookup_service.handle_lookup(self.uri, topic)

    async def get_broker_channel(self, broker: BrokerAddress) -> grpc.aio.Channel:
        """Return a pooled async gRPC channel to a specific broker."""
        conn = await self.connection_manager.get_connection(
            broker.broker_url, broker.connect_url
        )
        return conn.channel

    async def get_service_channel(self) -> grpc.aio.Channel:
        """Return a pooled async gRPC channel to the configured service URL."""
        conn = await self.connection_manager.get_connection(self.uri, self.uri)
        return conn.channel

    async def request_reply(
        self,
        request_topic: str,
        reply_topic: str,
        payload: bytes,
        attributes: Optional[dict[str, str]] = None,
        timeout: float = 30.0,
    ) -> DanubeApi_pb2.StreamMessage:
        """Publish a request and wait on a Non-Reliable reply_topic for a matching correlation ID."""
        if not request_topic:
            raise ValueError("request_topic is required")
        if not reply_topic:
            raise ValueError("reply_topic is required")
        if timeout <= 0:
            raise ValueError("timeout must be positive")

        correlation_id = f"req-{secrets.token_hex(8)}"
        attrs = build_request_reply_attributes(attributes, correlation_id, reply_topic)

        reply_topic_missing = True
        try:
            partitions = await self.lookup_service.topic_partitions(self.uri, reply_topic)
            reply_topic_missing = len(partitions) == 0
        except Exception:
            reply_topic_missing = True

        if reply_topic_missing:
            reply_init = (
                self.new_producer()
                .with_topic(reply_topic)
                .with_name(f"rr-reply-init-{correlation_id}")
                .build()
            )
            await reply_init.create()
            await reply_init.close()

        reply_consumer = (
            self.new_consumer()
            .with_topic(reply_topic)
            .with_consumer_name(f"rr-consumer-{correlation_id}")
            .with_subscription(f"rr-sub-{correlation_id}")
            .with_subscription_type(SubType.EXCLUSIVE)
            .build()
        )
        await reply_consumer.subscribe()
        queue = await reply_consumer.receive()

        try:
            producer = (
                self.new_producer()
                .with_topic(request_topic)
                .with_name(f"rr-producer-{correlation_id}")
                .build()
            )
            await producer.create()
            await producer.send(payload, attrs)
            await producer.close()

            deadline = time.monotonic() + timeout
            while True:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise UnrecoverableError(
                        f"request_reply timed out after {timeout}s waiting for correlation_id {correlation_id}"
                    )
                try:
                    msg = await asyncio.wait_for(queue.get(), timeout=remaining)
                except asyncio.TimeoutError as exc:
                    raise UnrecoverableError(
                        f"request_reply timed out after {timeout}s waiting for correlation_id {correlation_id}"
                    ) from exc
                if matches_correlation_id(msg, correlation_id):
                    return msg
        finally:
            await reply_consumer.close()

    async def close(self) -> None:
        """Close all underlying pooled gRPC channels."""
        await self.connection_manager.close()

    async def __aenter__(self) -> DanubeClient:
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        await self.close()


class DanubeClientBuilder:
    """Builder for configuring and creating a DanubeClient."""

    def __init__(self) -> None:
        self._uri: str = ""
        self._options = ConnectionOptions()

    def service_url(self, url: str) -> DanubeClientBuilder:
        self._uri = url
        return self

    def with_tls(self, ca_cert_path: str) -> DanubeClientBuilder:
        with open(ca_cert_path, "rb") as f:
            ca_data = f.read()
        self._options.tls_credentials = grpc.ssl_channel_credentials(
            root_certificates=ca_data
        )
        self._options.use_tls = True
        return self

    def with_mtls(
        self, ca_cert_path: str, client_cert_path: str, client_key_path: str
    ) -> DanubeClientBuilder:
        with open(ca_cert_path, "rb") as f:
            ca_data = f.read()
        with open(client_cert_path, "rb") as f:
            cert_data = f.read()
        with open(client_key_path, "rb") as f:
            key_data = f.read()
        self._options.tls_credentials = grpc.ssl_channel_credentials(
            root_certificates=ca_data,
            private_key=key_data,
            certificate_chain=cert_data,
        )
        self._options.use_tls = True
        return self

    def with_token(self, token: str) -> DanubeClientBuilder:
        """Set the authentication token (JWT) for the client.

        Use ``danube auth token create`` to generate a token.
        Automatically enables TLS. If no TLS config has been set via
        ``with_tls()`` or ``with_mtls()``, a default TLS config using system
        root certificates is applied.

        For tokens that expire, consider :meth:`with_token_supplier` instead,
        which allows runtime token refresh.
        """
        self._options.token = token
        self._options.use_tls = True
        if self._options.tls_credentials is None:
            self._options.tls_credentials = grpc.ssl_channel_credentials()
        return self

    def with_token_supplier(
        self, supplier: Callable[[], str]
    ) -> DanubeClientBuilder:
        """Set a dynamic token supplier for the client.

        The supplier function is called on **every gRPC request** to obtain the
        current token, enabling runtime token refresh without restarting the
        client. Useful for:

        - File-based tokens updated by infrastructure (K8s projected volumes)
        - Environment-based tokens
        - Custom refresh logic

        Automatically enables TLS (same as ``with_token``).
        """
        self._options.token_supplier = supplier
        self._options.use_tls = True
        if self._options.tls_credentials is None:
            self._options.tls_credentials = grpc.ssl_channel_credentials()
        return self

    def with_internal_broker(self, broker_name: str) -> DanubeClientBuilder:
        """Set the internal broker identity sent via ``x-danube-internal-broker``."""
        self._options.internal_broker = broker_name
        return self

    async def build(self) -> DanubeClient:
        cnx_manager = ConnectionManager(self._options)
        auth_service = AuthService(cnx_manager)

        lookup_service = LookupService(cnx_manager, auth_service)
        health_check_service = HealthCheckService(cnx_manager, auth_service)

        return DanubeClient(
            uri=self._uri,
            connection_manager=cnx_manager,
            lookup_service=lookup_service,
            health_check_service=health_check_service,
            auth_service=auth_service,
        )
