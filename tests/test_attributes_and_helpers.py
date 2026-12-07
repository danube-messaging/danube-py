"""Unit tests for attributes, client helpers, auth, and builders."""

from __future__ import annotations

import pytest

from danube import (
    ATTR_CHECKPOINT_B64,
    ATTR_COMPUTE_COST_UNITS,
    ATTR_CORRELATION_ID,
    ATTR_DEADLINE_MS,
    ATTR_PARENT_MSG_ID,
    ATTR_REPLY_TO,
    ATTR_ROOT_MSG_ID,
    DanubeClientBuilder,
    DispatchStrategy,
    InitialPosition,
    get_checkpoint_b64,
    get_compute_cost_units,
    get_correlation_id,
    get_deadline_ms,
    get_parent_msg_id,
    get_reply_to,
    get_root_msg_id,
)
from danube.auth_service import AuthService, INTERNAL_BROKER_HEADER
from danube.client import build_request_reply_attributes, matches_correlation_id
from danube.connection_manager import ConnectionManager, ConnectionOptions
from danube.proto import DanubeApi_pb2


def test_attribute_getters_and_invalid_ints() -> None:
    msg = DanubeApi_pb2.StreamMessage(
        attributes={
            ATTR_CORRELATION_ID: "corr-1",
            ATTR_REPLY_TO: "/default/replies",
            ATTR_PARENT_MSG_ID: "parent-9",
            ATTR_ROOT_MSG_ID: "root-0",
            ATTR_DEADLINE_MS: "1700000000000",
            ATTR_COMPUTE_COST_UNITS: "250",
            ATTR_CHECKPOINT_B64: "c3RlcDE=",
        }
    )

    assert get_correlation_id(msg) == "corr-1"
    assert get_reply_to(msg) == "/default/replies"
    assert get_parent_msg_id(msg) == "parent-9"
    assert get_root_msg_id(msg) == "root-0"
    assert get_deadline_ms(msg) == 1700000000000
    assert get_compute_cost_units(msg) == 250
    assert get_checkpoint_b64(msg) == "c3RlcDE="

    bad = DanubeApi_pb2.StreamMessage(
        attributes={ATTR_DEADLINE_MS: "not-an-int", ATTR_COMPUTE_COST_UNITS: ""}
    )
    assert get_correlation_id(bad) is None
    assert get_deadline_ms(bad) is None
    assert get_compute_cost_units(bad) is None


def test_initial_position_and_request_reply_helpers() -> None:
    assert int(InitialPosition.LATEST) == DanubeApi_pb2.ConsumerRequest.Latest
    assert int(InitialPosition.EARLIEST) == DanubeApi_pb2.ConsumerRequest.Earliest

    attrs = build_request_reply_attributes({"trace": "t-1"}, "corr-123", "/default/replies")
    assert attrs["trace"] == "t-1"
    assert attrs[ATTR_CORRELATION_ID] == "corr-123"
    assert attrs[ATTR_REPLY_TO] == "/default/replies"

    msg = DanubeApi_pb2.StreamMessage(attributes=attrs)
    assert matches_correlation_id(msg, "corr-123")
    assert not matches_correlation_id(msg, "corr-other")


@pytest.mark.asyncio
async def test_auth_service_and_builders() -> None:
    opts = ConnectionOptions(token="jwt-abc", internal_broker="broker-1")
    cnx = ConnectionManager(opts)
    auth = AuthService(cnx)
    md = await auth.attach_token_if_needed("http://127.0.0.1:6650")
    assert md == [("authorization", "Bearer jwt-abc"), (INTERNAL_BROKER_HEADER, "broker-1")]

    client = await (
        DanubeClientBuilder()
        .service_url("http://127.0.0.1:6650")
        .with_internal_broker("broker-2")
        .build()
    )
    try:
        prod = (
            client.new_producer()
            .with_topic("/default/reliable_helper")
            .with_name("p-helper")
            .with_reliable_dispatch()
            .build()
        )
        assert prod._dispatch_strategy == DispatchStrategy.RELIABLE
        assert client.connection_manager.options.internal_broker == "broker-2"
    finally:
        await client.close()

