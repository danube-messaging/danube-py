"""Standard ``x-danube-*`` message attribute constants and helpers."""

from __future__ import annotations

from typing import Optional

from danube.proto import DanubeApi_pb2

ATTR_CORRELATION_ID = "x-danube-correlation-id"
ATTR_REPLY_TO = "x-danube-reply-to"
ATTR_PARENT_MSG_ID = "x-danube-parent-msg-id"
ATTR_ROOT_MSG_ID = "x-danube-root-msg-id"
ATTR_DEADLINE_MS = "x-danube-deadline-ms"
ATTR_COMPUTE_COST_UNITS = "x-danube-compute-cost-units"
ATTR_CHECKPOINT_B64 = "x-danube-checkpoint-b64"


def get_correlation_id(message: DanubeApi_pb2.StreamMessage) -> Optional[str]:
    return message.attributes.get(ATTR_CORRELATION_ID)


def get_reply_to(message: DanubeApi_pb2.StreamMessage) -> Optional[str]:
    return message.attributes.get(ATTR_REPLY_TO)


def get_parent_msg_id(message: DanubeApi_pb2.StreamMessage) -> Optional[str]:
    return message.attributes.get(ATTR_PARENT_MSG_ID)


def get_root_msg_id(message: DanubeApi_pb2.StreamMessage) -> Optional[str]:
    return message.attributes.get(ATTR_ROOT_MSG_ID)


def get_deadline_ms(message: DanubeApi_pb2.StreamMessage) -> Optional[int]:
    return _parse_int_attr(message, ATTR_DEADLINE_MS)


def get_compute_cost_units(message: DanubeApi_pb2.StreamMessage) -> Optional[int]:
    return _parse_int_attr(message, ATTR_COMPUTE_COST_UNITS)


def get_checkpoint_b64(message: DanubeApi_pb2.StreamMessage) -> Optional[str]:
    return message.attributes.get(ATTR_CHECKPOINT_B64)


def _parse_int_attr(message: DanubeApi_pb2.StreamMessage, key: str) -> Optional[int]:
    raw = message.attributes.get(key)
    if not raw:
        return None
    try:
        return int(raw)
    except ValueError:
        return None

