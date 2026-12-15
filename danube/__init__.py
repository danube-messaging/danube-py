"""Danube client for Python — async gRPC client for the Danube messaging platform."""

from danube.attributes import (
    ATTR_CHECKPOINT_B64,
    ATTR_COMPUTE_COST_UNITS,
    ATTR_CORRELATION_ID,
    ATTR_DEADLINE_MS,
    ATTR_PARENT_MSG_ID,
    ATTR_REPLY_TO,
    ATTR_ROOT_MSG_ID,
    get_checkpoint_b64,
    get_compute_cost_units,
    get_correlation_id,
    get_deadline_ms,
    get_parent_msg_id,
    get_reply_to,
    get_root_msg_id,
)
from danube.client import DanubeClient, DanubeClientBuilder
from danube.connection_manager import BrokerAddress
from danube.consumer import (
    Consumer,
    ConsumerBuilder,
    ConsumerOptions,
    InitialPosition,
    SubType,
)
from danube.dispatch_strategy import DispatchStrategy
from danube.errors import DanubeError, UnrecoverableError, LookupError, SchemaError
from danube.producer import Producer, ProducerBuilder, ProducerOptions
from danube.schema import CompatibilityMode, SchemaInfo, SchemaType, SubjectSummary
from danube.schema_registry_client import SchemaRegistryClient

__all__ = [
    "DanubeClient",
    "DanubeClientBuilder",
    "BrokerAddress",
    "Producer",
    "ProducerBuilder",
    "ProducerOptions",
    "Consumer",
    "ConsumerBuilder",
    "ConsumerOptions",
    "InitialPosition",
    "SubType",
    "DispatchStrategy",
    "SchemaRegistryClient",
    "SchemaInfo",
    "SchemaType",
    "CompatibilityMode",
    "SubjectSummary",
    "DanubeError",
    "UnrecoverableError",
    "LookupError",
    "SchemaError",
    "ATTR_CORRELATION_ID",
    "ATTR_REPLY_TO",
    "ATTR_PARENT_MSG_ID",
    "ATTR_ROOT_MSG_ID",
    "ATTR_DEADLINE_MS",
    "ATTR_COMPUTE_COST_UNITS",
    "ATTR_CHECKPOINT_B64",
    "get_correlation_id",
    "get_reply_to",
    "get_parent_msg_id",
    "get_root_msg_id",
    "get_deadline_ms",
    "get_compute_cost_units",
    "get_checkpoint_b64",
]
