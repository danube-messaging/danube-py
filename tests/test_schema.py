"""Unit tests for schema types and registration rules (no broker)."""

from __future__ import annotations

import pytest

from danube import CompatibilityMode, SchemaError, SchemaType
from danube.schema_registry_client import SchemaRegistrationBuilder


def test_schema_types_parse_exact_lowercase_names():
    assert SchemaType.parse("json_schema") is SchemaType.JSON_SCHEMA
    assert SchemaType.parse("avro") is SchemaType.AVRO
    for old in ("protobuf", "JSON_SCHEMA", "jsonschema", "Avro"):
        with pytest.raises(ValueError):
            SchemaType.parse(old)


def test_only_json_schema_and_avro_carry_a_definition():
    assert [t for t in SchemaType if t.has_definition()] == [SchemaType.AVRO, SchemaType.JSON_SCHEMA]


def test_compatibility_modes_parse_exact_lowercase_names():
    assert CompatibilityMode.parse("backward") is CompatibilityMode.BACKWARD
    with pytest.raises(ValueError):
        CompatibilityMode.parse("BACKWARD")


def test_schema_error_is_also_a_value_error():
    assert issubclass(SchemaError, ValueError)


@pytest.mark.asyncio
async def test_registration_rejects_missing_or_unexpected_data():
    # Fails before any RPC, so no client is needed.
    with pytest.raises(ValueError, match="needs schema data"):
        await SchemaRegistrationBuilder(None, "s").with_type(SchemaType.AVRO).execute()
    with pytest.raises(ValueError, match="takes no schema data"):
        await (
            SchemaRegistrationBuilder(None, "s")
            .with_type(SchemaType.STRING)
            .with_schema_data(b"x")
            .execute()
        )
