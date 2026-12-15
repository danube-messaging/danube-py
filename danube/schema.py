from __future__ import annotations

from dataclasses import dataclass
from enum import Enum


class CompatibilityMode(Enum):
    NONE = "none"
    BACKWARD = "backward"
    FORWARD = "forward"
    FULL = "full"

    def as_string(self) -> str:
        return self.value

    @staticmethod
    def parse(value: str) -> CompatibilityMode:
        """Parse a lowercase mode name, as the broker sends it."""
        try:
            return CompatibilityMode(value)
        except ValueError:
            raise ValueError(
                f"unknown compatibility mode '{value}'; use none, backward, forward or full"
            ) from None


class SchemaType(Enum):
    BYTES = "bytes"
    STRING = "string"
    # A number as UTF-8 decimal text, e.g. "21.5" or "-3" (no whitespace, NaN or infinity).
    NUMBER = "number"
    AVRO = "avro"
    JSON_SCHEMA = "json_schema"

    def as_string(self) -> str:
        return self.value

    def has_definition(self) -> bool:
        """True for types that carry a schema definition (the others take none)."""
        return self in (SchemaType.AVRO, SchemaType.JSON_SCHEMA)

    @staticmethod
    def parse(value: str) -> SchemaType:
        """Parse a lowercase type name, as the broker sends it."""
        try:
            return SchemaType(value)
        except ValueError:
            raise ValueError(
                f"unsupported schema type '{value}'; use json_schema, avro, string, number, or bytes"
            ) from None


@dataclass
class SchemaInfo:
    """A schema version. ``schema_definition`` holds the schema exactly as registered
    (JSON Schema or Avro JSON); it is empty for string, number and bytes."""

    schema_id: int
    subject: str
    version: int
    schema_type: str
    schema_definition: bytes
    fingerprint: str

    def schema_definition_as_string(self) -> str:
        return self.schema_definition.decode("utf-8")


@dataclass
class SubjectSummary:
    subject: str
    schema_type: str
    latest_version: int
    compatibility_mode: str
    schema_id: int
    tags: list[str]
