"""Integration test for SchemaRegistryClient.list_subjects()."""

from __future__ import annotations

import time

import pytest

from danube import DanubeClient, SchemaType


@pytest.mark.asyncio
async def test_list_subjects_includes_registered_subject(client: DanubeClient):
    subject = f"it-list-subjects-py-{int(time.time() * 1000)}"
    schema_def = b'{"type":"object","properties":{"id":{"type":"string"}}}'

    schema_client = client.schema()
    schema_id = await (
        schema_client.register_schema(subject)
        .with_type(SchemaType.JSON_SCHEMA)
        .with_schema_data(schema_def)
        .with_tags(["python", "v1"])
        .execute()
    )

    subjects = await schema_client.list_subjects()
    match = next((s for s in subjects if s.subject == subject), None)

    assert match is not None, "registered subject not returned by list_subjects()"
    assert match.schema_type == "json_schema"
    assert match.latest_version >= 1
    assert match.schema_id == schema_id
    assert "python" in match.tags

