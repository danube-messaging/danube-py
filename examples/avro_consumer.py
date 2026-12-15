"""Avro schema consumer example.

Consumes messages produced with an Avro schema and decodes the raw Avro datums
with the exact schema version each message was written with.
Pair with avro_producer.py.

Requires: pip install fastavro
"""

import asyncio
import io
import json

try:
    import fastavro
except ImportError:
    raise SystemExit("This example requires fastavro: pip install fastavro")

from danube import DanubeClientBuilder, SubType


async def main():
    client = await (
        DanubeClientBuilder()
        .service_url("http://127.0.0.1:6650")
        .build()
    )

    topic = "/default/user_events"
    consumer_name = "user_events_consumer"
    subscription_name = "user_events_subscription"

    consumer = (
        client.new_consumer()
        .with_topic(topic)
        .with_consumer_name(consumer_name)
        .with_subscription(subscription_name)
        .with_subscription_type(SubType.EXCLUSIVE)
        .build()
    )

    # Subscribe to the topic
    await consumer.subscribe()
    print(f"Consumer {consumer_name} subscribed to {topic}")

    # Start receiving messages
    queue = await consumer.receive()

    print("Listening for user events (Avro schema)...\n")

    # Writer schemas by (schema_id, version): each message names the exact version
    # it was written with.
    schema_client = client.schema()
    schemas: dict[tuple[int, int], dict] = {}

    try:
        while True:
            message = await queue.get()
            if not (message.HasField("schema_id") and message.HasField("schema_version")):
                print(f"Message {message.msg_id} carries no schema id")
                continue
            key = (message.schema_id, message.schema_version)
            if key not in schemas:
                info = await schema_client.get_schema_version(*key)
                schemas[key] = fastavro.parse_schema(json.loads(info.schema_definition_as_string()))

            try:
                event = fastavro.schemaless_reader(io.BytesIO(message.payload), schemas[key])
                print(f"Received User Event (schema {key[0]} v{key[1]}):")
                print(f"   User ID: {event['user_id']}")
                print(f"   Action: {event['action']}")
                print(f"   Timestamp: {event['timestamp']}")
                if event.get("metadata"):
                    print(f"   Metadata: {event['metadata']}")
                print(f"   Message ID: {message.msg_id}")
                print()

                await consumer.ack(message)
            except Exception as e:
                print(f"Failed to decode message: {e}")
    except asyncio.CancelledError:
        pass
    finally:
        await consumer.close()
        print("Consumer closed")


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\nInterrupted")
