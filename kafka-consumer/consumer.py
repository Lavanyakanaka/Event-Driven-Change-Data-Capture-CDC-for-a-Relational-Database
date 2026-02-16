"""Simple Kafka consumer for CDC events."""

from __future__ import annotations

import json
import os

from dotenv import load_dotenv
from kafka import KafkaConsumer


def main() -> None:
    load_dotenv()
    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
    topic = os.getenv("KAFKA_TOPIC", "cdc_events")
    group_id = os.getenv("KAFKA_CONSUMER_GROUP", "cdc-consumer")

    consumer = KafkaConsumer(
        topic,
        bootstrap_servers=bootstrap,
        group_id=group_id,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    )

    print(f"Listening on {topic}...")
    for msg in consumer:
        print(json.dumps(msg.value, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
