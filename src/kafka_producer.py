"""Kafka producer wrapper with retry logic."""

from __future__ import annotations

import json
import logging
import time
from typing import Any, Dict, Optional

from kafka import KafkaProducer
from kafka.errors import KafkaError


logger = logging.getLogger(__name__)


class KafkaProducerWrapper:
    def __init__(
        self,
        bootstrap_servers: str,
        client_id: str,
        retries: int = 5,
        retry_backoff: float = 0.5,
    ) -> None:
        self._producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            client_id=client_id,
            value_serializer=lambda v: json.dumps(v, default=str).encode("utf-8"),
            key_serializer=lambda v: v.encode("utf-8") if v else None,
            acks="all",
            retries=0,
        )
        self._retries = retries
        self._retry_backoff = retry_backoff

    def send(self, topic: str, value: Dict[str, Any], key: Optional[str] = None) -> None:
        attempt = 0
        while True:
            try:
                future = self._producer.send(topic, key=key, value=value)
                future.get(timeout=10)
                return
            except KafkaError as exc:
                attempt += 1
                if attempt > self._retries:
                    logger.exception("Kafka send failed after retries")
                    raise
                sleep_for = self._retry_backoff * (2 ** (attempt - 1))
                logger.warning("Kafka send failed, retrying in %.2fs: %s", sleep_for, exc)
                time.sleep(sleep_for)

    def flush(self) -> None:
        self._producer.flush()

    def close(self) -> None:
        self._producer.close()
