"""Main CDC service entrypoint."""

from __future__ import annotations

import logging
import os
import signal
import sys
import time
from typing import Dict, List, Optional

from dotenv import load_dotenv
import pymysql

from cdc_processor import diff_snapshots
from kafka_producer import KafkaProducerWrapper


logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"))
logger = logging.getLogger("cdc")


class GracefulShutdown:
    def __init__(self) -> None:
        self._stop = False
        signal.signal(signal.SIGTERM, self._handle)
        signal.signal(signal.SIGINT, self._handle)

    def _handle(self, *_: object) -> None:
        self._stop = True

    @property
    def stop(self) -> bool:
        return self._stop


def _env(name: str, default: Optional[str] = None) -> str:
    value = os.getenv(name, default)
    if value is None:
        raise RuntimeError(f"Missing required environment variable: {name}")
    return value


def _connect_db(host: str, port: int, user: str, password: str, db_name: str) -> pymysql.Connection:
    return pymysql.connect(
        host=host,
        port=port,
        user=user,
        password=password,
        database=db_name,
        cursorclass=pymysql.cursors.DictCursor,
        autocommit=True,
    )


def _fetch_rows(conn: pymysql.Connection, table: str) -> List[Dict[str, object]]:
    with conn.cursor() as cursor:
        cursor.execute(f"SELECT * FROM `{table}`")
        return list(cursor.fetchall())


def main() -> int:
    load_dotenv()

    mysql_host = _env("CDC_DB_HOST")
    mysql_port = int(_env("CDC_DB_PORT", "3306"))
    mysql_user = _env("CDC_DB_USER")
    mysql_password = _env("CDC_DB_PASSWORD")
    mysql_db = _env("CDC_DB_NAME")
    mysql_table = _env("CDC_TABLE_NAME")
    primary_key = _env("CDC_PRIMARY_KEY", "id")
    poll_interval = float(_env("CDC_POLL_INTERVAL", "2.0"))

    kafka_bootstrap = _env("KAFKA_BOOTSTRAP_SERVERS")
    kafka_topic = _env("KAFKA_TOPIC", "cdc_events")
    kafka_client_id = _env("KAFKA_CLIENT_ID", "cdc-service")

    producer = KafkaProducerWrapper(
        bootstrap_servers=kafka_bootstrap,
        client_id=kafka_client_id,
        retries=int(_env("KAFKA_SEND_RETRIES", "5")),
        retry_backoff=float(_env("KAFKA_SEND_BACKOFF", "0.5")),
    )

    shutdown = GracefulShutdown()
    logger.info("CDC service started (polling %s.%s)", mysql_db, mysql_table)

    previous_rows: List[Dict[str, object]] = []
    conn: Optional[pymysql.Connection] = None

    try:
        while not shutdown.stop:
            try:
                if conn is None or not conn.open:
                    conn = _connect_db(mysql_host, mysql_port, mysql_user, mysql_password, mysql_db)

                current_rows = _fetch_rows(conn, mysql_table)
                events = diff_snapshots(previous_rows, current_rows, mysql_table, primary_key)
                for event in events:
                    producer.send(kafka_topic, event, key=str(event.get("event_id")))
                previous_rows = current_rows
            except Exception:
                logger.exception("Polling cycle failed")
                time.sleep(min(poll_interval * 2, 10.0))
            else:
                time.sleep(poll_interval)
    finally:
        logger.info("Shutting down")
        if conn is not None:
            conn.close()
        producer.flush()
        producer.close()

    return 0


if __name__ == "__main__":
    sys.exit(main())
