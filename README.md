# Event-Driven Change Data Capture (CDC) for a Relational Database

This project implements a lightweight CDC service that polls a MySQL table, detects inserts/updates/deletes, and publishes structured events to Apache Kafka.

## Architecture
- MySQL (source table)
- Python CDC service (polling + diff)
- Kafka topic for change events
- Simple Kafka consumer for inspection

## Project structure
```
cdc-pipeline/
├── src/
│   ├── main.py
│   ├── cdc_processor.py
│   ├── kafka_producer.py
│   └── requirements.txt
├── docker-compose.yml
├── Dockerfile
├── .env.example
├── mysql/
│   └── init.sql
├── kafka-consumer/
│   ├── consumer.py
│   ├── requirements.txt
│   └── Dockerfile
├── tests/
│   └── test_cdc_processor.py
└── README.md
```

## Setup and run
1. (Optional) Copy the environment file and adjust values if needed:
   - `.env.example`
2. Start the stack:
   - `docker compose up --build`
3. Watch consumer logs:
   - `docker compose logs -f kafka-consumer`

MySQL is exposed on host port 3307 (container uses 3306). If you need 3306 locally, stop other MySQL instances or update the mapping.

If you want to run the consumer locally (outside Docker), set:
- `KAFKA_BOOTSTRAP_SERVERS=localhost:9092`

## Simulate changes and verify events
Use any MySQL client to connect and modify rows in `cdc_db.products`. Example:
```sql
INSERT INTO products (name, description, price, stock)
VALUES ('Monitor','27 inch display',199.99,25);

UPDATE products SET price = 179.99 WHERE name = 'Monitor';

DELETE FROM products WHERE name = 'Monitor';
```

Then check the consumer output:
```
docker compose logs -f kafka-consumer
```

## Event schema
Each Kafka message uses a versioned schema:
```json
{
  "event_id": "uuid-v4-string",
  "timestamp": "2023-10-27T10:30:00Z",
  "schema_version": "1.0",
  "table_name": "products",
  "operation_type": "INSERT",
  "primary_keys": {"id": 123},
  "payload": {
    "old_data": null,
    "new_data": {"id": 123, "name": "Laptop", "price": 1200.00}
  }
}
```

## Error handling and retries
- Database polling errors are logged, and the service retries with a backoff before the next cycle.
- Kafka publishing uses retry with exponential backoff in the producer wrapper.

## Running tests
- `python -m pytest -q`

## Demo artifacts
Add screenshots or a short video to this section that shows:
- MySQL insert/update/delete
- Kafka consumer output reflecting the changes

## Notes
- Polling with snapshot diffing is simple and reliable for small tables. For large tables, consider indexing `last_updated`, using an audit table, or true binlog CDC.
