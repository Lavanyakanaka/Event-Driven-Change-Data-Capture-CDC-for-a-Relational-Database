"""CDC event transformation utilities for polling snapshots."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Dict, Iterable, List
from uuid import uuid4


OP_INSERT = "INSERT"
OP_UPDATE = "UPDATE"
OP_DELETE = "DELETE"


@dataclass(frozen=True)
class ChangeEvent:
    event_id: str
    timestamp: str
    table_name: str
    operation_type: str
    primary_keys: Dict[str, Any]
    payload: Dict[str, Any]
    schema_version: str = "1.0"


def _utc_now_iso() -> str:
    return datetime.now(tz=timezone.utc).isoformat().replace("+00:00", "Z")


def _row_key(row: Dict[str, Any], primary_key: str) -> Any:
    if primary_key not in row:
        raise KeyError(f"Primary key '{primary_key}' not found in row")
    return row[primary_key]


def _build_event(
    table_name: str,
    operation_type: str,
    primary_key: str,
    old_data: Dict[str, Any] | None,
    new_data: Dict[str, Any] | None,
) -> Dict[str, Any]:
    pk_value = None
    if new_data is not None:
        pk_value = new_data.get(primary_key)
    elif old_data is not None:
        pk_value = old_data.get(primary_key)

    return ChangeEvent(
        event_id=str(uuid4()),
        timestamp=_utc_now_iso(),
        table_name=table_name,
        operation_type=operation_type,
        primary_keys={primary_key: pk_value},
        payload={
            "old_data": old_data,
            "new_data": new_data,
        },
    ).__dict__


def diff_snapshots(
    previous_rows: Iterable[Dict[str, Any]],
    current_rows: Iterable[Dict[str, Any]],
    table_name: str,
    primary_key: str,
) -> List[Dict[str, Any]]:
    """Compute insert/update/delete events between two snapshots."""
    previous_map = { _row_key(row, primary_key): row for row in previous_rows }
    current_map = { _row_key(row, primary_key): row for row in current_rows }

    events: List[Dict[str, Any]] = []

    for key, row in current_map.items():
        if key not in previous_map:
            events.append(_build_event(table_name, OP_INSERT, primary_key, None, row))
            continue
        if row != previous_map[key]:
            events.append(_build_event(table_name, OP_UPDATE, primary_key, previous_map[key], row))

    for key, row in previous_map.items():
        if key not in current_map:
            events.append(_build_event(table_name, OP_DELETE, primary_key, row, None))

    return events
