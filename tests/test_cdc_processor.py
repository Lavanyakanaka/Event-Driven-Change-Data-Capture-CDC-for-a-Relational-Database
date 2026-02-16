from cdc_processor import diff_snapshots


def test_diff_insert():
    previous = []
    current = [{"id": 1, "name": "Laptop", "price": 1200.00}]

    events = diff_snapshots(previous, current, "products", "id")

    assert len(events) == 1
    assert events[0]["operation_type"] == "INSERT"
    assert events[0]["payload"]["new_data"]["id"] == 1


def test_diff_update():
    previous = [{"id": 1, "name": "Laptop", "price": 1200.00}]
    current = [{"id": 1, "name": "Laptop", "price": 1100.00}]

    events = diff_snapshots(previous, current, "products", "id")

    assert len(events) == 1
    assert events[0]["operation_type"] == "UPDATE"
    assert events[0]["payload"]["old_data"]["price"] == 1200.00
    assert events[0]["payload"]["new_data"]["price"] == 1100.00


def test_diff_delete():
    previous = [{"id": 1, "name": "Laptop", "price": 1200.00}]
    current = []

    events = diff_snapshots(previous, current, "products", "id")

    assert len(events) == 1
    assert events[0]["operation_type"] == "DELETE"
    assert events[0]["payload"]["old_data"]["id"] == 1
