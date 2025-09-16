# tests/test_table_record.py
import sys
import os
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

from models.table_record import TableRecord

def test_table_record_creation():
    data = {
        "bus_system": "CRM",
        "db_name": "sales_db",
        "db_instance": "prod-ck-01",
        "db_schema": "public",
        "table_name": "orders",
        "id": "a" * 32,
        "table_fingerprint": "d41d8cd98f00b204e9800998ecf8427e",
        "logical_table_id": None,
        "is_master_table": 0,
        "field_count": 5
    }

    record = TableRecord(**data)
    assert record.full_table_name() == "prod-ck-01.public.orders"
    assert len(record.id) == 32
    assert record.is_master_table == 0

    print("✅ TableRecord 创建成功:", record.full_table_name())

if __name__ == "__main__":
    test_table_record_creation()