# tests/test_connection.py
import sys
import os
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

from clients.clickhouse_client import ClickHouseClient

def test_clickhouse_connection():
    # ck = ClickHouseClient(
    #     host="localhost",
    #     port=8123,
    #     user="default",
    #     password="",
    #     database="data_sets",
    #     timeout=300
    # )
    ck = ClickHouseClient()
    try:
        print(ck.query("DESCRIBE t_datasets_db_table_bak"))
        result = ck.query("SELECT count(*) as cnt FROM t_datasets_db_table LIMIT 1")
        print("✅ 连接正常，表行数:", result[0]['cnt'])
    except Exception as e:
        print("❌ 连接失败:", str(e))
    finally:
        ck.close()

if __name__ == "__main__":
    test_clickhouse_connection()