# settings.py
"""
项目统一配置文件
"""

# ClickHouse 配置
CLICKHOUSE_HOST = "172.16.121.43"
CLICKHOUSE_PORT = 29005
CLICKHOUSE_USER = "default"
CLICKHOUSE_PASSWORD = "Tr_ds0304#DkgaL0"
CLICKHOUSE_DATABASE = "data_sets"
CLICKHOUSE_COMPRESSION = False  # 建议关闭，避免 clickhouse-cityhash 依赖
CLICKHOUSE_SETTINGS = {"max_execution_time": 300}


# 小批量处理配置
BATCH_SIZE = 1000

# 主表选举策略
ELECTION_STRATEGY = "max_field_count"  # 可选: max_row_count, latest_create_time 等

# 源表和元数据表
SOURCE_TABLE = "data_sets.t_datasets_db_table"
METADATA_TABLE = "data_sets.t_datasets_db_metadata"

# 推荐的查询字段顺序（与 TableRecord 初始化兼容）
TABLE_RECORD_FIELDS = [
    "bus_system", "db_name", "db_instance", "db_schema", "table_name",
    "id", "table_fingerprint", "logical_table_id", "is_master_table",
    "field_count"  # 按需添加
]

QUERY_TEMPLATE = """
SELECT {fields}
FROM data_sets.t_datasets_db_table
WHERE logical_table_id IS NULL 
AND table_fingerprint != ''
ORDER BY id 
LIMIT %(limit)s OFFSET %(offset)s
"""