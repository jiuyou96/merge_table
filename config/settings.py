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




# ----------------------------
# PostgreSQL 配置
# ----------------------------
POSTGRES_HOST = '172.16.121.44'
POSTGRES_PORT = 5432
POSTGRES_USER = 'basicframe'
POSTGRES_PASSWORD = 'TrfIhKg#76'
POSTGRES_DATABASE = 'resource'