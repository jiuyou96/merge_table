-- 先删除stating表
DROP  table if exists data_sets.t_datasets_db_table_staging;

-- 再创建staging表
CREATE TABLE IF NOT EXISTS data_sets.t_datasets_db_table_staging
(
    id String,
    table_fingerprint String,
    field_count UInt32 DEFAULT 0,  -- 这里是正确的写法，类型在前，DEFAULT 在后
    logical_table_id Nullable(String),
    is_master_table UInt8 DEFAULT 0,
    version UInt64,
    bus_system String,
    db_name String,
    db_instance String,
    db_schema String,
    db_ip String,
    table_name String
)
ENGINE = ReplacingMergeTree(version)
ORDER BY (table_fingerprint, id)
SETTINGS index_granularity = 8192;


-- 插入数据之前先合并数据分片并移除重复数据
OPTIMIZE TABLE data_sets.t_datasets_db_table_bak FINAL;


-- 最后从表bak导入数据到staging表
INSERT INTO data_sets.t_datasets_db_table_staging
SELECT 
    id,
    table_fingerprint,
    field_count,
    logical_table_id,
    is_master_table,
    version,
    bus_system,
    db_name,
    db_instance,
    db_schema,
    db_ip,
    table_name
FROM data_sets.t_datasets_db_table_bak
WHERE 
    table_fingerprint IS NOT NULL 
ORDER BY table_fingerprint, id;
