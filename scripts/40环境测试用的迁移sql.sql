
-- 先删除
drop table if exists data_sets.t_datasets_db_table_bak;

-- 后新增
CREATE TABLE data_sets.t_datasets_db_table_bak
(
    `bus_system` String,
    `db_name` String,
    `db_instance` String,
    `db_schema` String,
    `table_name` String,
    `db_ip` String,

    `id` Nullable(String) COMMENT '32字符UUID（无连字符），由应用层手动赋值，用于唯一标识和排序',

    `table_fingerprint` Nullable(String) COMMENT '表结构指纹：字段名排序后拼接的MD5（32位hex）',

    `logical_table_id` Nullable(String) COMMENT '逻辑表唯一标识（32字符UUID），聚类后由应用层手动赋值，未处理时为 NULL',

    `is_master_table` UInt8 DEFAULT 0 COMMENT '是否为主表（1=是，0=否），由聚类逻辑决定',

    `field_count` UInt32 DEFAULT 0 COMMENT '字段数量，用于元数据统计',

    `version` UInt64 DEFAULT 0 COMMENT '版本号，用于 ReplacingMergeTree 判断新旧，建议用时间戳或单调递增数'
)
ENGINE = ReplacingMergeTree(version)  -- ✅ 明确指定 version 字段
ORDER BY (bus_system,db_name, db_ip, table_name)  -- ✅ 建议用 (db_name, db_ip, table_name) 作为主键
SETTINGS 
    index_granularity = 8192,
    enable_mixed_granularity_parts = 1;


-- 最后插入数据
INSERT INTO data_sets.t_datasets_db_table_bak (
    bus_system,
    db_name,
    db_instance,
    db_schema,
    table_name,
    id,
    table_fingerprint,
    logical_table_id,
    is_master_table,
    field_count,
    db_ip,
    version 
)
SELECT
    bus_system,
    db_name,
    db_instance,
    db_schema,
    table_name,
	NULL,
    -- `table_fingerprint`字段根据业务定义，此处留空
    '',
    NULL, -- `logical_table_id`初始值为 NULL
    0,    -- `is_master_table`初始值为 0
    count(), -- ✅ 这里的 count() 会统计每个 GROUP BY 组合的记录数，也就是字段数
    ip AS db_ip,
    toUInt64(now64()) AS version -- 这里改为使用 now64()
    
FROM
    data_sets.t_datasets_db_metadata
GROUP BY
    bus_system,
    db_name,
    db_instance,
    db_schema,
    table_name,
    ip;


