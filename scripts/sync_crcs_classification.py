# scripts/sync_crcs_classification.py
"""
高效同步字段分类分级信息（亿级字段规模）
策略：读取 PG 分类数据 → 批量反查 metadata 原始记录 → 合并新字段 → 高效 INSERT 覆盖（利用 ReplacingMergeTree）

🔥 核心特性：
1. ✅ 支持按 bus_system 列表批量处理（从文件或参数传入）
2. ✅ 安全参数化查询，防止 SQL 注入
3. ✅ 使用 (bus_system, db_name, ip, table_name, field_name) 作为主键匹配，确保唯一性（field_id 不一致）
4. ✅ 列式批量插入，高性能写入
5. ✅ 自动添加 crcs_* 字段（若不存在）
6. ✅ 日志分级输出（文件 + 控制台），带耗时统计
"""

import sys
import os
import logging
from typing import List, Dict, Tuple, Any
from datetime import datetime

# 添加项目路径
sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))

from clients.clickhouse_client import ClickHouseClient
from clients.postgres_client import PostgresClient  # 假设你有封装好的 PG 客户端

# -------------------------------
# 配置与日志（支持文件 + 控制台）
# -------------------------------

logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)

if not logger.handlers:
    formatter = logging.Formatter(
        fmt='%(asctime)s | %(levelname)-8s | %(name)s | %(message)s',
        datefmt='%Y-%m-%d %H:%M:%S'
    )

    log_dir = "logs"
    os.makedirs(log_dir, exist_ok=True)
    date_str = datetime.now().strftime("%Y%m%d")
    log_file = f"{log_dir}/sync_crcs_classification_{date_str}.log"

    file_handler = logging.FileHandler(log_file, encoding='utf-8', mode='a')
    file_handler.setLevel(logging.INFO)
    file_handler.setFormatter(formatter)

    console_handler = logging.StreamHandler()
    console_handler.setLevel(logging.INFO)
    console_handler.setFormatter(formatter)

    logger.addHandler(file_handler)
    logger.addHandler(console_handler)

# -------------------------------
# 表名与 SQL 配置
# -------------------------------

METADATA_TABLE = "data_sets.t_datasets_db_metadata"

# 从 PG 查询字段分类分级（根据实际表结构调整）
FETCH_CLASSIFICATION_SQL = """
select 
t1.field_name,t3."table_name"
,REPLACE(t4.db_name, 'SG_', '') AS bus_system
,split_part(t4.schema, '_', 1) AS db_ip
,substring(t4.schema from position('_' in t4.schema) + 1) AS db_name
,string_agg(distinct t6.name, ',') as crcs_data_classify
,string_agg(distinct t7.name, ',') as crcs_data_type
,string_agg(distinct t8.name, ',') as crcs_data_level
from t_db_sensitive_found_table_field_info t1
join t_db_field_r_repository t2 on t1.id = t2.field_info_id
join t_db_sensitive_found_table_info t3 on t3.id = t1.table_id
join t_db_sensitive_found_schema_info t4 on t4.id = t3.schema_id
join t_res_resource t5 on t5.id = t1.resid and t5.status != 'del'
left join t_data_classify_all t6 on t2.classify_id = t6.id
left join t_data_type t7 on t2.data_type_id = t7.id
left join t_data_level_all t8 on t2.level_id = t8.id
WHERE t4.db_name = %(bus_system)s
group by 
t1.field_name,t3."table_name"
,split_part(t4.schema, '_', 1)
,substring(t4.schema from position('_' in t4.schema) + 1)
,REPLACE(t4.db_name, 'SG_', '')
"""

# 批量查询 metadata 原始记录（使用五元组作为唯一键）
FETCH_METADATA_BY_FIELDS_SQL = f"""
SELECT *
FROM {METADATA_TABLE}
WHERE (bus_system, db_name, ip, table_name, field_name) IN %(filters_tuple)s
"""

# 插入语句（列式）
INSERT_SQL = f"""
INSERT INTO {METADATA_TABLE} (
    field_id,
    department,
    bus_system,
    db_name,
    ip,
    db_instance,
    db_schema,
    table_name,
    table_type,
    table_commit,
    field_name,
    field_commit,
    field_type,
    check,
    data_type,
    classify,
    level,
    tag,
    has_sample,
    quality,
    checked,
    checked_data_type,
    checked_data_type_id,
    checked_data_type_code,
    checked_classify,
    checked_classify_id,
    checked_classify_code,
    checked_level,
    checked_level_id,
    checked_level_code,
    checked_time,
    confirmed,
    confirmed_data_type,
    confirmed_data_type_id,
    confirmed_data_type_code,
    confirmed_classify,
    confirmed_classify_id,
    confirmed_classify_code,
    confirmed_level,
    confirmed_level_id,
    confirmed_level_code,
    confirmed_time,
    access_time,
    end_time,
    update_time,
    confirmed_msg,
    crcs_data_type,
    crcs_data_classify,
    crcs_data_level
) VALUES
""".strip()

# 新增字段 DDL（如果不存在）
ADD_COLUMNS_SQL = f"""
ALTER TABLE {METADATA_TABLE}
ADD COLUMN IF NOT EXISTS crcs_data_type String DEFAULT '',
ADD COLUMN IF NOT EXISTS crcs_data_classify String DEFAULT '',
ADD COLUMN IF NOT EXISTS crcs_data_level String DEFAULT ''
"""

# -------------------------------
# 工具函数
# -------------------------------

def read_bus_systems() -> List[str]:
    """读取当前目录下的 systems.txt 文件中的业务系统列表"""
    file_path = os.path.join(os.path.dirname(__file__), "systems.txt")
    if not os.path.exists(file_path):
        raise FileNotFoundError(f"配置文件 {file_path} 不存在，请确保在脚本同级目录下创建 systems.txt 并填写业务系统名称。")
    with open(file_path, 'r', encoding='utf-8') as f:
        systems = [line.strip() for line in f if line.strip() and not line.startswith("#")]
    logger.info(f"✅ 读取到 {len(systems)} 个业务系统: {systems}")
    return systems


# -------------------------------
# 核心流程函数
# -------------------------------

def ensure_crcs_columns(ck: ClickHouseClient):
    """确保 crcs 扩展字段存在"""
    start = datetime.now()
    try:
        ck.client.execute(ADD_COLUMNS_SQL)
        duration = (datetime.now() - start).total_seconds()
        logger.info(f"✅ 确保 crcs 字段存在（耗时: {duration:.2f}s）")
    except Exception as e:
        if "UNKNOWN_COLUMN" in str(e) or "NOT_SUPPORTED" in str(e):
            logger.error(f"❌ 添加字段失败: {e}")
            raise
        else:
            logger.warning(f"⚠️ 添加字段时跳过已存在错误: {e}")


def fetch_crcs_data_from_pg(pg: PostgresClient, bus_system: str) -> List[Dict]:
    """从 PG 获取指定业务系统的分类分级数据"""
    start = datetime.now()
    logger.info(f"🔍 从 PG 查询业务系统 '{bus_system}' 的分类分级数据...")

    try:
        bus_system_prefix = "SG_"
        # bus_system = bus_system_prefix + bus_system
        rows = pg.query(FETCH_CLASSIFICATION_SQL, parameters={"bus_system": bus_system})
        logger.info(f"✅ PG 查询完成，获取 {len(rows)} 条字段记录，耗时: {(datetime.now() - start).total_seconds():.2f}s")
        return rows
    except Exception as e:
        logger.error(f"❌ PG 查询失败: {e}")
        raise



def fetch_original_metadata(ck: ClickHouseClient, records: List[Dict], bus_system: str) -> Dict[Tuple, Dict]:
    """
    批量查询原始 metadata，使用五元组作为唯一键，并支持大批次分页查询
    """
    if not records:
        return {}

    start = datetime.now()
    logger.info(f"🔍 开始批量查询 CK 原始 metadata，共 {len(records)} 条记录，使用 (bus_system, db_name, ip, table_name, field_name) 作为唯一键")

    # 构建去重的五元组集合
    filters_set = {
        (r["bus_system"], r["db_name"], r["db_ip"], r["table_name"], r["field_name"])
        for r in records
    }
    filters = list(filters_set)
    logger.info(f"✅ 去重后共 {len(filters)} 个唯一字段")

    result = {}
    batch_size = 2000  # 每批 2000 个元组（可调优）
    total_batches = (len(filters) + batch_size - 1) // batch_size

    logger.info(f"🔄 分 {total_batches} 批查询，每批最多 {batch_size} 条")

    try:
        for i in range(0, len(filters), batch_size):
            batch = filters[i:i + batch_size]
            logger.debug(f"🔍 查询第 {i//batch_size + 1}/{total_batches} 批，{len(batch)} 条")

            # 使用参数化查询
            rows = ck.query(FETCH_METADATA_BY_FIELDS_SQL, parameters={"filters_tuple": tuple(batch)})

            for row in rows:
                key = (row["bus_system"], row["db_name"], row["ip"], row["table_name"], row["field_name"])
                result[key] = row

        duration = (datetime.now() - start).total_seconds()
        logger.info(f"✅ 批量查询完成，命中 {len(result)} 条，总耗时: {duration:.2f}s，平均 {len(result)/duration:.0f} 条/秒")
        return result

    except Exception as e:
        logger.error(f"❌ 批量查询 metadata 失败: {e}")
        raise

def merge_and_prepare_updates(
    crcs_records: List[Dict],
    original_map: Dict[Tuple, Dict]
) -> List[Dict]:
    """合并 PG 新数据与原始 metadata，生成待插入记录"""
    start = datetime.now()
    logger.info("🔄 开始合并新分类数据与原始字段元数据...")

    updates = []
    missed_count = 0
    now_dt = datetime.now()  # ← 使用 datetime 而不是字符串

    for rec in crcs_records:
        # 使用五元组作为唯一键
        key = (rec["bus_system"], rec["db_name"], rec["db_ip"], rec["table_name"], rec["field_name"])
        orig = original_map.get(key, {})
        if not orig:
            missed_count += 1
            continue

        # 构造完整记录（优先使用原始值，新字段覆盖）
        merged = {
            "field_id": orig["field_id"],
            "department": orig.get("department", ""),
            "bus_system": orig["bus_system"],
            "db_name": orig["db_name"],
            "ip": orig["ip"],
            "db_instance": orig.get("db_instance", ""),
            "db_schema": orig.get("db_schema", ""),
            "table_name": rec["table_name"],
            "table_type": orig.get("table_type", ""),
            "table_commit": orig.get("table_commit", ""),
            "field_name": rec["field_name"],
            "field_commit": orig.get("field_commit", ""),
            "field_type": orig.get("field_type", ""),
            "check": orig.get("check", ""),
            "data_type": orig.get("data_type", ""),
            "classify": orig.get("classify", ""),
            "level": orig.get("level", ""),
            "tag": orig.get("tag", ""),
            "has_sample": orig.get("has_sample", 0),
            "quality": orig.get("quality", 0),
            "checked": orig.get("checked", 0),
            "checked_data_type": orig.get("checked_data_type", ""),
            "checked_data_type_id": orig.get("checked_data_type_id", ""),
            "checked_data_type_code": orig.get("checked_data_type_code", ""),
            "checked_classify": orig.get("checked_classify", ""),
            "checked_classify_id": orig.get("checked_classify_id", ""),
            "checked_classify_code": orig.get("checked_classify_code", ""),
            "checked_level": orig.get("checked_level", ""),
            "checked_level_id": orig.get("checked_level_id", ""),
            "checked_level_code": orig.get("checked_level_code", ""),
            "checked_time": orig.get("checked_time"),
            "confirmed": orig.get("confirmed", 0),
            "confirmed_data_type": orig.get("confirmed_data_type", ""),
            "confirmed_data_type_id": orig.get("confirmed_data_type_id", ""),
            "confirmed_data_type_code": orig.get("confirmed_data_type_code", ""),
            "confirmed_classify": orig.get("confirmed_classify", ""),
            "confirmed_classify_id": orig.get("confirmed_classify_id", ""),
            "confirmed_classify_code": orig.get("confirmed_classify_code", ""),
            "confirmed_level": orig.get("confirmed_level", ""),
            "confirmed_level_id": orig.get("confirmed_level_id", ""),
            "confirmed_level_code": orig.get("confirmed_level_code", ""),
            "confirmed_time": orig.get("confirmed_time"),
            "access_time": orig.get("access_time"),
            "end_time": orig.get("end_time", "2100-12-31 00:00:00"),
            "update_time": now_dt,
            "confirmed_msg": orig.get("confirmed_msg", ""),
            # 新字段覆盖
            "crcs_data_type": rec["crcs_data_type"] or "",
            "crcs_data_classify": rec["crcs_data_classify"] or "",
            "crcs_data_level": rec["crcs_data_level"] or ""
        }

         # ✅ 强制类型转换：确保所有 DateTime 字段是 datetime 类型
        for time_field in ["checked_time", "confirmed_time", "access_time", "end_time", "update_time"]:
            val = merged[time_field]
            if isinstance(val, str):
                try:
                    # 尝试解析常见格式
                    merged[time_field] = datetime.strptime(val, "%Y-%m-%d %H:%M:%S")
                except:
                    merged[time_field] = now_dt
            elif val is None:
                merged[time_field] = now_dt

        updates.append(merged)


    logger.info(f"✅ 合并完成，共 {len(updates)} 条，未命中原始记录: {missed_count}，耗时: {(datetime.now() - start).total_seconds():.2f}s")
    return updates


def batch_insert_updates(ck: ClickHouseClient, updates: List[Dict]):
    """列式批量插入更新"""
    if not updates:
        logger.info("🟡 无更新数据，跳过写入。")
        return

    start = datetime.now()
    logger.info(f"📥 正在批量插入 {len(updates)} 条更新记录...")

    # 按 INSERT_SQL 中字段顺序准备列式数据
    field_order = [
        "field_id", "department", "bus_system", "db_name", "ip", "db_instance", "db_schema",
        "table_name", "table_type", "table_commit", "field_name", "field_commit", "field_type",
        "check", "data_type", "classify", "level", "tag", "has_sample", "quality", "checked",
        "checked_data_type", "checked_data_type_id", "checked_data_type_code",
        "checked_classify", "checked_classify_id", "checked_classify_code",
        "checked_level", "checked_level_id", "checked_level_code", "checked_time",
        "confirmed", "confirmed_data_type", "confirmed_data_type_id", "confirmed_data_type_code",
        "confirmed_classify", "confirmed_classify_id", "confirmed_classify_code",
        "confirmed_level", "confirmed_level_id", "confirmed_level_code", "confirmed_time",
        "access_time", "end_time", "update_time", "confirmed_msg",
        "crcs_data_type", "crcs_data_classify", "crcs_data_level"
    ]

    columns_data = [[] for _ in range(len(field_order))]

    for item in updates:
        for i, field in enumerate(field_order):
            columns_data[i].append(item[field])

    CHUNK_SIZE = 10000
    total_written = 0

    try:
        for i in range(0, len(updates), CHUNK_SIZE):
            chunk = [col[i:i+CHUNK_SIZE] for col in columns_data]
            ck.client.execute(INSERT_SQL, chunk, columnar=True, types_check=False)
            total_written += len(chunk[0])
        duration = (datetime.now() - start).total_seconds()
        logger.info(f"✅ 批量插入成功，{total_written} 条，耗时: {duration:.2f}s ({total_written/duration:.0f} 条/秒)")
    except Exception as e:
        logger.error(f"❌ 批量插入失败（已写入 {total_written}）: {e}", exc_info=True)
        raise


# -------------------------------
# 新增：触发表合并
# -------------------------------

def optimize_table(ck: ClickHouseClient, table_name: str):
    """强制触发表合并，确保 ReplacingMergeTree 生效"""
    start = datetime.now()
    logger.info(f"🔧 开始优化表 {table_name}（OPTIMIZE TABLE ... FINAL）...")

    try:
        ck.client.execute(f"OPTIMIZE TABLE {table_name} FINAL")
        duration = (datetime.now() - start).total_seconds()
        logger.info(f"✅ 表 {table_name} 优化完成，耗时: {duration:.2f}s")
    except Exception as e:
        logger.warning(f"⚠️ 表优化失败 [{table_name}]: {e}")
        # 注意：生产大表上 OPTIMIZE FINAL 可能超时或被限制，所以用 warning 而非 error


# -------------------------------
# 主函数
# -------------------------------

def main(bus_systems: List[str]):
    ck = ClickHouseClient()
    pg = PostgresClient()  # 假设已封装 connect/query 方法

    # 确保字段存在
    ensure_crcs_columns(ck)

    processed_total = 0

    for bs in bus_systems:
        logger.info("================================")
        logger.info(f"🚀 开始同步业务系统: {bs}")

        try:
            # Step 1: 从 PG 读取分类分级
            crcs_data = fetch_crcs_data_from_pg(pg, bs)
            if not crcs_data:
                logger.warning(f"🟡 业务系统 {bs} 在 PG 中无数据，跳过")
                continue

            # Step 2: 批量查询原始 metadata（补全字段）
            original_map = fetch_original_metadata(ck, crcs_data, bs)
            if not original_map:
                logger.warning(f"🟡 业务系统 {bs} 在 CK 中无数据，跳过")
                continue

            # Step 3: 合并生成新记录
            updates = merge_and_prepare_updates(crcs_data, original_map)
            
            # Step 4: 批量插入（覆盖旧版本）
            batch_insert_updates(ck, updates)

            processed_total += len(updates)
            logger.info(f"✅ 业务系统 '{bs}' 同步完成，处理 {len(updates)} 条记录")
            logger.info("================================================================")

        except Exception as e:
            logger.error(f"❌ 同步失败 [{bs}]: {e}", exc_info=True)
            continue

    logger.info(f"🏁 全部同步任务完成，共处理 {processed_total} 条字段记录。")
    

    # ✅ 同步完成后，触发合并
    optimize_table(ck, METADATA_TABLE)

# -------------------------------
# CLI 入口（固定读取 systems.txt）
# -------------------------------

if __name__ == "__main__":
    start_time = datetime.now()
    try:
        bus_systems = read_bus_systems()
        main(bus_systems)
    except Exception as e:
        logger.critical(f"❌ 脚本启动失败: {e}", exc_info=True)
        sys.exit(1)
    finally:
        duration = (datetime.now() - start_time).total_seconds()
        logger.info(f"🔚 脚本总耗时: {duration:.2f} 秒")