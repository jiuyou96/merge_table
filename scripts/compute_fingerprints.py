# scripts/compute_fingerprints.py
"""
高效计算表指纹（亿级字段规模）
策略：主表分页 → 反查 metadata → 批量计算指纹 → 高效回写（避免 ALTER UPDATE）

🔥 核心改进：
1. ✅ 安全的 IN 子句参数化（使用 %(tuples)s）
2. ✅ 改用 INSERT + FINAL 更新策略（高性能）
3. ✅ 字段名统一（ip -> db_ip）
4. ✅ 支持大表分批处理，内存可控
"""

import sys
import os
import logging
from typing import List, Dict, Tuple, Any
from datetime import datetime


# 添加项目路径
sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))

from clients.clickhouse_client import ClickHouseClient
from core.fingerprinter import compute_fingerprint

# -------------------------------
# 配置与日志（支持文件 + 控制台）
# -------------------------------

logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)

# 防止重复添加 handler
if not logger.handlers:
    formatter = logging.Formatter(
        fmt='%(asctime)s | %(levelname)-8s | %(name)s | %(message)s',
        datefmt='%Y-%m-%d %H:%M:%S'
    )

    # 创建 logs 目录
    log_dir = "logs"
    os.makedirs(log_dir, exist_ok=True)

    # 日志文件路径（按天命名）
    date_str = datetime.now().strftime("%Y%m%d")
    log_file = f"{log_dir}/compute_fingerprints_{date_str}.log"

    # 文件处理器
    file_handler = logging.FileHandler(log_file, encoding='utf-8', mode='a')
    file_handler.setLevel(logging.INFO)
    file_handler.setFormatter(formatter)

    # 控制台处理器
    console_handler = logging.StreamHandler()
    console_handler.setLevel(logging.INFO)
    console_handler.setFormatter(formatter)

    # 添加处理器
    logger.addHandler(file_handler)
    logger.addHandler(console_handler)

MAIN_TABLE = "data_sets.t_datasets_db_table_bak"
METADATA_TABLE = "data_sets.t_datasets_db_metadata"

# 主表分页查询：只取缺少 id 或 fingerprint 的记录


# ✅ 正确使用参数化 IN 子句：(col1, col2) IN %(tuple_list)s
FETCH_FIELDS_BY_TABLES_SQL = f"""
SELECT 
    bus_system, db_name, ip AS db_ip, table_name,
    groupUniqArray(lower(trim(field_name))) AS field_names
FROM {METADATA_TABLE}
WHERE (bus_system, db_name, ip, table_name) IN %(filters_tuple)s
  AND field_name != ''
GROUP BY bus_system, db_name, db_ip, table_name
"""
# 插入语句，利用 ReplacingMergeTree 的 version 字段实现“更新”语义
INSERT_SQL = f"""
INSERT INTO {MAIN_TABLE} (
    bus_system,
    db_name,
    db_instance,
    db_schema,
    table_name,
    db_ip,
    id,
    table_fingerprint,
    logical_table_id,
    is_master_table,
    field_count,
    version
) VALUES
""".strip()


# 行式插入语句
INSERT_SQL_ROW = f"""
    INSERT INTO {MAIN_TABLE}
        (
            bus_system,
            db_name,
            db_instance,
            db_schema,
            table_name,
            db_ip,
            id,
            table_fingerprint,
            logical_table_id,
            is_master_table,
            field_count,
            version
        )
    VALUES
"""

# -------------------------------
# 工具函数
# -------------------------------

def generate_uuid32() -> str:
    """生成32位无连字符UUID"""
    import uuid
    return str(uuid.uuid4()).replace("-", "")


# -------------------------------
# 核心流程函数（带耗时统计）
# -------------------------------
def fetch_pending_tables(ck: ClickHouseClient, batch_size: int, last_key: Dict[str, Any] = None) -> List[Dict]:
    start = datetime.now()
    if last_key is None:
        logger.info(f"🔍 开始首次查询主表，LIMIT={batch_size}")
    else:
        logger.info(f"🔍 继续游标查询，从 {last_key} 之后开始，LIMIT={batch_size}")

    # 构建 SQL 片段
    sql_parts = [
        f"""
        SELECT bus_system, db_name, db_ip, table_name
        FROM {MAIN_TABLE}
        WHERE ((id IS NULL OR id = '') OR (table_fingerprint IS NULL OR table_fingerprint = ''))
        """
    ]

    params = {'limit': batch_size}

    # ✅ 添加完整四元组游标条件
    if last_key:
        sql_parts.append("""
            AND (
                (bus_system > %(last_bus_system)s)
                OR (bus_system = %(last_bus_system)s AND db_name > %(last_db_name)s)
                OR (bus_system = %(last_bus_system)s AND db_name = %(last_db_name)s AND db_ip > %(last_db_ip)s)
                OR (bus_system = %(last_bus_system)s AND db_name = %(last_db_name)s AND db_ip = %(last_db_ip)s AND table_name > %(last_table_name)s)
            )
        """)
        params.update({
            'last_bus_system': last_key['bus_system'],
            'last_db_name': last_key['db_name'],
            'last_db_ip': last_key['db_ip'],
            'last_table_name': last_key['table_name']
        })

    sql_parts.append("ORDER BY bus_system, db_name, db_ip, table_name LIMIT %(limit)s")

    sql = " ".join(sql_parts)

    try:
        rows = ck.query(sql, parameters=params)
    except Exception as e:
        logger.error(f"❌ 查询主表失败: {e}\nSQL: {sql}\nParams: {params}")
        raise

    tables = [
        {
            "bus_system": row["bus_system"],
            "db_name": row["db_name"],
            "db_ip": row["db_ip"],
            "table_name": row["table_name"]
        }
        for row in rows
    ]

    duration = (datetime.now() - start).total_seconds()
    logger.info(f"✅ 主表查询完成，获取 {len(tables)} 条记录，耗时: {duration:.2f}s")

    return tables


def fetch_field_names(ck: ClickHouseClient, tables: List[Dict]) -> Dict[Tuple, List[str]]:
    """批量查询字段名，使用安全的参数化 IN 查询"""
    if not tables:
        return {}

    start = datetime.now()
    logger.info(f"🔍 开始查询 metadata 表，批量获取 {len(tables)} 张表的字段名")

    # 保持这个元组列表不变
    filter_tuples = [
        (rec["bus_system"], rec["db_name"], rec["db_ip"], rec["table_name"])
        for rec in tables
    ]

    # ✅ 关键修改：将 SQL 的参数名从 %(filters_tuple)s 改为 %(filters_tuple)s
    # 同时在 `params` 中传入这个元组列表
    # 这个参数名可以随意，只要和 SQL 里的匹配即可
    rows = ck.query(
        FETCH_FIELDS_BY_TABLES_SQL,
        parameters={'filters_tuple': filter_tuples}
    )

    result = {}
    for row in rows:
        key = (row["bus_system"], row["db_name"], row["db_ip"], row["table_name"])
        result[key] = row["field_names"]

    duration = (datetime.now() - start).total_seconds()
    logger.info(f"✅ metadata 查询完成，命中 {len(result)} 张表，耗时: {duration:.2f}s")

    return result


def compute_fingerprints_locally(tables: List[Dict], key_to_fields: Dict[Tuple, List[str]]) -> List[Dict[str, Any]]:
    """
    本地计算指纹，返回待更新的记录列表
    """
    start = datetime.now()
    logger.info("🧠 开始本地计算指纹...")

    updates = []
    missing_count = 0

    for table in tables:
        key = (table["bus_system"], table["db_name"], table["db_ip"], table["table_name"])
        field_names = key_to_fields.get(key, [])

        if not field_names:
            missing_count += 1

        fingerprint = compute_fingerprint(field_names)
        field_count = len(field_names)
        new_id = generate_uuid32()

        updates.append({
            "bus_system": table["bus_system"],
            "db_name": table["db_name"],
            "db_ip": table["db_ip"],
            "table_name": table["table_name"],
            "id": new_id,
            "table_fingerprint": fingerprint,
            "field_count": field_count
        })

    duration = (datetime.now() - start).total_seconds()
    logger.info(f"✅ 指纹计算完成，共 {len(updates)} 条，空字段表: {missing_count}，耗时: {duration:.2f}s")

    return updates

def batch_merge_update_fingerprints(ck: ClickHouseClient, updates: List[Dict]):
    """
    批量更新指纹信息，利用 ReplacingMergeTree(version) 实现“更新”语义。
    优化点：
      - 列式写入提升性能
      - 毫秒级 version 保证顺序
      - 分块写入防中断
    """
    if not updates:
        logger.info("🟡 无更新数据，跳过写入。")
        return

    start = datetime.now()
    logger.info(f"📥 正在批量更新 {len(updates)} 条指纹记录...")

    # ✅ 使用毫秒级 version 确保顺序
    current_version = int(start.timestamp() * 1000)

    # ✅ 按 DDL 顺序定义字段（严格匹配 CREATE TABLE）
    field_order = [
        "bus_system",
        "db_name",
        "db_instance",
        "db_schema",
        "table_name",
        "db_ip",
        "id",
        "table_fingerprint",
        "logical_table_id",
        "is_master_table",
        "field_count",
        "version"
    ]

    # ✅ 初始化列式数据：每个字段一个空列表
    columns_data = [[] for _ in range(len(field_order))]

    # ✅ 填充数据
    for item in updates:
        columns_data[0].append(item["bus_system"])
        columns_data[1].append(item["db_name"])
        columns_data[2].append('')  # db_instance
        columns_data[3].append('')  # db_schema
        columns_data[4].append(item["table_name"])
        columns_data[5].append(item["db_ip"])
        columns_data[6].append(item["id"])
        columns_data[7].append(item["table_fingerprint"])
        columns_data[8].append(item.get("logical_table_id"))
        columns_data[9].append(item.get("is_master_table", 0))
        columns_data[10].append(item["field_count"])
        columns_data[11].append(current_version)

    # ✅ 分块写入
    CHUNK_SIZE = 5000
    total_written = 0

    try:
        for i in range(0, len(updates), CHUNK_SIZE):
            # ✅ 切片每一列
            chunk = [
                col[i:i+CHUNK_SIZE] for col in columns_data
            ]
            # ✅ 执行列式插入
            ck.client.execute(INSERT_SQL, chunk, columnar=True, types_check=False)
            total_written += len(chunk[0])  # 第一列长度即本批次条数

        duration = (datetime.now() - start).total_seconds()
        logger.info(
            f"✅ 批量更新成功，写入 {total_written} 条，"
            f"耗时: {duration:.2f}s ({total_written/duration:.0f} 条/秒)"
        )

    except Exception as e:
        logger.error(f"❌ 批量更新失败（已写入 {total_written} 条）: {str(e)}", exc_info=True)
        raise


def batch_merge_update_fingerprints_row(ck: ClickHouseClient, updates: List[Dict]):
    """
    使用行式写入（VALUES）批量更新指纹信息
    """
    if not updates:
        logger.info("🟡 无更新数据，跳过写入。")
        return

    start = datetime.now()
    logger.info(f"📥 【行式】批量更新 {len(updates)} 条指纹记录...")

    current_version = int(start.timestamp() * 1000)  # 毫秒级 version

    # 构建行式数据：[dict, dict, ...]
    rows = []
    for item in updates:
        rows.append({
            "bus_system": item["bus_system"],
            "db_name": item["db_name"],
            "db_instance": '',
            "db_schema": '',
            "table_name": item["table_name"],
            "db_ip": item["db_ip"],
            "id": item["id"],
            "table_fingerprint": item["table_fingerprint"],
            "logical_table_id": item.get("logical_table_id"),
            "is_master_table": item.get("is_master_table", 0),
            "field_count": item["field_count"],
            "version": current_version
        })

    try:
        ck.client.execute(INSERT_SQL_ROW, rows, types_check=True)
        duration = (datetime.now() - start).total_seconds()
        logger.info(f"✅ 【行式】写入成功，{len(rows)} 条，耗时: {duration:.2f}s ({len(rows)/duration:.0f} 条/秒)")
    except Exception as e:
        logger.error(f"❌ 【行式】写入失败: {str(e)}", exc_info=True)
        raise



# -------------------------------
# 主函数
# -------------------------------

def main(batch_size: int = 1000):
    ck = ClickHouseClient()
    processed = 0
    last_key = None  # 初始为空，表示第一次查询

    logger.info(f"🚀 启动指纹计算任务（优化版），批次大小={batch_size}")

    while True:
        # Step 1: 获取下一批待处理表（使用游标）
        pending_tables = fetch_pending_tables(ck, batch_size, last_key)
        if not pending_tables:
            logger.info("🎉 所有记录处理完毕，任务结束。")
            break

        # Step 2: 查询字段名
        key_to_fields = fetch_field_names(ck, pending_tables)

        # Step 3: 本地计算指纹
        updates = compute_fingerprints_locally(pending_tables, key_to_fields)

        # Step 4: 高效更新（推荐使用 merge update）
        batch_merge_update_fingerprints(ck, updates)


        # ✅ 更新 last_key：取当前批次最后一条记录作为下次起点
        last_item = pending_tables[-1]
        last_key = {
            "bus_system": last_item["bus_system"],
            "db_name": last_item["db_name"],
            "db_ip": last_item["db_ip"],
            "table_name": last_item["table_name"]
        }

        processed += len(pending_tables)
        logger.info(f"📌 累计处理 {processed} 张表，下一批将从 {last_key} 之后开始...")
        logger.info("================================================================")

    logger.info(f"🏁 指纹计算任务完成，共处理 {processed} 张表。")



if __name__ == "__main__":
    start_time = datetime.now()  # ⏱️ 记录开始时间
    try:
        main(batch_size=1000)
    finally:
        # 确保无论成功或失败都会记录耗时
        duration = (datetime.now() - start_time).total_seconds()
        hours, rem = divmod(duration, 3600)
        minutes, seconds = divmod(rem, 60)
        formatted_time = f"{int(hours):02d}:{int(minutes):02d}:{seconds:05.2f}"
        logger.info(f"⏱️ 任务总耗时: {formatted_time} (HH:MM:SS.sss)")