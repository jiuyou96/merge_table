"""
同构表分组 + 主表选举 + 批量回写（流式聚类版）
🔥 核心策略：
1. 基于 t_datasets_db_table_staging 表，按 (table_fingerprint, id) 排序
2. 使用游标分页，避免 OFFSET 性能衰减
3. 流式聚类：本地缓存同指纹记录，选举主表
4. 高效回写：列式 INSERT + version 控制最终一致性

🎯 工程亮点：
✅ 完全对齐 compute_fingerprints.py 的风格
✅ 阶段性耗时统计
✅ 可中断续跑（cursor 文件）
✅ 内存安全、日志清晰
"""

import sys
import os
import logging
from typing import Dict, Any, List, Tuple
from datetime import datetime
import json
import uuid
from uuid import NAMESPACE_X500

# 添加项目路径
sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))

from clients.clickhouse_client import ClickHouseClient

# -------------------------------
# 配置与日志（完全对齐 compute_fingerprints.py 风格）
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
    log_file = f"{log_dir}/group_and_elect_{date_str}.log"

    file_handler = logging.FileHandler(log_file, encoding='utf-8', mode='a')
    file_handler.setLevel(logging.INFO)
    file_handler.setFormatter(formatter)

    console_handler = logging.StreamHandler()
    console_handler.setLevel(logging.INFO)
    console_handler.setFormatter(formatter)

    logger.addHandler(file_handler)
    logger.addHandler(console_handler)

# -------------------------------
# 常量配置
# -------------------------------

STAGING_TABLE = "data_sets.t_datasets_db_table_staging"
MAIN_TABLE = "data_sets.t_datasets_db_table_bak"

BATCH_SIZE = 5000

# 游标状态文件
CURSOR_FILE = "var/run/group_cursor.json"

# 查询 SQL：从 staging 表分页读取
FETCH_STAGING_SQL = f"""
SELECT 
    id, table_fingerprint, field_count,
    bus_system, db_name, db_ip, table_name
FROM {STAGING_TABLE}
WHERE 1=1 {{"cursor_condition"}}
ORDER BY table_fingerprint, id
LIMIT {{limit}}
"""

# 回写 SQL（列式插入）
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




# -------------------------------
# 跨批次状态管理
# -------------------------------
class PendingState:
    """记录跨批次 fingerprint 的主表信息（含完整元数据）"""
    def __init__(self):
        self.fingerprint: str = None
        self.master_id: str = None
        self.table_name: str = None
        self.bus_system: str = None
        self.db_name: str = None
        self.db_ip: str = None
        self.field_count: int = 0

    def set_from_record(self, fingerprint: str, record: Dict[str, Any]):
        """从完整记录中提取主表信息进行设置"""
        self.fingerprint = fingerprint
        self.master_id = record["id"]
        self.table_name = record["table_name"]
        self.bus_system = record["bus_system"]
        self.db_name = record["db_name"]
        self.db_ip = record["db_ip"]
        self.field_count = record["field_count"]

    def has(self) -> bool:
        return self.fingerprint is not None and self.master_id is not None

    def to_dict(self) -> Dict[str, Any]:
        if not self.has():
            return None
        return {
            "fingerprint": self.fingerprint,
            "master_id": self.master_id,
            "table_name": self.table_name,
            "bus_system": self.bus_system,
            "db_name": self.db_name,
            "db_ip": self.db_ip,
            "field_count": self.field_count,
        }

    def from_dict(self, data: Dict[str, Any]):
        if not data:
            self.__init__()
            return
        self.fingerprint = data["fingerprint"]
        self.master_id = data["master_id"]
        self.table_name = data["table_name"]
        self.bus_system = data.get("bus_system")
        self.db_name = data.get("db_name")
        self.db_ip = data.get("db_ip")
        self.field_count = data.get("field_count", 0)


# -------------------------------
# 工具函数
# -------------------------------
def load_cursor() -> Dict[str, Any]:
    """加载上次中断的游标位置 + pending 状态"""
    if not os.path.exists(CURSOR_FILE):
        logger.info("📌 未找到游标文件，将从头开始处理。")
        return {
            "last_fp": None,
            "last_id": None,
            "pending": None
        }

    try:
        with open(CURSOR_FILE, 'r', encoding='utf-8') as f:
            data = json.load(f)
        logger.info(f"✅ 加载游标成功: last=(fingerprint={data.get('last_fp')}, id={data.get('last_id')})")
        if data.get("pending"):
            logger.info(f"🔁 检测到未完成的 fingerprint: {data['pending']['fingerprint']}")
        return data
    except Exception as e:
        logger.warning(f"⚠️ 加载游标失败，将从头开始: {e}")
        return {"last_fp": None, "last_id": None, "pending": None}


def save_cursor(last_fp: str, last_id: str, pending_state: PendingState):
    """保存当前游标位置 + pending 状态"""
    try:
        os.makedirs(os.path.dirname(CURSOR_FILE), exist_ok=True)
        data = {
            "last_fp": last_fp,
            "last_id": last_id,
            "pending": pending_state.to_dict()
        }
        with open(CURSOR_FILE, 'w', encoding='utf-8') as f:
            json.dump(data, f, ensure_ascii=False, indent=2)
    except Exception as e:
        logger.error(f"❌ 保存游标失败: {e}")


def generate_logical_id(fingerprint: str) -> str:
    """基于指纹生成稳定唯一的 logical_table_id"""
    return str(uuid.uuid5(NAMESPACE_X500, fingerprint))


# -------------------------------
# 核心流程函数（带耗时统计）
# -------------------------------

def fetch_batch_from_staging(
    ck: ClickHouseClient,
    last_fp: str = None,
    last_id: str = None
) -> List[Dict]:
    """从 staging 表获取下一批数据"""
    start = datetime.now()

    # 1. 构建基础 SQL 查询
    sql = f"""
        SELECT 
            id, table_fingerprint, field_count,
            bus_system, db_name, db_ip, table_name
        FROM {STAGING_TABLE}
        WHERE 1=1
    """

    # 2. 根据是否存在游标，动态添加条件和参数
    params = {'limit': BATCH_SIZE}
    if last_fp is not None and last_id is not None:
        # 使用 ClickHouse Driver 的参数化占位符
        sql += " AND (table_fingerprint, id) > (%(last_fp)s, %(last_id)s)"
        params['last_fp'] = last_fp
        params['last_id'] = last_id

    # 3. 拼接 ORDER BY 和 LIMIT
    sql += """
        ORDER BY table_fingerprint, id
        LIMIT %(limit)s
    """

    try:
        # 4. 执行查询，将参数字典传入
        rows = ck.query(sql, parameters=params)
    except Exception as e:
        logger.error(f"❌ 查询 staging 表失败: {e}\nSQL: {sql}\nParams: {params}")
        raise

    duration = (datetime.now() - start).total_seconds()
    logger.info(f"✅ 获取批次数据完成，共 {len(rows)} 条，耗时: {duration:.2f}s")

    return rows

def group_by_fingerprint(rows: List[Dict]) -> Dict[str, List[Dict]]:
    """在内存中按 fingerprint 分组"""
    start = datetime.now()
    groups = {}
    for row in rows:
        fp = row["table_fingerprint"]
        if fp not in groups:
            groups[fp] = []
        groups[fp].append(row)

    duration = (datetime.now() - start).total_seconds()
    logger.info(f"🧠 内存分组完成，共 {len(groups)} 个指纹组，耗时: {duration:.2f}s")
    return groups



def elect_master_for_group(records: List[Dict], external_candidate: Dict = None) -> str:
    """
    选举主表：支持注入外部候选（如虚拟记录）
    """
    if not records:
        logger.warning("⚠️ 分组为空，无法选举主表。")
        return ""

    candidates = records[:]  # 复制
    if external_candidate:
        candidates.append(external_candidate)

    # 按表名长度升序，id 升序（确定性）
    sorted_candidates = sorted(candidates, key=lambda x: (len(x["table_name"]), x["id"]))
    master = sorted_candidates[0]

    logger.debug(
        f"선거 主表选举完成: fingerprint 组共 {len(records)} 张表"
        f"{f'+1外部候选' if external_candidate else ''}，"
        f"主表为 '{master['table_name']}' (ID: {master['id']})"
    )
    return master["id"]


def build_updates(groups: Dict[str, List[Dict]]) -> Tuple[List[Dict], Dict[str, str]]:
    """
    构建更新记录，并返回每个 fingerprint 的主表 ID（选举结果）
    ✅ 虚拟记录参与选举，但不出现在最终写入中
    """
    updates = []
    election_results = {}  # fp → master_id

    for fp, records in groups.items():
        # ✅ 关键修复：所有记录（含虚拟）都参与选举
        candidates = records  # ← 不再过滤 __virtual__
        
        if not candidates:
            continue

        # ✅ 选举时包含虚拟记录
        master_id = elect_master_for_group(candidates)
        election_results[fp] = master_id

        # ✅ 但写入时只写真实记录
        real_records = [r for r in records if not r.get("__virtual__", False)]
        for record in real_records:
            is_master = 1 if record["id"] == master_id else 0
            logical_id = generate_logical_id(fp)
            version = int(datetime.now().timestamp() * 1000)

            updates.append({
                "bus_system": record["bus_system"],
                "db_name": record["db_name"],
                "db_instance": record.get("db_instance", ""),
                "db_schema": record.get("db_schema", ""),
                "table_name": record["table_name"],
                "db_ip": record["db_ip"],
                "id": record["id"],
                "table_fingerprint": fp,
                "logical_table_id": logical_id,
                "is_master_table": is_master,
                "field_count": record["field_count"],
                "version": version
            })

    return updates, election_results



def batch_write_updates(ck: ClickHouseClient, updates: List[Dict]):
    """批量写回原表（列式插入）"""
    if not updates:
        logger.info("🟡 无更新数据，跳过写入。")
        return

    start = datetime.now()
    logger.info(f"📥 正在批量回写 {len(updates)} 条打标记录...")

    
    # ✅ 按 INSERT 字段顺序准备列式数据
    columns_data = [
        [item["bus_system"] for item in updates],
        [item["db_name"] for item in updates],
        [item["db_instance"] for item in updates],   # 可为空
        [item["db_schema"] for item in updates],     # 可为空
        [item["table_name"] for item in updates],
        [item["db_ip"] for item in updates],
        [item["id"] for item in updates],
        [item["table_fingerprint"] for item in updates],
        [item["logical_table_id"] for item in updates],
        [item["is_master_table"] for item in updates],
        [item["field_count"] for item in updates],
        [item["version"] for item in updates]
    ]

    try:
        ck.client.execute(INSERT_SQL, columns_data, columnar=True, types_check=False)
        duration = (datetime.now() - start).total_seconds()
        logger.info(
            f"✅ 批量回写成功，{len(updates)} 条，"
            f"耗时: {duration:.2f}s ({len(updates)/duration:.0f} 条/秒)"
        )
    except Exception as e:
        logger.error(f"❌ 批量回写失败: {str(e)}", exc_info=True)
        raise


def inject_virtual_candidate(
    groups: Dict[str, List[Dict]],
    pending_state: PendingState
):
    """
    如果 pending_state 存在且其 fingerprint 在当前批次中出现，
    则注入一个虚拟记录，使其能参与主表选举（但不输出）
    """
    if not pending_state.has():
        return

    fp = pending_state.fingerprint
    if fp not in groups:
        # 当前批次没有该 fingerprint，无需注入
        logger.debug(f"⏳ pending fingerprint '{fp}' 未在本批出现，继续保留")
        return

    # 构造虚拟记录（仅用于选举）
    virtual_record = {
        "id": pending_state.master_id,
        "table_name": pending_state.table_name,
        "field_count": pending_state.field_count,
        "bus_system": pending_state.bus_system,
        "db_name": pending_state.db_name,
        "db_ip": pending_state.db_ip,
        "table_fingerprint": fp,
        "__virtual__": True  # 标记为虚拟，不参与输出
    }

    groups[fp].append(virtual_record)
    logger.debug(f"🔁 注入虚拟候选用于选举: fingerprint='{fp}', id={pending_state.master_id}")



def generate_downgrade_updates(
    groups: Dict[str, List[Dict]],
    pending_state: PendingState,
    election_results: Dict[str, str]  # ← 新增参数
) -> List[Dict]:
    """
    判断：如果上一批主表在本批出现，但未当选新主表 → 生成降级记录
    使用外部传入的 election_results，避免重复选举
    """
    if not pending_state.has():
        return []

    fp = pending_state.fingerprint
    old_master_id = pending_state.master_id

    if fp not in groups:
        return []

    group = groups[fp]
    real_records = [r for r in group if not r.get("__virtual__", False)]
    if not real_records:
        return []

    # ✅ 直接使用 build_updates 的选举结果
    current_master_id = election_results.get(fp)
    if not current_master_id:
        return []  # 安全兜底

    # 如果老主表在本批，但不再是主表 → 降级
    if old_master_id != current_master_id:
        downgrade_record = {
                "bus_system": pending_state.bus_system,
                "db_name": pending_state.db_name,
                "db_instance": "",
                "db_schema": "",
                "table_name": pending_state.table_name,
                "db_ip": pending_state.db_ip,
                "id": old_master_id,
                "table_fingerprint": fp,
                "logical_table_id": generate_logical_id(fp),
                "is_master_table": 0,
                "field_count": pending_state.field_count,
                "version": int(datetime.now().timestamp() * 1000)
            }
        logger.info(
                f"📉 降级主表: fp='{fp}', 原主表 ID={old_master_id} → 新主表 ID={current_master_id}"
            )
        return [downgrade_record]
    return []





def update_pending_state(
    groups: Dict[str, List[Dict]],
    pending_state: PendingState,
    election_results: Dict[str, str],
    last_row: Dict[str, Any]
) -> None:
    """
    更新 PendingState 为当前批次最后一条记录所在分组的主表信息。

    Args:
        groups: 当前批次按 table_fingerprint 分组的记录。
        pending_state: 待更新的 PendingState 对象。
        election_results: 当前批次的主表选举结果（fp -> master_id）。
        last_row: 当前批次最后一条记录。
    """
    last_fp = last_row.get("table_fingerprint")
    if not last_fp:
        logger.info(f"⚠️ 最后记录缺少 table_fingerprint，pending_state 未更新")
        return

    master_id = election_results.get(last_fp)
    if not master_id:
        logger.info(f"⏳ fingerprint '{last_fp}' 未在本批次选举，pending_state 保持不变")
        return

    group = groups.get(last_fp, [])
    real_records = [r for r in group if not r.get("__virtual__", False)]
    master_record = next((r for r in real_records if r["id"] == master_id), None)

    if master_record:
        pending_state.set_from_record(last_fp, master_record)
        logger.info(f"✅ 更新 pending_state: fp='{last_fp}', master_id={master_id}, table_name={master_record['table_name']}")
    else:
        logger.info(f"⚠️ fingerprint '{last_fp}' 未找到主表记录 (master_id={master_id})，pending_state 保持不变")


def process_batch(
    ck: ClickHouseClient,
    rows: List[Dict],
    pending_state: PendingState,
    last_fp: str,
    last_id: str,
    processed_total: int
) -> Tuple[bool, str, str, int]:

    if not rows:
        logger.info("🎉 所有数据处理完毕，任务结束。")
        return False, last_fp, last_id, processed_total

    # Step 1: 分组
    groups = group_by_fingerprint(rows)

    # ✅ Step 2: 注入虚拟候选（参与选举）
    inject_virtual_candidate(groups, pending_state)

    # ✅ Step 3: 构建更新 + 获取选举结果（只选举一次！）
    normal_updates, election_results = build_updates(groups)  # ← 返回选举结果

    # ✅ Step 4: 生成降级记录（使用共享的选举结果）
    downgrade_updates = generate_downgrade_updates(groups, pending_state, election_results)

    # ✅ Step 5: 合并写入
    final_updates = downgrade_updates + normal_updates
    batch_write_updates(ck, final_updates)

    # Step 6: 更新 pending_state
    last_row = rows[-1]
    update_pending_state(groups, pending_state, election_results, last_row)

    # ✅ Step 7: 保存游标
    last_row = rows[-1]
    save_cursor(last_row["table_fingerprint"], last_row["id"], pending_state)

    processed_total += len(rows)
    logger.info(f"📌 累计处理 {processed_total} 条记录，游标已更新。")

    return True, last_row["table_fingerprint"], last_row["id"], processed_total


def main(batch_size: int = 5000):
    ck = ClickHouseClient()
    start_time = datetime.now()

    # 📌 加载状态
    cursor_data = load_cursor()
    last_fp = cursor_data["last_fp"]
    last_id = cursor_data["last_id"]
    pending_state = PendingState()
    pending_state.from_dict(cursor_data.get("pending"))

    logger.info(f"🚀 启动同构表分组与主表选举任务（流式聚类 + 主表降级）")
    logger.info(f"📊 使用 staging 表: {STAGING_TABLE}")
    logger.info(f"📦 批次大小: {batch_size}")
    logger.info(f"📍 当前游标: (fingerprint={last_fp}, id={last_id})")
    if pending_state.has():
        logger.info(f"🔁 待处理 fingerprint: {pending_state.fingerprint}")

    processed_total = 0

    while True:
        rows = fetch_batch_from_staging(ck, last_fp, last_id)
        has_more, last_fp, last_id, processed_total = process_batch(
            ck=ck,
            rows=rows,
            pending_state=pending_state,
            last_fp=last_fp,
            last_id=last_id,
            processed_total=processed_total
        )
        if not has_more:
            break


    # 清理游标文件
    if os.path.exists(CURSOR_FILE):
        os.remove(CURSOR_FILE)
        logger.info("🧹 任务完成，已清理游标文件。")

    total_duration = datetime.now() - start_time
    hours, rem = divmod(total_duration.total_seconds(), 3600)
    minutes, seconds = divmod(rem, 60)
    formatted_time = f"{int(hours):02d}:{int(minutes):02d}:{seconds:05.2f}"
    logger.info(f"🏁 主表选举与打标任务成功完成，共处理 {processed_total} 条记录。")
    logger.info(f"⏱️ 任务总耗时: {formatted_time} (HH:MM:SS.sss)")


if __name__ == "__main__":
    start_time = datetime.now()
    try:
        main(batch_size=5000)
    finally:
        duration = (datetime.now() - start_time).total_seconds()
        hours, rem = divmod(duration, 3600)
        minutes, seconds = divmod(rem, 60)
        formatted_time = f"{int(hours):02d}:{int(minutes):02d}:{seconds:05.2f}"
        logger.info(f"⏱️ 任务总耗时: {formatted_time} (HH:MM:SS.sss)")