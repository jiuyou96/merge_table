# -*- coding: utf-8 -*-
import subprocess
import sys
import os
import time
import logging
from datetime import datetime

# ================== 配置区 ==================
# 请根据你的实际情况修改以下路径和参数

# 两个已有脚本的路径（建议使用绝对路径）
SCRIPT_CK_TO_CSV = "ck_to_csv.py"        # 第一个脚本：CK -> CSV
SCRIPT_CSV_TO_PG = "csv_to_pg.py"        # 第二个脚本：CSV -> PG

# 业务系统名称列表文件
SYSTEM_LIST_FILE = "systems.txt"

# 日志文件
LOG_FILE = "restore_log.txt"

# 是否跳过已处理的系统？（可选：记录已处理系统到文件避免重复）
SKIP_COMPLETED = False
COMPLETED_LOG = "completed_systems.txt"
# ===========================================

# 设置日志
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s [%(levelname)s] %(message)s',
    handlers=[
        logging.FileHandler(LOG_FILE, encoding='utf-8'),
        logging.StreamHandler(sys.stdout)
    ]
)

def run_script(script_path, args, script_name):
    """
    执行一个 Python 脚本
    :param script_path: 脚本文件路径
    :param args: 参数列表（list）
    :param script_name: 显示名称（用于日志）
    :return: bool (成功/失败), 执行时间（秒）
    """
    start_time = time.time()
    try:
        logging.info(f"开始执行: {script_name} {' '.join(args)}")
        result = subprocess.run(
            [sys.executable, script_path] + args,
            check=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            universal_newlines=True,  # 替换 text=True
            encoding='utf-8'          # Python 3.6+ 支持；若 3.5 不支持，可移除 encoding
        )
        elapsed = time.time() - start_time
        logging.info(f"✅ 成功完成: {script_name} (耗时: {elapsed:.2f} 秒)")
        return True, elapsed
    except subprocess.CalledProcessError as e:
        elapsed = time.time() - start_time
        logging.error(f"❌ 执行失败: {script_name}")
        logging.error(f"错误输出:\n{e.stderr}")
        return False, elapsed
    except Exception as e:
        elapsed = time.time() - start_time
        logging.error(f"❌ 执行异常: {script_name} - {str(e)}")
        return False, elapsed

def read_system_list(file_path):
    """读取业务系统名称列表"""
    if not os.path.exists(file_path):
        logging.critical(f"系统列表文件不存在: {file_path}")
        sys.exit(1)
    
    systems = []
    with open(file_path, 'r', encoding='utf-8') as f:
        for line in f:
            line = line.strip()
            if line and not line.startswith('#'):  # 忽略空行和注释
                systems.append(line)
    logging.info(f"共读取到 {len(systems)} 个业务系统: {systems}")
    return systems

def load_completed_systems(completed_file):
    """读取已完成的系统列表"""
    if not os.path.exists(completed_file):
        return set()
    with open(completed_file, 'r', encoding='utf-8') as f:
        return {line.strip() for line in f if line.strip()}

def mark_system_completed(system_name, completed_file):
    """标记系统已完成"""
    with open(completed_file, 'a', encoding='utf-8') as f:
        f.write(f"{system_name}\n")

def main():
    logging.info("========== 数据还原流程启动 ==========")

    # 读取系统列表
    systems = read_system_list(SYSTEM_LIST_FILE)

    # 获取已完成系统（用于跳过）
    completed = load_completed_systems(COMPLETED_LOG) if SKIP_COMPLETED else set()

    total_start = time.time()
    success_count = 0
    failed_systems = []

    for system_name in systems:
        logging.info(f"📌 开始处理业务系统: {system_name}")

        if SKIP_COMPLETED and system_name in completed:
            logging.info(f"🟡 跳过已处理系统: {system_name}")
            continue

        # 参数准备
        ck_args = [system_name, "1"]  # 第一个脚本：系统名 + IP=1
        csv_args = ["SG_" + system_name]      # 第二个脚本：系统名

        # 执行第一步：CK -> CSV
        step1_ok, t1 = run_script(SCRIPT_CK_TO_CSV, ck_args, "CK → CSV")

        if not step1_ok:
            logging.error(f"❌ 第一步失败，跳过 {system_name}")
            failed_systems.append(system_name)
            continue

        # 执行第二步：CSV → PG
        step2_ok, t2 = run_script(SCRIPT_CSV_TO_PG, csv_args, "CSV → PG")

        if step2_ok:
            logging.info(f"🎉 系统 [{system_name}] 还原成功！总耗时: {t1+t2:.2f} 秒")
            success_count += 1
            if SKIP_COMPLETED:
                mark_system_completed(system_name, COMPLETED_LOG)
        else:
            logging.error(f"❌ 系统 [{system_name}] 还原失败")
            failed_systems.append(system_name)

    # 总结
    total_time = time.time() - total_start
    logging.info("========== 数据还原流程结束 ==========")
    logging.info(f"总计处理: {len(systems)} 个系统")
    logging.info(f"成功: {success_count} | 失败: {len(failed_systems)}")
    if failed_systems:
        logging.info(f"失败列表: {', '.join(failed_systems)}")
    logging.info(f"总耗时: {total_time:.2f} 秒")

    # 返回退出码
    sys.exit(0 if not failed_systems else 1)

if __name__ == "__main__":
    main()