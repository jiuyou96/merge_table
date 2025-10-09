# -*- coding: utf-8 -*-
import requests
import sys
import re
import logging
from datetime import datetime
import argparse

# ================== 配置区 ==================
API_URL = "http://localhost:28082/resource-management/api/v1/resource"
AUTH_TOKEN = "Bearer eyJhbGciOiJIUzI1NiJ9.eyJleHAiOjIwMTg4MTU4NTQsInVzZXJJZCI6IjEiLCJpYXQiOjE2MTg4MTYyNTQsInVzZXJuYW1lIjoiYWRtaW4ifQ.3xWRPFvK9YpTl_hhujleTXMoagA089sIUT9RamTOqCg"
HEADERS = {
    'Authorization': AUTH_TOKEN,
    'Content-Type': 'application/json'
}

SYSTEMS_FILE = "systems.txt"
LOG_FILE = "log.txt"

# 固定字段（根据你的请求体）
PAYLOAD_TEMPLATE = {
    "typeId": "301",
    "repositoryId": "1c2b4495c6f56aa84f4113eba3dca5ed",
    "protocolInfo": [
        {
            "protocolId": "22",
            "protocolType": "POSTGRESQL",
            "protocolPort": "5432"
        }
    ],
    "businessId": "2",
    "masterId": None,
    "masterName": None,
    "ip": "172.16.121.44",
    "content": {
        "enable_pre_scan": None,
        "enable_config_check": False
    },
    "adminUserName": "basicframe",
    "adminAcctPwd": "TrfIhKg#76",
    "deptName": None,
    "levelId": None
}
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

def sanitize_name(name):
    """去除所有非字母数字字符，生成合法的资产名称"""
    return re.sub(r'[^\u4e00-\u9fff\da-zA-Z]', '', name)

def build_request_body(name, db_name, ocbs):
    """
    构建请求体
    :param name: 资产名称
    :param db_name: 数据库名称
    :param ocbs: 业务系统名称
    :return: JSON 请求体
    """
    payload = PAYLOAD_TEMPLATE.copy()
    payload.update({
        "name": name,
        "content": {
            **payload["content"],
            "db_name": db_name
        },
        "ocbs": ocbs
    })
    return payload

def call_api(payload):
    """调用创建资产接口"""
    try:
        start_time = datetime.now()
        response = requests.post(API_URL, json=payload, headers=HEADERS, timeout=30)
        elapsed = (datetime.now() - start_time).total_seconds()

        if response.status_code in [200, 201]:
            logging.info(f"✅ 成功创建资产: {payload['name']} (耗时: {elapsed:.2f}s)")
            logging.info(f"响应: {response.json()}")
            return True
        else:
            logging.error(f"❌ 接口返回错误状态码: {response.status_code}")
            logging.error(f"响应内容: {response.text}")
            return False
    except Exception as e:
        logging.error(f"❌ 请求异常: {str(e)}")
        return False

def read_systems_from_file(file_path):
    """读取业务系统文件"""
    if not os.path.exists(file_path):
        logging.critical(f"文件不存在: {file_path}")
        sys.exit(1)
    with open(file_path, 'r', encoding='utf-8') as f:
        systems = [line.strip() for line in f if line.strip() and not line.startswith('#')]
    return systems

def process_single_system(name, db_name, ocbs):
    """处理单个系统（用户传参）"""
    payload = build_request_body(name, db_name, ocbs)
    logging.info(f"🎯 手动模式：创建资产 [{name}]")
    call_api(payload)

def process_from_file():
    """从文件读取并批量处理"""
    systems = read_systems_from_file(SYSTEMS_FILE)
    logging.info(f"📄 共读取 {len(systems)} 个业务系统")

    success_count = 0
    for raw_ocbs in systems:
        # 生成字段
        name_prefix = "SG"
        name = name_prefix + sanitize_name(raw_ocbs)  # 去除特殊字符
        db_name = f"SG_{raw_ocbs}"      # 添加 SG_ 前缀
        ocbs = raw_ocbs                 # 原样保留

        logging.info(f"🔄 处理业务系统: {raw_ocbs},   资产名称: {name}, 数据库名: {db_name}")


        payload = build_request_body(name, db_name, ocbs)
        if call_api(payload):
            success_count += 1

    logging.info(f"✅ 批量处理完成：成功 {success_count}/{len(systems)}")

if __name__ == "__main__":
    import os  # 延迟导入避免顶部报错

    parser = argparse.ArgumentParser(description="创建资产接口调用工具")
    parser.add_argument("--name", help="资产名称")
    parser.add_argument("--db-name", help="数据库名称")
    parser.add_argument("--ocbs", help="业务系统名称")

    args = parser.parse_args()

    if args.name and args.db_name and args.ocbs:
        logging.info("🟢 检测到传入参数，使用手动模式")
        process_single_system(args.name, args.db_name, args.ocbs)
    else:
        logging.info("🟡 未传入参数，使用文件模式，读取 systems.txt")
        process_from_file()