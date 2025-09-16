# clients/clickhouse_client.py
import logging
from typing import List, Dict, Any
import clickhouse_driver

import sys
import os
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

# 👇 导入配置
from config.settings import (
    CLICKHOUSE_HOST,
    CLICKHOUSE_PORT,
    CLICKHOUSE_USER,
    CLICKHOUSE_PASSWORD,
    CLICKHOUSE_DATABASE,
    CLICKHOUSE_COMPRESSION,
    CLICKHOUSE_SETTINGS,
)

logger = logging.getLogger(__name__)


class ClickHouseClient:
    def __init__(
        self,
        host: str = None,
        port: int = None,
        user: str = None,
        password: str = None,
        database: str = None,
        compression: bool = None,
        settings: dict = None
    ):
        """
        初始化 ClickHouse 客户端，优先使用传入参数，未提供则使用 settings.py 中的默认值
        """
        # 使用传入参数，否则 fallback 到 settings
        self.host = host or CLICKHOUSE_HOST
        self.port = port or CLICKHOUSE_PORT
        self.user = user or CLICKHOUSE_USER
        self.password = password or CLICKHOUSE_PASSWORD
        self.database = database or CLICKHOUSE_DATABASE
        self.settings = settings or CLICKHOUSE_SETTINGS

        # compression 默认为 False 更安全
        self.compression = compression if compression is not None else CLICKHOUSE_COMPRESSION

        try:
            self.client = clickhouse_driver.Client(
                host=self.host,
                port=self.port,
                user=self.user,
                password=self.password,
                database=self.database,
                compression=self.compression,
                settings=self.settings
            )
            logger.info(f"✅ Connected to ClickHouse: {self.host}:{self.port} | DB: {self.database}")
        except Exception as e:
            logger.error(f"❌ Connection failed: {e}")
            raise

    def query(self, sql: str, parameters: Dict = None) -> List[Dict]:
        try:
            # 使用 execute() 方法
            # 传入 with_column_types=True
            data, columns = self.client.execute(sql, params=parameters, with_column_types=True, settings={'with_totals_and_grand_totals': False})

            # columns 是 (name, type) 的列表，data 是实际数据
            # 这是一个更可靠的模式，因为它直接将数据和列信息分开返回
            column_names = [col[0] for col in columns]

            return [dict(zip(column_names, row)) for row in data]

        except Exception as e:
            logger.error(f"❌ Query failed: {e} | SQL: {sql} | Params: {parameters}")
            raise


    def execute(self, sql: str, parameters: Dict = None):
        """执行非查询语句"""
        try:
            self.client.execute(sql, params=parameters)
        except Exception as e:
            logger.error(f"❌ Execute failed: {e} | SQL: {sql} | Params: {parameters}")
            raise

    def close(self):
        """关闭连接"""
        if hasattr(self, 'client'):
            self.client.disconnect()
            logger.info("🔌 ClickHouse connection closed")