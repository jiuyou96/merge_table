# clients/postgres_client.py
import logging
from typing import List, Dict, Any
import psycopg2
import psycopg2.extras  # 用于 DictCursor

import sys
import os
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

# 👇 导入配置
from config.settings import (
    POSTGRES_HOST,
    POSTGRES_PORT,
    POSTGRES_USER,
    POSTGRES_PASSWORD,
    POSTGRES_DATABASE,
)

logger = logging.getLogger(__name__)


class PostgresClient:
    def __init__(
        self,
        host: str = None,
        port: int = None,
        user: str = None,
        password: str = None,
        database: str = None,
        schema: str = None,
    ):
        """
        初始化 PostgreSQL 客户端，优先使用传入参数，未提供则使用 settings.py 中的默认值
        """
        self.host = host or POSTGRES_HOST
        self.port = port or POSTGRES_PORT
        self.user = user or POSTGRES_USER
        self.password = password or POSTGRES_PASSWORD
        self.database = database or POSTGRES_DATABASE
        self.schema = schema or 'public'  # 默认 schema 为 public

        try:
            self.connection = psycopg2.connect(
                host=self.host,
                port=self.port,
                user=self.user,
                password=self.password,
                database=self.database,
                cursor_factory=psycopg2.extras.DictCursor  # 返回字典形式的行
            )
            self.connection.autocommit = True  # 自动提交，避免事务堆积（根据需要可关闭）
            logger.info(f"✅ Connected to PostgreSQL: {self.host}:{self.port} | DB: {self.database} | Schema: {self.schema}")
        except Exception as e:
            logger.error(f"❌ Connection failed to PostgreSQL: {e}")
            raise

    def query(self, sql: str, parameters: Dict[str, Any] = None) -> List[Dict]:
        """
        执行查询并返回字典列表
        :param sql: SQL 查询语句（支持命名参数，如 %(name)s）
        :param parameters: 参数字典
        :return: 查询结果，每行是一个 dict
        """
        if not hasattr(self, 'connection'):
            raise ConnectionError("PostgreSQL connection is not established.")

        try:
            with self.connection.cursor() as cursor:
                cursor.execute(sql, parameters)
                # 获取列名
                column_names = [desc[0] for desc in cursor.description]
                rows = cursor.fetchall()
                result = [dict(zip(column_names, row)) for row in rows]
                logger.debug(f"✅ Query executed: {cursor.rowcount} rows returned | SQL: {sql[:100]}...")
                return result
        except Exception as e:
            logger.error(f"❌ Query failed: {e} | SQL: {sql} | Params: {parameters}")
            raise

    def execute(self, sql: str, parameters: Dict[str, Any] = None):
        """
        执行非查询语句（INSERT, UPDATE, DELETE, DDL 等）
        """
        if not hasattr(self, 'connection'):
            raise ConnectionError("PostgreSQL connection is not established.")

        try:
            with self.connection.cursor() as cursor:
                cursor.execute(sql, parameters)
                logger.info(f"✅ Execute success | Affected rows: {cursor.rowcount} | SQL: {sql[:100]}...")
        except Exception as e:
            logger.error(f"❌ Execute failed: {e} | SQL: {sql} | Params: {parameters}")
            raise

    def close(self):
        """关闭数据库连接"""
        if hasattr(self, 'connection') and self.connection:
            self.connection.close()
            logger.info("🔌 PostgreSQL connection closed")