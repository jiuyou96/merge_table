# models/table_record.py
from datetime import datetime
from typing import Optional, List
from pydantic import BaseModel


class TableRecord(BaseModel):
    bus_system: str
    db_name: str
    db_instance: str
    db_schema: str
    table_name: str

    id: str = ""
    table_fingerprint: str = ""
    logical_table_id: Optional[str] = None
    is_master_table: int = 0
    field_count: int = 0

    # 时间字段（可选）
    create_time: Optional[datetime] = None
    update_time: Optional[datetime] = None

    # 新增：用于指纹计算的字段名列表（不在DB里存，仅内存用）
    field_names: List[str] = None  # type: ignore

    def full_table_name(self) -> str:
        return f"{self.db_instance}.{self.db_schema}.{self.table_name}"

    class Config:
        from_attributes = True