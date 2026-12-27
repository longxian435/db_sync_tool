"""数据库适配器工厂。"""
from __future__ import annotations

from .base import AdapterError, BaseAdapter, SyncError, TargetColumn

_ADAPTERS = {
    "oracle": ("oracle_adapter", "OracleAdapter"),
    "mysql": ("mysql_adapter", "MySQLAdapter"),
    "postgresql": ("pg_adapter", "PGAdapter"),
    "postgres": ("pg_adapter", "PGAdapter"),
    "pg": ("pg_adapter", "PGAdapter"),
}


def create_adapter(config: dict) -> BaseAdapter:
    """按配置中的 type 字段实例化适配器（延迟导入，未安装某驱动不影响其它库）。"""
    db_type = str(config.get("type", "")).lower()
    if db_type not in _ADAPTERS:
        raise AdapterError(f"不支持的数据库类型: {db_type!r}（支持: oracle / mysql / postgresql）")
    module_name, class_name = _ADAPTERS[db_type]
    module = __import__(f"{__name__}.{module_name}", fromlist=[class_name])
    return getattr(module, class_name)(config)


__all__ = ["BaseAdapter", "TargetColumn", "SyncError", "AdapterError", "create_adapter"]
