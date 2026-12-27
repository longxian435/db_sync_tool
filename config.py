"""配置加载、变量展开与校验。

支持两种 YAML 结构：

1) 单任务（与方案文档一致的写法）::

    source: {type: oracle, host: ..., user: ..., password: "${SRC_PASSWORD}"}
    target: {type: mysql,  host: ..., database: ..., user: ..., password: "${TGT_PASSWORD}"}
    sync:
      table: ORG_INFO
      org_code: "1001"
      batch_size: 5000
      mode: upsert
      primary_key: [ID]
      where: "ORG_CODE = ${org_code}"
      column_mapping: {inst_cde: MULTI_TENANCY_ID}
      extra_columns: {run_dt: $run_dt}
      auto_increment_columns: [action_id]

2) 多任务（一条命令同步多表多机构，推荐用于 crontab）::

    sources:
      ora: {type: oracle, ...}
    targets:
      mysql: {type: mysql, ...}
    defaults:            # 所有任务共享的同步参数（可省略）
      mode: upsert
      batch_size: 5000
      auto_increment_columns: [action_id]
    tasks:
      - name: org_info_1001
        source: ora
        target: mysql
        table: ORG_INFO
        org_code: "1001"
        primary_key: [ID]
        where: "ORG_CODE = ${org_code}"
        column_mapping: {inst_cde: MULTI_TENANCY_ID}
        extra_columns: {run_dt: $run_dt}
    alert: {...}
    log: {...}

变量引用 ``${VAR}``（取环境变量）在加载时统一展开，密码不落盘。
SQL 条件里的 ``${org_code}`` 等任务变量会被编译成**绑定参数**（不是字符串拼接）。
"""


import copy
import os
import re
from dataclasses import dataclass, field
from typing import Any, Dict, List, Tuple, Union

import yaml

_ENV_PATTERN = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)(?::-([^}]*))?\}")

SOURCE_TYPES = ("oracle", "mysql", "postgresql", "postgres", "pg")
TARGET_TYPES = ("mysql", "postgresql", "postgres", "pg")  # 目标端需要 upsert 写入能力

DEFAULT_SYNC: Dict[str, Any] = {
    "batch_size": 5000,
    "mode": "upsert",              # insert | upsert | replace
    "primary_key": None,           # 业务主键（单列或列表）：分页游标 + 断点 + upsert 冲突键
    "upsert_key": None,            # ON CONFLICT / ON DUPLICATE 用的唯一键，默认 = primary_key
    "where": None,                 # 源端过滤条件模板，如 "ORG_CODE = ${org_code}"
    "filters": [],                 # 额外过滤条件列表（SQL 片段，AND 连接，同样支持 ${var}）
    "column_mapping": {},          # {目标列: 源列} 字段映射（重命名/搬迁）
    "extra_columns": {},           # 目标表多出的列：{目标列: 常量 | $org_code | $run_dt | $<var>}
    "exclude_columns": [],         # 不参与同步的源列
    "auto_increment_columns": [],  # 目标表自增列，写入时跳过（如 action_id）
    "update_columns": None,        # upsert 时冲突要更新的列，None = 全部非键列
    "resume": True,                # 断点续传（仅 upsert / insert + primary_key）
    "checkpoint_table": "_db_sync_checkpoint",
    "error_table": "_db_sync_error",
    "on_batch_failure": "abort",   # abort: 记录错误后中止；skip: 记录错误后跳过该批继续
    "retry": {"max_attempts": 3, "backoff_seconds": 5},
    "replace_where": None,         # replace 模式：目标表上按机构删除的模板条件
    "truncate": False,             # replace 模式：显式允许整表 TRUNCATE
    "skip_schema_check": False,    # 跳过目标表结构/唯一键校验（不推荐）
    "error_sample_rows": 50,       # 写入错误表时最多保留多少行样本 JSON
    "max_error_json_bytes": 2 * 1024 * 1024,  # 错误样本 JSON 的字节上限
}

# 这些键属于任务元信息，不透传到 sync 选项
_TASK_META_KEYS = {"name", "source", "target", "table", "target_table", "org_code", "alert", "vars"}

DEFAULT_LOG = {
    "dir": "logs",
    "level": "INFO",
    "json": False,
    "max_bytes": 10 * 1024 * 1024,
    "backup_count": 7,
}

SCHEMA_TOLERANCE_DAYS = 3  # 源端 datetime 精度截断到目标端 datetime(0) 时允许的舍入误差


class ConfigError(ValueError):
    """配置错误。"""


# 这些键的值是 SQL 条件模板，里面的 {xxx} 是任务变量而非环境变量，加载时不展开
_TEMPLATE_KEYS = {"where", "where_template", "filters", "replace_where"}


def expand_env(value: Any, env: Union[Dict[str, str], None] = None) -> Any:
    """递归展开 ${VAR} / ${VAR:-默认值}（SQL 条件模板字段除外）。

    错误信息只报变量名，绝不打印变量值（值通常是密码）。
    """
    env = os.environ if env is None else env

    def _sub(match) -> str:  # 3.7 兼容：不加 re.Match 注解（re.Match 是 3.8+ 才有的属性）
        name, default = match.group(1), match.group(2)
        if name in env and env[name] != "":
            return env[name]
        if default is not None:
            return default
        raise ConfigError(f"环境变量 {name} 未设置（可写成 ${{{name}:-默认值}}，或在环境中 export {name}）")

    def _walk(node: Any, key: Union[str, None] = None) -> Any:
        if key in _TEMPLATE_KEYS:
            return node
        if isinstance(node, str):
            return _ENV_PATTERN.sub(_sub, node)
        if isinstance(node, dict):
            return {k: _walk(v, k) for k, v in node.items()}
        if isinstance(node, list):
            return [_walk(v, None) for v in node]
        return node

    return _walk(value)


def load_yaml(path: str, env: Union[Dict[str, str], None] = None) -> dict:
    try:
        with open(path, "r", encoding="utf-8") as fh:
            raw = yaml.safe_load(fh) or {}
    except FileNotFoundError as exc:
        raise ConfigError(f"配置文件不存在: {path}") from exc
    except yaml.YAMLError as exc:
        raise ConfigError(f"YAML 解析失败: {path}: {exc}") from exc
    if not isinstance(raw, dict):
        raise ConfigError(f"配置文件顶层应为映射: {path}")
    return raw


def _as_list(value: Any) -> list:
    if value is None:
        return []
    if isinstance(value, str):
        return [v.strip() for v in value.split(",") if v.strip()]
    return list(value)


def normalize_config(raw: dict, env: Union[Dict[str, str], None] = None) -> dict:
    """把任意一种写法的配置规范化为 {sources, targets, tasks, alert, log}。"""
    if not isinstance(raw, dict):
        raise ConfigError("配置必须为映射类型")
    data = expand_env(raw, env)

    # ---- 写法 1：source / target / sync 单任务
    if "source" in data or "target" in data:
        if not isinstance(data.get("source"), dict) or not isinstance(data.get("target"), dict):
            raise ConfigError("单任务配置需要同时提供 source 与 target 两个映射")
        sync = dict(data.get("sync") or {})
        task = {"name": sync.pop("name", None) or data.get("name") or "default",
                "source": "source", "target": "target"}
        task.update(sync)
        for key in ("table", "target_table", "org_code"):
            if key in data and key not in task:
                task[key] = data[key]
        return {
            "sources": {"source": data["source"]},
            "targets": {"target": data["target"]},
            "defaults": {},
            "tasks": [task],
            "alert": data.get("alert") or {},
            "log": data.get("log") or {},
        }

    # ---- 写法 2：sources / targets / tasks
    if not isinstance(data.get("sources"), dict) or not isinstance(data.get("targets"), dict):
        raise ConfigError("配置需要 sources 与 targets（或使用 source/target 单任务写法）")
    tasks = data.get("tasks")
    if not isinstance(tasks, list) or not tasks:
        raise ConfigError("配置缺少 tasks 列表")
    return {
        "sources": data["sources"],
        "targets": data["targets"],
        "defaults": data.get("defaults") or {},
        "tasks": tasks,
        "alert": data.get("alert") or {},
        "log": data.get("log") or {},
    }


def merge_sync_config(*layers: Union[dict, None]) -> dict:
    """合并 sync 配置：DEFAULT_SYNC <- layers...（dict 类型子项做浅合并）。"""
    merged = copy.deepcopy(DEFAULT_SYNC)
    for layer in layers:
        for k, v in (layer or {}).items():
            if k in ("retry", "column_mapping", "extra_columns") and isinstance(v, dict):
                merged[k] = {**merged.get(k, {}), **v}
            else:
                merged[k] = v
    return merged


@dataclass
class TaskSpec:
    """一个已解析、可直接执行的同步任务。"""

    name: str
    source: dict
    target: dict
    table: str
    target_table: str
    org_code: Union[str, None]
    vars: Dict[str, Any]
    sync: dict
    alert: dict
    source_schema: Union[str, None] = None
    target_schema: Union[str, None] = None
    raw: dict = field(default_factory=dict, repr=False)

    def describe(self) -> str:
        return f"{self.name} ({self.source['type']}:{self.table} -> {self.target['type']}:{self.target_table}, org={self.org_code})"


def _validate_conn(section: str, conn: dict, allowed_types: Tuple[str, ...]) -> None:
    if not isinstance(conn, dict):
        raise ConfigError(f"{section} 应为映射")
    ctype = str(conn.get("type", "")).lower()
    if ctype not in allowed_types:
        raise ConfigError(f"{section}.type 不支持: {conn.get('type')!r}（可选: {', '.join(allowed_types)}）")
    for key in ("user", "password"):
        if key not in conn:
            raise ConfigError(f"{section}.{key} 不能为空")
    if ctype == "oracle":
        if not (conn.get("service_name") or conn.get("sid") or conn.get("dsn")):
            raise ConfigError(f"{section} 为 Oracle 时需要 service_name / sid / dsn 之一")
    else:
        if not conn.get("database"):
            raise ConfigError(f"{section} 缺少 database")
        if not conn.get("host"):
            raise ConfigError(f"{section} 缺少 host")


def _validate_sync(sync: dict, context: str) -> None:
    mode = sync["mode"]
    if mode not in ("insert", "upsert", "replace"):
        raise ConfigError(f"{context}: mode 不支持 {mode!r}（可选 insert / upsert / replace）")
    try:
        sync["batch_size"] = int(sync["batch_size"])
    except (TypeError, ValueError) as exc:
        raise ConfigError(f"{context}: batch_size 必须为正整数") from exc
    if sync["batch_size"] <= 0:
        raise ConfigError(f"{context}: batch_size 必须为正整数")
    sync["primary_key"] = _as_list(sync.get("primary_key"))
    sync["upsert_key"] = _as_list(sync.get("upsert_key")) or None  # None = 由 primary_key 经字段映射推导
    sync["exclude_columns"] = _as_list(sync.get("exclude_columns"))
    sync["auto_increment_columns"] = _as_list(sync.get("auto_increment_columns"))
    sync["filters"] = _as_list(sync.get("filters"))
    if sync.get("update_columns") is not None:
        sync["update_columns"] = _as_list(sync.get("update_columns"))
    if mode == "upsert" and not (sync["upsert_key"] or sync["primary_key"]):
        raise ConfigError(f"{context}: upsert 模式必须指定 primary_key（或 upsert_key）")
    if mode == "replace" and not sync.get("replace_where") and not sync.get("truncate"):
        raise ConfigError(f"{context}: replace 模式需要 replace_where（按条件删除）或显式 truncate: true")
    if sync["on_batch_failure"] not in ("abort", "skip"):
        raise ConfigError(f"{context}: on_batch_failure 只能为 abort 或 skip")
    retry = sync.get("retry") or {}
    if not isinstance(retry, dict):
        raise ConfigError(f"{context}: retry 应为映射")
    retry.setdefault("max_attempts", 3)
    retry.setdefault("backoff_seconds", 5)
    if int(retry["max_attempts"]) < 1:
        raise ConfigError(f"{context}: retry.max_attempts 至少为 1")
    if not isinstance(sync.get("column_mapping"), dict):
        raise ConfigError(f"{context}: column_mapping 应为 {{目标列: 源列}} 映射")
    if not isinstance(sync.get("extra_columns"), dict):
        raise ConfigError(f"{context}: extra_columns 应为映射")
    if sync.get("max_rows_per_statement") is not None:
        sync["max_rows_per_statement"] = int(sync["max_rows_per_statement"])
    if sync.get("where_template") is not None and sync.get("where") is None:
        sync["where"] = sync.pop("where_template")


def _resolve_conn(ref: Any, pool: dict, kind: str) -> dict:
    if isinstance(ref, dict):
        return ref
    if isinstance(ref, str) and ref in pool:
        return pool[ref]
    raise ConfigError(f"未找到{kind}定义: {ref!r}（可用: {', '.join(pool) or '无'}）")


def resolve_tasks(cfg: dict, only: Union[List[str], None] = None, overrides: Union[dict, None] = None) -> List[TaskSpec]:
    """把规范化配置解析为 TaskSpec 列表。"""
    overrides = {k: v for k, v in (overrides or {}).items() if v is not None}
    specs: List[TaskSpec] = []
    for idx, raw_task in enumerate(cfg["tasks"]):
        if not isinstance(raw_task, dict):
            raise ConfigError(f"tasks[{idx}] 应为映射")
        ctx = f"tasks[{idx}]({raw_task.get('name') or raw_task.get('table') or '?'})"
        source = _resolve_conn(raw_task.get("source"), cfg["sources"], "源库 source")
        target = _resolve_conn(raw_task.get("target"), cfg["targets"], "目标库 target")
        _validate_conn(f"{ctx}.source", source, SOURCE_TYPES)
        _validate_conn(f"{ctx}.target", target, TARGET_TYPES)

        sync_layers = [{k: v for k, v in raw_task.items() if k not in _TASK_META_KEYS}]
        sync = merge_sync_config(cfg.get("defaults"), *sync_layers)
        # table / org_code 等任务元信息也可能写在 defaults 里，依次取
        defaults = cfg.get("defaults") or {}
        table = overrides.get("table") or raw_task.get("table") or sync.pop("table", None)
        target_table = (
            overrides.get("target_table")
            or raw_task.get("target_table")
            or sync.pop("target_table", None)
            or table
        )
        if not table:
            raise ConfigError(f"{ctx}: 缺少 table（可在任务里写 table，或命令行传 --table）")
        org_code = overrides.get("org_code")
        if org_code is None:
            org_code = raw_task.get("org_code")
        if org_code is None:
            org_code = sync.pop("org_code", None)
        if org_code is None and "org_code" in defaults and "org_code" not in overrides:
            org_code = defaults.get("org_code")
        org_code = None if org_code is None else str(org_code)
        # 命令行覆盖同步参数
        for key in ("mode", "batch_size", "resume"):
            if key in overrides:
                sync[key] = overrides[key]
        if overrides.get("fresh"):
            sync["resume"] = False
        _validate_sync(sync, ctx)

        variables: Dict[str, Any] = {}
        variables.update(sync.pop("vars", None) or {})
        if org_code is not None:
            variables["org_code"] = org_code
        name = str(raw_task.get("name") or f"{table}" + (f"_{org_code}" if org_code else ""))
        if only and name not in only and table not in only:
            continue
        alert_override = raw_task.get("alert")
        alert = copy.deepcopy(cfg.get("alert") or {})
        if isinstance(alert_override, dict):
            email = {**(alert.get("email") or {}), **(alert_override.get("email") or {})}
            alert = {**alert, **alert_override, "email": email}
        elif alert_override is False:
            alert["enabled"] = False
        specs.append(
            TaskSpec(
                name=name,
                source=copy.deepcopy(source),
                target=copy.deepcopy(target),
                table=str(table),
                target_table=str(target_table),
                org_code=org_code,
                vars=variables,
                sync=sync,
                alert=alert,
                source_schema=source.get("schema") or source.get("owner"),
                target_schema=target.get("schema"),
                raw=raw_task,
            )
        )
    if only and not specs:
        names = [str(t.get("name") or t.get("table")) for t in cfg["tasks"]]
        raise ConfigError(f"未匹配到任务: {only}（可用任务: {', '.join(names)}）")
    if overrides.get("table") and len(cfg["tasks"]) > 1:
        raise ConfigError("--table 只能用于单任务配置；多任务配置请用 --task 选择或在 tasks 中修改 table")
    return specs


def build_config(
    config: Union[dict, None] = None,
    source_config: Union[dict, None] = None,
    target_config: Union[dict, None] = None,
    sync_config: Union[dict, None] = None,
    alert_config: Union[dict, None] = None,
    env: Union[Dict[str, str], None] = None,
) -> dict:
    """供 Python API 使用：把参数组装成规范化配置。"""
    if config is not None:
        raw = copy.deepcopy(config)
    elif source_config is not None or target_config is not None:
        if not source_config or not target_config:
            raise ConfigError("source_config 与 target_config 需要同时提供")
        raw = {"source": source_config, "target": target_config, "sync": sync_config or {}}
        if alert_config is not None:
            raw["alert"] = alert_config
    else:
        raise ConfigError("需要提供 config，或同时提供 source_config 与 target_config")
    return normalize_config(raw, env)
