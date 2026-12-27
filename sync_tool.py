"""数据库同步工具 主入口 + DBSyncTool 工具类。

命令行::

    python sync_tool.py --table ORG_INFO --org-code 1001 --primary-key ID --config config.yaml
    python sync_tool.py --config config.yaml --task org_info_1001
    python sync_tool.py --config config.yaml --all
    python sync_tool.py --list-tasks --config config.yaml

Python::

    from sync_tool import DBSyncTool

    tool = DBSyncTool(source_config={...}, target_config={...}, sync_config={...})
    result = tool.sync(table="ORG_INFO", org_code="1001")
"""


import argparse
import copy
import json
import logging
import logging.handlers
import os
import sys
from pathlib import Path

# 允许通过 `python db_sync_tool/sync_tool.py` 或 `cd db_sync_tool && python sync_tool.py` 运行
_PKG_DIR = Path(__file__).resolve().parent
if str(_PKG_DIR) not in sys.path:
    sys.path.insert(0, str(_PKG_DIR))

from adapters import SyncError, create_adapter  # noqa: E402
from alerting import AlertConfig, EmailAlerter, notify_failure, notify_success  # noqa: E402
from config import (  # noqa: E402
    ConfigError,
    DEFAULT_LOG,
    TaskSpec,
    build_config,
    load_yaml,
    normalize_config,
    resolve_tasks,
)
from engine import SyncEngine, SyncResult  # noqa: E402
from typing import Dict, List, Tuple, Union

__all__ = ["DBSyncTool", "TaskSpec", "SyncResult", "load_env_file", "main"]
__version__ = "1.0.0"

LOGGER_NAME = "db_sync_tool"


# ---------------------------------------------------------------------------- 日志
def setup_logging(cfg: Union[dict, None] = None, logfile: Union[str, None] = None, force_dir: bool = True) -> logging.Logger:
    """配置日志：控制台 + 按大小滚动的文件；可选手写 JSON 行日志。"""
    log_cfg = {**DEFAULT_LOG, **(cfg or {})}
    logger = logging.getLogger(LOGGER_NAME)
    logger.setLevel(str(log_cfg.get("level", "INFO")).upper())
    for h in list(logger.handlers):
        logger.removeHandler(h)
        try:
            h.close()
        except Exception:  # noqa: BLE001
            pass
    fmt = logging.Formatter(
        "%(asctime)s %(levelname)-7s %(name)s: %(message)s", datefmt="%Y-%m-%d %H:%M:%S"
    )
    fmt_json = logging.Formatter("%(message)s")

    class _JsonFormatter(logging.Formatter):
        def format(self, record: logging.LogRecord) -> str:
            return json.dumps(
                {
                    "time": self.formatTime(record, "%Y-%m-%d %H:%M:%S"),
                    "level": record.levelname,
                    "logger": record.name,
                    "message": record.getMessage(),
                    **({"exc": self.formatException(record.exc_info)} if record.exc_info else {}),
                },
                ensure_ascii=False,
            )

    console = logging.StreamHandler(sys.stdout)
    console.setFormatter(fmt)
    console.setLevel(str(log_cfg.get("level", "INFO")).upper())
    logger.addHandler(console)

    for handler in logger.handlers:
        pass
    if log_cfg.get("dir") or logfile:
        log_dir = Path(log_cfg.get("dir") or "logs")
        if not log_dir.is_absolute():
            log_dir = _PKG_DIR / log_dir
        try:
            if force_dir:
                log_dir.mkdir(parents=True, exist_ok=True)
        except OSError:
            log_dir = None
        if log_dir is not None and os.access(log_dir, os.W_OK):
            path = Path(logfile) if logfile else log_dir / "sync_tool.log"
            if not path.is_absolute():
                path = _PKG_DIR / path
            fh = logging.handlers.RotatingFileHandler(
                path,
                maxBytes=int(log_cfg.get("max_bytes", 10 * 1024 * 1024)),
                backupCount=int(log_cfg.get("backup_count", 7)),
                encoding="utf-8",
            )
            fh.setFormatter(_JsonFormatter() if log_cfg.get("json") else fmt)
            fh.setLevel(str(log_cfg.get("level", "INFO")).upper())
            logger.addHandler(fh)
    logger.propagate = False
    return logger


# ---------------------------------------------------------------------------- 工具类
class DBSyncTool:
    """数据库同步工具类。

    两种用法：
    1) 传配置文件路径或已加载的配置 dict::

        tool = DBSyncTool(config="config.yaml")          # 取第一个任务
        tool = DBSyncTool(config="config.yaml", task="org_info_1001")

    2) 传连接配置::

        tool = DBSyncTool(source_config={...}, target_config={...}, sync_config={...})
        tool.sync(table="ORG_INFO", org_code="1001", primary_key=["ID"])
    """

    def __init__(
        self,
        config: Union[str, dict, None] = None,
        task: Union[str, None] = None,
        source_config: Union[dict, None] = None,
        target_config: Union[dict, None] = None,
        sync_config: Union[dict, None] = None,
        alert_config: Union[dict, None] = None,
        env: Union[Dict[str, str], None] = None,
    ):
        self._source_config = source_config
        self._target_config = target_config
        self._sync_config = sync_config
        self._alert_config = alert_config
        self._env = env
        self._normalized: Union[dict, None] = None
        self._selected_task = task
        self._extra_overrides: dict = {}

        if config is not None:
            if isinstance(config, str):
                raw = load_yaml(config)
            elif isinstance(config, dict):
                raw = copy.deepcopy(config)
            else:
                raise ConfigError("config 参数应为文件路径或 dict")
            self._normalized = normalize_config(raw, env)
        elif source_config is None and target_config is None:
            raise ConfigError("需要提供 config，或同时提供 source_config 与 target_config")

    @classmethod
    def from_normalized(cls, normalized: dict, task: Union[str, None] = None) -> "DBSyncTool":
        """用已展开变量、已规范化的配置构造（CLI 内部使用）。"""
        tool = cls.__new__(cls)
        tool._source_config = tool._target_config = tool._sync_config = tool._alert_config = None
        tool._env = None
        tool._normalized = normalized
        tool._selected_task = task
        tool._extra_overrides = {}
        return tool

    # ---- 配置解析
    def _config_for_sync(self, overrides: Union[dict, None]) -> Tuple[dict, List[TaskSpec]]:
        overrides = overrides or {}
        if self._normalized is not None:
            cfg = self._normalized
        else:
            cfg = build_config(
                source_config=self._source_config,
                target_config=self._target_config,
                sync_config=self._sync_config,
                alert_config=self._alert_config,
                env=self._env,
            )
        only = overrides.get("task")
        if only is not None:
            only = [only] if isinstance(only, str) else list(only)
        elif self._selected_task and overrides.get("table") is None:
            only = [self._selected_task]
        specs = resolve_tasks(
            cfg,
            only=only,
            overrides={"table": overrides.get("table"), "target_table": overrides.get("target_table")},
        )
        org_code_override = overrides.get("org_code")
        for s in specs:
            if org_code_override is not None:
                # 命令行/Python API 显式给了 org_code：覆盖任务的 org_code
                s.org_code = str(org_code_override)
                s.vars["org_code"] = s.org_code
            elif s.org_code is not None:
                # 否则任务自己的 org_code 必须可被 where 模板引用（update table/where 时任务对象可能是新解析的）
                s.vars["org_code"] = s.org_code
            self._apply_runtime_overrides(s, overrides)
        return cfg, specs

    @staticmethod
    def _apply_runtime_overrides(spec: TaskSpec, overrides: dict) -> None:
        if overrides.get("mode"):
            spec.sync["mode"] = overrides["mode"]
        if overrides.get("batch_size"):
            spec.sync["batch_size"] = int(overrides["batch_size"])
        if overrides.get("primary_key"):
            pk = overrides["primary_key"]
            spec.sync["primary_key"] = [v.strip() for v in pk.split(",")] if isinstance(pk, str) else list(pk)
        if overrides.get("where") is not None:
            spec.sync["where"] = overrides["where"]
        if overrides.get("resume") is False or overrides.get("fresh"):
            spec.sync["resume"] = False
        if overrides.get("resume") is True:
            spec.sync["resume"] = True
        if overrides.get("on_batch_failure"):
            spec.sync["on_batch_failure"] = overrides["on_batch_failure"]
        # 重新校验简单约束
        mode = spec.sync["mode"]
        if mode == "upsert" and not (spec.sync.get("upsert_key") or spec.sync["primary_key"]):
            raise ConfigError(f"{spec.name}: upsert 模式必须指定 primary_key")
        if int(spec.sync["batch_size"]) <= 0:
            raise ConfigError(f"{spec.name}: batch_size 必须为正整数")

    # ---- 执行同步
    def sync(
        self,
        table: Union[str, None] = None,
        org_code: Union[str, None] = None,
        target_table: Union[str, None] = None,
        mode: Union[str, None] = None,
        batch_size: Union[int, None] = None,
        primary_key: Union[str, List[str], None] = None,
        where: Union[str, None] = None,
        fresh: bool = False,
        resume: Union[bool, None] = None,
        task: Union[str, None] = None,
    ) -> SyncResult:
        """执行一个同步任务（Python API）。返回 SyncResult；失败时抛 SyncError 子类。"""
        logger = logging.getLogger(LOGGER_NAME)
        if not logger.handlers:
            setup_logging({"dir": None})  # API 默认只输出到控制台
        overrides = {
            "table": table, "org_code": org_code, "target_table": target_table, "mode": mode,
            "batch_size": batch_size, "primary_key": primary_key, "where": where,
            "fresh": fresh, "resume": resume, "task": task,
        }
        _cfg, specs = self._config_for_sync(overrides)
        if len(specs) != 1:
            raise ConfigError(
                f"sync() 一次只能执行一个任务，当前匹配到 {len(specs)} 个；请用 sync_all() 或传 task=..."
            )
        results = self._run_specs(specs, _cfg)
        return results[0]

    def sync_all(self, task: Union[str, None] = None) -> List[SyncResult]:
        """执行配置中的全部任务（或 --task 选中的任务），单个失败不中断其余任务。失败时抛 SyncError。"""
        logger = logging.getLogger(LOGGER_NAME)
        if not logger.handlers:
            setup_logging({"dir": None})
        cfg, specs = self._config_for_sync({"task": task})
        results = self._run_specs(specs, cfg)
        return results

    def list_tasks(self, task: Union[str, None] = None) -> List[TaskSpec]:
        _cfg, specs = self._config_for_sync({"task": task})
        return specs

    # ---- 内部：按任务执行 + 告警
    def _run_specs(self, specs: List[TaskSpec], cfg: dict) -> List[SyncResult]:
        log = logging.getLogger(LOGGER_NAME)
        alerter = EmailAlerter(AlertConfig.from_dict(cfg.get("alert")))
        results: List[SyncResult] = []
        failures: List[str] = []
        for spec in specs:
            result = self._run_one(spec, alerter)
            results.append(result)
            if result.status != "success":
                failures.append(f"{spec.describe()}: {result.error}")
        if failures:
            raise SyncError("以下任务失败:\n  " + "\n  ".join(failures))
        log.info("全部 %d 个任务执行成功", len(results))
        return results

    def _run_one(self, spec: TaskSpec, alerter: EmailAlerter) -> SyncResult:
        log = logging.getLogger(LOGGER_NAME)
        log.info("=" * 78)
        log.info("开始同步任务: %s", spec.describe())
        source = None
        target = None
        try:
            source = create_adapter(spec.source)
            target = create_adapter(spec.target)
            source.connect()
            target.connect()
            source.ping()
            target.ping()
            # Oracle 表名大小写不敏感：解析为库中实际表名
            spec.table = source.resolve_table(spec.table)
            engine = SyncEngine(spec, source, target)
            result = engine.run()
            log.info(
                "任务成功: %s | 源 %d 行, 写入 %d 行, 批次 %d, 错误批次 %d, 耗时 %.1fs, run_dt=%s",
                spec.name, result.source_rows, result.written_rows, result.batches,
                result.error_batches, result.elapsed_seconds, result.run_dt,
            )
            if result.error_batches and spec.sync.get("on_batch_failure") == "skip":
                notify_success(
                    alerter, spec.describe(),
                    {"状态": "完成（有跳过批次）", "源行数": result.source_rows, "写入行数": result.written_rows,
                     "错误批次数": result.error_batches, "错误表": spec.sync.get("error_table"),
                     "耗时(秒)": result.elapsed_seconds, "run_dt": str(result.run_dt)},
                )
            return result
        except Exception as exc:  # noqa: BLE001 - 统一转为结果 + 告警
            msg = f"{type(exc).__name__}: {exc}"
            log.error("任务失败: %s: %s", spec.name, msg)
            if not isinstance(exc, (SyncError, ConfigError)):
                log.debug("异常详情", exc_info=True)
            notify_failure(
                alerter, spec.describe(), msg,
                {
                    "源库": f"{spec.source['type']} {spec.source.get('host', '')}:{spec.source.get('port', '')}",
                    "目标库": f"{spec.target['type']} {spec.target.get('host', '')}:{spec.target.get('port', '')}",
                    "表": f"{spec.table} -> {spec.target_table}",
                    "机构": spec.org_code or "(全部)",
                    "模式": spec.sync.get("mode"),
                    "提示": "如为断点续传任务，修复后重新执行同一命令即可从上次位点继续。",
                },
            )
            return SyncResult(
                task=spec.name, table=spec.table, target_table=spec.target_table,
                org_code=spec.org_code, mode=spec.sync.get("mode"), status="failed", error=msg,
            )
        finally:
            for adapter in (source, target):
                if adapter is not None:
                    try:
                        adapter.close()
                    except Exception:  # noqa: BLE001
                        pass


# ---------------------------------------------------------------------------- CLI
def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="sync_tool.py",
        description="数据库同步工具：Oracle / MySQL / PostgreSQL -> MySQL / PostgreSQL（keyset 分页 + upsert + 断点续传 + 邮件告警）",
    )
    p.add_argument("--config", default=str(_PKG_DIR / "config.yaml"), help="YAML 配置文件（默认 ./config.yaml）")
    p.add_argument("--task", action="append", help="只执行指定名称的任务（可重复）；多任务配置默认全部执行")
    p.add_argument("--all", action="store_true", help="执行配置中的全部任务")
    p.add_argument("--list-tasks", action="store_true", help="列出配置中的任务后退出")
    p.add_argument("--table", help="源表名（单任务配置时覆盖配置里的 table）")
    p.add_argument("--target-table", help="目标表名（默认同源表名）")
    p.add_argument("--org-code", help="机构编号（过滤源数据，并可用于 $org_code 写入 inst_cde）")
    p.add_argument("--primary-key", help="源端主键列，逗号分隔，例如 ID 或 ORG_CODE,ID")
    p.add_argument("--where", help="源端过滤条件模板，例如 \"ORG_CODE = ${org_code}\"（变量会编译为绑定参数）")
    p.add_argument("--mode", choices=["upsert", "insert", "replace"], help="同步模式")
    p.add_argument("--batch-size", type=int, help="每页/每批行数")
    p.add_argument("--fresh", action="store_true", help="忽略断点从头开始（成功后清理断点）")
    p.add_argument("--no-resume", action="store_true", help="本次不使用断点续传")
    p.add_argument("--on-batch-failure", choices=["abort", "skip"], help="批次失败重试耗尽后的处理")
    p.add_argument("--dry-run", action="store_true", help="只校验配置/连接/表结构与字段映射，不写入")
    p.add_argument("--env-file", help="从文件加载环境变量（每行 KEY=VALUE，用于注入密码）")
    p.add_argument("--log-file", help="日志文件路径（默认 logs/sync_tool.log）")
    p.add_argument("--no-log-file", action="store_true", help="只输出到控制台，不写日志文件")
    p.add_argument("--log-level", help="日志级别 DEBUG/INFO/WARNING/ERROR")
    p.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    return p


def load_env_file(path: Union[str, None]) -> None:
    """从 env 文件加载 KEY=VALUE 到 os.environ（只在同名变量尚未设置时写入）。

    与 shell 的 `. ./env` 不同，这里不做任何变量展开：密码里的 $、`、!、空格等原样保留，
    因此推荐始终用 --env-file ./env（或 Python 里调用本函数）而不是 source env 文件。
    """
    if not path:
        return
    with open(path, "r", encoding="utf-8") as fh:
        for lineno, raw in enumerate(fh, 1):
            line = raw.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, _, value = line.partition("=")
            key = key.strip()
            if key.startswith("export "):
                key = key[len("export "):].strip()
            if not key.isidentifier():
                raise ConfigError(f"env 文件第 {lineno} 行变量名无效: {key!r}")
            value = value.strip()
            if len(value) >= 2 and value[0] == value[-1] and value[0] in ("'", '"'):
                value = value[1:-1]
            os.environ.setdefault(key, value)


# 向后兼容旧名字
_load_env_file = load_env_file


def _overrides_from_args(args: argparse.Namespace) -> dict:
    ov = {
        "table": args.table,
        "target_table": args.target_table,
        "org_code": args.org_code,
        "primary_key": args.primary_key,
        "where": args.where,
        "mode": args.mode,
        "batch_size": args.batch_size,
        "on_batch_failure": args.on_batch_failure,
        "fresh": args.fresh,
    }
    if args.no_resume:
        ov["resume"] = False
    return ov


def main(argv: Union[List[str], None] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        _load_env_file(args.env_file)
    except OSError as exc:
        print(f"无法读取 env 文件: {exc}", file=sys.stderr)
        return 2

    log = logging.getLogger(LOGGER_NAME)
    try:
        raw_cfg = load_yaml(args.config)
        cfg = normalize_config(raw_cfg)
        log_cfg = {**DEFAULT_LOG, **(cfg.get("log") or {})}
        if args.log_level:
            log_cfg["level"] = args.log_level
        setup_logging(log_cfg, logfile=None if args.no_log_file else args.log_file)
        overrides = _overrides_from_args(args)

        if args.list_tasks:
            for i, t in enumerate(cfg["tasks"]):
                print(
                    f"{i + 1}. name={t.get('name') or t.get('table')} table={t.get('table')} "
                    f"source={t.get('source') if isinstance(t.get('source'), str) else t['source'].get('type')} "
                    f"target={t.get('target') if isinstance(t.get('target'), str) else t['target'].get('type')} "
                    f"org_code={t.get('org_code', '')}"
                )
            return 0

        only = args.task
        if not only and len(cfg["tasks"]) > 1 and not args.all and not args.table:
            if not args.dry_run:
                log.info("多任务配置：执行全部 %d 个任务（可用 --task 只跑指定任务，--all 显式声明）", len(cfg["tasks"]))
        specs = resolve_tasks(cfg, only=only, overrides=overrides)
    except (ConfigError, ValueError, OSError) as exc:
        print(f"配置错误: {exc}", file=sys.stderr)
        return 2

    log.info("DBSyncTool %s | 配置文件: %s | 任务数: %d", __version__, Path(args.config).resolve(), len(specs))
    tool = DBSyncTool.from_normalized(cfg)
    for spec in specs:
        tool._apply_runtime_overrides(spec, overrides)

    if args.dry_run:
        return _dry_run(specs, log)

    alerter = EmailAlerter(AlertConfig.from_dict(cfg.get("alert")))
    results: List[SyncResult] = []
    for spec in specs:
        results.append(tool._run_one(spec, alerter))

    # 汇总
    log.info("=" * 78)
    ok = sum(1 for r in results if r.status == "success")
    log.info("执行完成: 成功 %d, 失败 %d", ok, len(results) - ok)
    for r in results:
        if r.status == "success":
            log.info(
                "  [OK]   %s: 源 %d 行, 写入 %d 行, 错误批次 %d, 耗时 %.1fs",
                r.task, r.source_rows, r.written_rows, r.error_batches, r.elapsed_seconds,
            )
        else:
            log.error("  [FAIL] %s: %s", r.task, r.error)
    summary = {
        "total": len(results),
        "success": ok,
        "failed": len(results) - ok,
        "results": [r.to_dict() for r in results],
    }
    try:
        summary_path = _PKG_DIR / "logs" / "last_run_summary.json"
        if summary_path.parent.exists():
            summary_path.write_text(json.dumps(summary, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    except OSError:
        pass
    print(json.dumps(summary, ensure_ascii=False, default=str))
    return 0 if ok == len(results) else 1


def _dry_run(specs: List[TaskSpec], log: logging.Logger) -> int:
    """校验配置、连接、表结构与字段映射，不执行任何写入。"""
    from engine import SchemaValidator

    failed = 0
    for spec in specs:
        source = target = None
        try:
            source = create_adapter(spec.source)
            target = create_adapter(spec.target)
            source.connect()
            target.connect()
            spec.table = source.resolve_table(spec.table)
            run_dt = target.current_timestamp()
            plan = SchemaValidator(spec, source, target).resolve(run_dt)
            src_count = source.query(f"SELECT COUNT(*) FROM {source.qualified_table(spec.table)}")[1][0][0]
            log.info(
                "[DRY-RUN OK] %s\n  源列: %s\n  写入列: %s\n  主键(源): %s -> upsert键(目标): %s\n  更新列: %s\n  额外常量列: %s\n  源表总行数: %s",
                spec.describe(), plan.source_cols, plan.target_cols,
                spec.sync["primary_key"], plan.upsert_key, plan.update_columns,
                {c: v for c, v in zip(plan.target_cols[len(plan.source_cols):], plan.constants[len(plan.source_cols):])},
                src_count,
            )
        except Exception as exc:  # noqa: BLE001
            failed += 1
            log.error("[DRY-RUN FAIL] %s: %s: %s", spec.name, type(exc).__name__, exc)
        finally:
            for adapter in (source, target):
                if adapter is not None:
                    try:
                        adapter.close()
                    except Exception:  # noqa: BLE001
                        pass
    return 0 if failed == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
