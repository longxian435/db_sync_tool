"""纯单元测试（不需要数据库）：模板编译、环境变量展开、配置解析、字段映射计划。"""
import os
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from adapters.base import TargetColumn  # noqa: E402
from config import (  # noqa: E402
    ConfigError,
    expand_env,
    normalize_config,
    resolve_tasks,
)
from engine import SchemaError, SchemaValidator, SyncEngine, compile_template  # noqa: E402


def mysql_ph(n):
    return "%s"


def pg_ph(n):
    return f"${n}"


# ---------------------------------------------------------------- 模板编译
def test_template_various_forms_become_bind_params():
    vars_ = {"org_code": "1001", "run_dt": "2026-01-01"}
    for tpl in ["ORG_CODE = ${org_code}", "ORG_CODE = $org_code", "ORG_CODE = '{org_code}'", "ORG_CODE = '${org_code}'"]:
        sql, params = compile_template(tpl, vars_, mysql_ph)
        assert sql == "ORG_CODE = %s", tpl
        assert params == ["1001"], tpl


def test_template_multiple_vars_placeholder_numbering():
    sql, params = compile_template("A = ${a} AND B = ${b} AND C = 'x'", {"a": 1, "b": 2}, pg_ph)
    assert sql == "A = $1 AND B = $2 AND C = 'x'"
    assert params == [1, 2]


def test_template_unknown_var_left_untouched():
    sql, params = compile_template("X = ${nope}", {}, mysql_ph)
    assert sql == "X = ${nope}" and params == []


def test_template_blocks_sql_injection():
    # 变量值里的引号/注释不会进入 SQL 文本
    sql, params = compile_template("ORG_CODE = ${org_code}", {"org_code": "1001' OR '1'='1"}, mysql_ph)
    assert sql == "ORG_CODE = %s"
    assert params == ["1001' OR '1'='1"]


def test_template_quoted_literal_not_confused_with_param():
    sql, params = compile_template("NAME = 'abc' AND ORG_CODE = '{org_code}'", {"org_code": "9"}, mysql_ph)
    assert sql == "NAME = 'abc' AND ORG_CODE = %s" and params == ["9"]


# ---------------------------------------------------------------- 环境变量
def test_env_expand_variants(monkeypatch):
    monkeypatch.setenv("PW", "s3cret")
    assert expand_env("${PW}") == "s3cret"
    assert expand_env("${MISSING:-fallback}") == "fallback"
    assert expand_env({"a": ["${PW}", 1, None]}) == {"a": ["s3cret", 1, None]}
    with pytest.raises(ConfigError):
        expand_env("${DEFINITELY_MISSING_VAR}")


def test_env_expand_skips_sql_template_keys():
    # where / filters 里的 ${org_code} 是任务变量，不能在加载阶段被当成环境变量报错
    raw = {
        "source": {"type": "mysql", "host": "h", "database": "d", "user": "u", "password": "${PW:-x}"},
        "target": {"type": "mysql", "host": "h", "database": "d", "user": "u", "password": "${PW:-x}"},
        "sync": {"table": "T", "where": "ORG_CODE = ${org_code}", "filters": ["DT >= ${run_dt}"], "replace_where": "ORG = ${org_code}"},
    }
    cfg = normalize_config(raw, env={})
    assert cfg["tasks"][0]["where"] == "ORG_CODE = ${org_code}"
    assert cfg["tasks"][0]["filters"] == ["DT >= ${run_dt}"]


# ---------------------------------------------------------------- 配置解析
def _conn(t="mysql"):
    return {"type": t, "host": "h", "port": 1, "database": "d", "user": "u", "password": "p"}


def test_single_task_config_with_mapping_and_extras():
    raw = {
        "source": {**_conn("oracle"), "service_name": "ORCL"},  # 3.7 兼容：不用 dict | dict（3.9+）
        "target": _conn("mysql"),
        "sync": {
            "table": "ORG_INFO", "org_code": "1001", "primary_key": "ID", "where": "ORG_CODE = ${org_code}",
            "column_mapping": {"inst_cde": "MULTI_TENANCY_ID"}, "extra_columns": {"run_dt": "$run_dt"},
            "auto_increment_columns": ["action_id"],
        },
    }
    cfg = normalize_config(raw, env={})
    specs = resolve_tasks(cfg)
    assert len(specs) == 1
    s = specs[0]
    assert s.table == "ORG_INFO" and s.target_table == "ORG_INFO"
    assert s.sync["primary_key"] == ["ID"]
    assert s.sync["upsert_key"] is None  # 由 primary_key 经映射推导
    assert s.vars["org_code"] == "1001"
    assert s.sync["column_mapping"] == {"inst_cde": "MULTI_TENANCY_ID"}
    assert s.sync["extra_columns"] == {"run_dt": "$run_dt"}


def test_defaults_merge_and_overrides():
    raw = {
        "sources": {"a": _conn()},
        "targets": {"b": _conn()},
        "defaults": {"batch_size": 2000, "auto_increment_columns": ["action_id"], "column_mapping": {"x": "y"}, "retry": {"max_attempts": 5}},
        "tasks": [
            {"name": "t1", "source": "a", "target": "b", "table": "T1", "primary_key": ["ID"], "batch_size": 500},
            {"name": "t2", "source": "a", "target": "b", "table": "T2", "primary_key": ["ID"], "column_mapping": {"z": "w"}, "retry": {"backoff_seconds": 1}},
        ],
    }
    specs = resolve_tasks(normalize_config(raw, env={}))
    t1, t2 = specs
    assert t1.sync["batch_size"] == 500 and t1.sync["max_attempts" if False else "retry"]["max_attempts"] == 5
    assert t1.sync["auto_increment_columns"] == ["action_id"]
    assert t1.sync["column_mapping"] == {"x": "y"}
    assert t2.sync["batch_size"] == 2000
    assert t2.sync["column_mapping"] == {"x": "y", "z": "w"}  # dict 合并
    assert t2.sync["retry"] == {"max_attempts": 5, "backoff_seconds": 1}


def test_validation_errors():
    base = {"source": _conn(), "target": _conn(), "sync": {"table": "T", "primary_key": ["ID"]}}
    # upsert 缺 primary_key
    bad = {**base, "sync": {"table": "T", "mode": "upsert"}}
    with pytest.raises(ConfigError):
        resolve_tasks(normalize_config(bad, env={}))
    # target 不支持 oracle
    bad2 = {**base, "target": {**_conn("oracle"), "service_name": "X"}}  # 3.7 兼容：不用 dict | dict（3.9+）
    with pytest.raises(ConfigError):
        resolve_tasks(normalize_config(bad2, env={}))
    # replace 需要 replace_where 或 truncate
    bad3 = {**base, "sync": {"table": "T", "mode": "replace", "primary_key": ["ID"]}}
    with pytest.raises(ConfigError):
        resolve_tasks(normalize_config(bad3, env={}))
    # Oracle 缺 service_name
    bad4 = {**base, "source": {"type": "oracle", "host": "h", "user": "u", "password": "p"}}
    with pytest.raises(ConfigError):
        resolve_tasks(normalize_config(bad4, env={}))
    # 未定义连接别名
    bad5 = {"sources": {}, "targets": {}, "tasks": [{"source": "x", "target": "y", "table": "T"}]}
    with pytest.raises(ConfigError):
        resolve_tasks(normalize_config(bad5, env={}))


# ---------------------------------------------------------------- 字段映射（schema 校验 / 列计划）
class FakeAdapter:
    db_type = "mysql"

    def __init__(self, columns, uniques=None):
        self._columns = columns
        self._uniques = uniques or []

    def get_columns(self, table, schema=None):
        return self._columns

    def get_unique_keys(self, table, schema=None):
        return self._uniques


def _cols(*specs):
    out = []
    for s in specs:
        parts = s.split(":")
        name = parts[0]
        extra = parts[1] if len(parts) > 1 else ""
        dtype = parts[2] if len(parts) > 2 else "varchar"
        out.append(TargetColumn(name=name, nullable=True, extra=extra, data_type=dtype))
    return out


def _spec(sync, target_columns=None, source_columns=None, uniques=None):
    src_cols = source_columns or _cols("ID:int", "ORG_CODE:varchar", "ORG_NAME:varchar", "MULTI_TENANCY_ID:varchar", "AMOUNT:decimal", "CREATE_TIME:datetime")
    tgt_cols = target_columns or _cols("action_id:auto_increment:int", "ID:int", "ORG_CODE:varchar", "ORG_NAME:varchar", "AMOUNT:decimal", "CREATE_TIME:datetime", "inst_cde:varchar", "run_dt:datetime")
    raw = {"source": _conn(), "target": _conn(), "sync": {"table": "T", "primary_key": ["ID"], **sync}}
    spec = resolve_tasks(normalize_config(raw, env={}))[0]
    src = FakeAdapter(src_cols, [["ID"]])
    tgt = FakeAdapter(tgt_cols, uniques if uniques is not None else [["ID"]])
    return spec, src, tgt


def test_mapping_plan_basic():
    spec, src, tgt = _spec({"column_mapping": {"inst_cde": "MULTI_TENANCY_ID"}, "extra_columns": {"run_dt": "$run_dt"}})
    plan = SchemaValidator(spec, src, tgt).resolve("RUN_DT")
    assert plan.source_cols == ["ID", "ORG_CODE", "ORG_NAME", "MULTI_TENANCY_ID", "AMOUNT", "CREATE_TIME"]
    assert plan.target_cols == ["ID", "ORG_CODE", "ORG_NAME", "inst_cde", "AMOUNT", "CREATE_TIME", "run_dt"]
    assert plan.constants == [None] * 6 + ["RUN_DT"]
    assert plan.upsert_key == ["ID"]
    assert plan.pk_source_idx == [0]
    assert "action_id" not in plan.target_cols  # 自增列自动跳过
    assert plan.update_columns == ["ORG_CODE", "ORG_NAME", "inst_cde", "AMOUNT", "CREATE_TIME", "run_dt"]


def test_mapping_plan_org_code_variable_filled_at_runtime():
    spec, src, tgt = _spec({"org_code": "1001", "extra_columns": {"inst_cde": "$org_code", "run_dt": "$run_dt"}})
    spec.vars["org_code"] = "1001"
    plan = SchemaValidator(spec, src, tgt).resolve("RUN_DT")
    eng = SyncEngine(spec, src, tgt)
    eng._inject_runtime_constants(plan, {"org_code": "1001", "run_dt": "RUN_DT"})
    tail = dict(zip(plan.target_cols[len(plan.source_cols):], plan.constants[len(plan.source_cols):]))
    assert tail == {"inst_cde": "1001", "run_dt": "RUN_DT"}


def test_mapping_detects_missing_required_target_column():
    # 目标表多一个非空且无默认值的列，未配置来源 -> 报错
    tgt_cols = _cols("action_id:auto_increment:int", "ID:int", "inst_cde:varchar*notnull".replace("*notnull", ""))
    tgt_cols[2].nullable = False
    spec, src, tgt = _spec({}, target_columns=tgt_cols)
    with pytest.raises(SchemaError, match="inst_cde"):
        SchemaValidator(spec, src, tgt).resolve("RUN_DT")


def test_mapping_detects_unknown_columns_in_config():
    spec, src, tgt = _spec({"column_mapping": {"nope": "MULTI_TENANCY_ID"}})
    with pytest.raises(SchemaError):
        SchemaValidator(spec, src, tgt).resolve("RUN_DT")
    spec, src, tgt = _spec({"column_mapping": {"inst_cde": "NOPE"}})
    with pytest.raises(SchemaError):
        SchemaValidator(spec, src, tgt).resolve("RUN_DT")
    spec, src, tgt = _spec({"extra_columns": {"nope": 1}})
    with pytest.raises(SchemaError):
        SchemaValidator(spec, src, tgt).resolve("RUN_DT")


def test_mapping_detects_missing_unique_index():
    spec, src, tgt = _spec({"column_mapping": {"inst_cde": "MULTI_TENANCY_ID"}}, uniques=[["ORG_CODE"]])
    with pytest.raises(SchemaError, match="唯一索引"):
        SchemaValidator(spec, src, tgt).resolve("RUN_DT")
    # 显式跳过校验
    spec.sync["skip_schema_check"] = True
    SchemaValidator(spec, src, tgt).resolve("RUN_DT")


def test_upsert_key_follows_column_mapping():
    # 源主键 ID 被映射到目标列 biz_id，则冲突键应推导为 biz_id
    tgt_cols = _cols("action_id:auto_increment:int", "biz_id:int", "inst_cde:varchar")
    src_cols = _cols("ID:int", "MULTI_TENANCY_ID:varchar")
    spec, src, tgt = _spec({"column_mapping": {"biz_id": "ID", "inst_cde": "MULTI_TENANCY_ID"}}, source_columns=src_cols, target_columns=tgt_cols, uniques=[["biz_id"]])
    plan = SchemaValidator(spec, src, tgt).resolve("RUN_DT")
    assert plan.upsert_key == ["biz_id"]
    assert plan.update_columns == ["inst_cde"]


def test_virtual_generated_source_column_is_skipped():
    src_cols = _cols("ID:int", "ORG_NAME", "FULL_NAME:generated:varchar")
    tgt_cols = _cols("action_id:auto_increment:int", "ID:int", "ORG_NAME:varchar", "inst_cde:varchar")
    spec, src, tgt = _spec({"extra_columns": {"inst_cde": "X"}}, source_columns=src_cols, target_columns=tgt_cols)
    plan = SchemaValidator(spec, src, tgt).resolve("RUN_DT")
    assert "FULL_NAME" not in plan.source_cols
    assert plan.target_cols == ["ID", "ORG_NAME", "inst_cde"]


def test_pk_kinds_for_date_and_number():
    src_cols = _cols("DT:datetime:date", "N:number:number")
    tgt_cols = _cols("DT:datetime:date", "N:number:number")
    spec, src, tgt = _spec({"primary_key": ["DT", "N"], "upsert_key": ["DT", "N"]}, source_columns=src_cols, target_columns=tgt_cols, uniques=[["DT", "N"]])
    plan = SchemaValidator(spec, src, tgt).resolve("RUN_DT")
    assert plan.pk_kinds == ["date", "int"]


def test_target_rows_appends_constants():
    spec, src, tgt = _spec({"column_mapping": {"inst_cde": "MULTI_TENANCY_ID"}, "extra_columns": {"run_dt": "D"}})
    plan = SchemaValidator(spec, src, tgt).resolve("D")
    rows = [(1, "1001", "A", "T1", 1, None), (2, "1001", "B", None, 2, None)]
    out = SyncEngine._build_target_rows(plan, rows)
    assert out[0] == (1, "1001", "A", "T1", 1, None, "D")
    assert out[1][3] is None


# ---------------------------------------------------------------- env 文件加载
def test_load_env_file_literal_values_and_no_override(tmp_path, monkeypatch):
    from sync_tool import load_env_file

    env_file = tmp_path / "env"
    env_file.write_text(
        "# comment\n"
        "UT_PW_A=p$ss`w!rd 123\n"
        "export UT_PW_B=\"  spaced  \"\n"
        "UT_PW_C='single'\n"
        "UT_PW_D=plain#hash\n"
        "UT_PW_E=${NOT_EXPANDED}\n"
        "\n"
        "NO_EQUALS_LINE\n",
        encoding="utf-8",
    )
    for k in ("UT_PW_A", "UT_PW_B", "UT_PW_C", "UT_PW_D", "UT_PW_E"):
        monkeypatch.delenv(k, raising=False)
    monkeypatch.setenv("UT_PW_A", "from-shell")
    load_env_file(str(env_file))
    assert os.environ["UT_PW_A"] == "from-shell"      # setdefault：不覆盖已有环境变量
    assert os.environ["UT_PW_B"] == "  spaced  "      # 引号只去掉一层，内部空格保留
    assert os.environ["UT_PW_C"] == "single"
    assert os.environ["UT_PW_D"] == "plain#hash"      # 行内 # 不是注释
    assert os.environ["UT_PW_E"] == "${NOT_EXPANDED}"  # 不做变量展开
    assert load_env_file(None) is None


def test_load_env_file_rejects_bad_key(tmp_path):
    from sync_tool import load_env_file

    env_file = tmp_path / "env"
    env_file.write_text("1BAD=value\n", encoding="utf-8")
    with pytest.raises(ConfigError):
        load_env_file(str(env_file))


# ---------------------------------------------------------------- where 模板列名解析（PG 大小写）
def test_resolve_template_columns_case_insensitive():
    from engine import resolve_template_columns

    pg_quote = lambda n: '"' + n + '"'
    cols = ["id", "org_code", "org_name"]
    # 裸列名大小写不符 -> 替换为带引用符号的实际列名
    out = resolve_template_columns("ORG_CODE = ${org_code}", cols, pg_quote)
    assert out == '"org_code" = ${org_code}'
    # 字符串字面量、变量、函数、双引号标识符、SQL 关键字、已有实际列名都不动
    assert resolve_template_columns("NAME = 'ORG_CODE' AND org_code = ${org_code}", cols, pg_quote) == "NAME = 'ORG_CODE' AND \"org_code\" = ${org_code}"
    assert resolve_template_columns('"ORG_CODE" = ${org_code}', cols, pg_quote) == '"ORG_CODE" = ${org_code}'
    assert resolve_template_columns("UPPER(org_name) IS NOT NULL", cols, pg_quote) == "UPPER(\"org_name\") IS NOT NULL"
    assert resolve_template_columns("ORG_CODE IS NOT NULL AND ID > 0", cols, pg_quote) == '"org_code" IS NOT NULL AND "id" > 0'
    # 列名大小写匹配时等值于原样
    assert resolve_template_columns("org_code = ${org_code}", cols, pg_quote) == '"org_code" = ${org_code}'
    # MySQL 反引号引用
    assert resolve_template_columns("ID = 1", cols, lambda n: f"`{n}`") == "`id` = 1"
    # 引号内 ${var} 仍由 compile_template 处理：先解析列再编译，字符串内的 ${org_code} 保留给 compile_template
    from engine import compile_template
    tpl = resolve_template_columns("ORG_CODE = '${org_code}'", cols, pg_quote)
    sql, params = compile_template(tpl, {"org_code": "1001"}, lambda n: "%s")
    assert sql == '"org_code" = %s' and params == ["1001"]
