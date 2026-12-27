"""集成测试：使用本机 MySQL / PostgreSQL 做真实同步。

连接信息通过环境变量提供（不可用时自动跳过）：
    SYNC_TEST_MYSQL="host=127.0.0.1;port=3306;user=root;password=***;database=sync_test"
    SYNC_TEST_PG="host=127.0.0.1;port=5432;user=postgres;password=***;database=sync_test"
测试会创建/清空库内的 t_ 前缀表，请勿指向生产库。
"""
import os
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from sync_tool import DBSyncTool, setup_logging  # noqa: E402


def _parse_dsn(text):
    if not text:
        return None
    out = {}
    for part in text.split(";"):
        if "=" in part:
            k, _, v = part.partition("=")
            out[k.strip()] = v.strip()
    for k in ("port",):
        if k in out:
            out[k] = int(out[k])
    return out


MYSQL = _parse_dsn(os.environ.get("SYNC_TEST_MYSQL"))
PG = _parse_dsn(os.environ.get("SYNC_TEST_PG"))


def _mysql_conn(db=None):
    import pymysql
    return pymysql.connect(
        host=MYSQL["host"], port=MYSQL["port"], user=MYSQL["user"], password=MYSQL["password"],
        database=db or MYSQL.get("database"), autocommit=True, charset="utf8mb4",
    )


def _pg_conn():
    import psycopg2
    return psycopg2.connect(
        host=PG["host"], port=PG["port"], user=PG["user"], password=PG["password"], dbname=PG.get("database")
    )


needs_mysql = pytest.mark.skipif(MYSQL is None, reason="SYNC_TEST_MYSQL 未设置")
needs_both = pytest.mark.skipif(MYSQL is None or PG is None, reason="需要 SYNC_TEST_MYSQL 与 SYNC_TEST_PG")


@pytest.fixture(scope="module", autouse=True)
def _logging():
    setup_logging({"dir": None, "level": "WARNING"})


@pytest.fixture()
def mysql_env():
    with _mysql_conn() as conn:
        cur = conn.cursor()
        cur.execute("DROP TABLE IF EXISTS t_org_src")
        cur.execute("DROP TABLE IF EXISTS t_org_tgt")
        cur.execute("DROP TABLE IF EXISTS t_pair_src")
        cur.execute("DROP TABLE IF EXISTS t_pair_tgt")
        cur.execute("DROP TABLE IF EXISTS _t_checkpoint")
        cur.execute("DROP TABLE IF EXISTS _t_error")
        cur.execute("""
            CREATE TABLE t_org_src (
              ID BIGINT NOT NULL, ORG_CODE VARCHAR(32) NOT NULL, ORG_NAME VARCHAR(100),
              MULTI_TENANCY_ID VARCHAR(32), AMOUNT DECIMAL(18,2), CREATE_TIME DATETIME, REMARK TEXT,
              PRIMARY KEY (ID)) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4""")
        cur.execute("""
            CREATE TABLE t_org_tgt (
              action_id BIGINT NOT NULL AUTO_INCREMENT, ID BIGINT NOT NULL, ORG_CODE VARCHAR(32) NOT NULL,
              ORG_NAME VARCHAR(100), AMOUNT DECIMAL(18,2), CREATE_TIME DATETIME, REMARK TEXT,
              inst_cde VARCHAR(32), run_dt DATETIME,
              PRIMARY KEY (action_id), UNIQUE KEY uk_id (ID)) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4""")
        rows = [
            (1, "1001", "Org A", "T-1001", 10.5, "2026-01-01 10:00:00", "r1"),
            (2, "1001", "Org B", "T-1001", 20.0, "2026-01-02 11:00:00", "r2"),
            (3, "1002", "Org C", "T-1002", 30.25, "2026-01-03 12:00:00", "r3"),
            (4, "1001", "Org D", None, 40.0, "2026-01-04 13:00:00", "r4"),
            (5, "1001", "Org E", "T-1001", 50.0, "2026-01-05 14:00:00", "r5"),
        ]
        cur.executemany("INSERT INTO t_org_src VALUES (%s,%s,%s,%s,%s,%s,%s)", rows)
    yield


def _src_cfg():
    return {"type": "mysql", **{k: MYSQL[k] for k in ("host", "port", "user", "password", "database")}}


def _sync_cfg(**over):
    base = {
        "mode": "upsert", "batch_size": 2, "primary_key": ["ID"],
        "where": "ORG_CODE = ${org_code}",
        "column_mapping": {"inst_cde": "MULTI_TENANCY_ID"},
        "extra_columns": {"run_dt": "$run_dt"},
        "auto_increment_columns": ["action_id"],
        "checkpoint_table": "_t_checkpoint", "error_table": "_t_error",
        "retry": {"max_attempts": 2, "backoff_seconds": 0},
    }
    base.update(over)
    return base


def _tool(**sync_over):
    return DBSyncTool(source_config=_src_cfg(), target_config=_src_cfg(), sync_config=_sync_cfg(**sync_over))


def _q(sql, params=None):
    conn = _mysql_conn()
    try:
        cur = conn.cursor()
        cur.execute(sql, params)
        return cur.fetchall()
    finally:
        conn.close()


@needs_mysql
def test_upsert_mapping_and_org_filter(mysql_env):
    res = _tool().sync(table="t_org_src", target_table="t_org_tgt", org_code="1001")
    assert res.status == "success" and res.source_rows == 4 and res.written_rows == 4 and res.batches == 2
    rows = _q("SELECT ID, ORG_NAME, inst_cde, run_dt FROM t_org_tgt ORDER BY ID")
    assert [r[0] for r in rows] == [1, 2, 4, 5]          # 机构 1002 的数据被过滤掉
    assert rows[0][1] == "Org A" and rows[0][2] == "T-1001"  # inst_cde <- MULTI_TENANCY_ID
    assert rows[2][2] is None                              # 源值为 NULL 保持 NULL
    assert all(r[3] == rows[0][3] for r in rows)           # 同一次任务 run_dt 一致
    # 自增主键由目标表生成且 upsert 走更新路径（不新增行）
    assert _q("SELECT COUNT(*) FROM t_org_tgt")[0][0] == 4
    # 成功后断点已清理
    assert _q("SELECT COUNT(*) FROM _t_checkpoint")[0][0] == 0


@needs_mysql
def test_upsert_updates_existing_and_inserts_new(mysql_env):
    _tool().sync(table="t_org_src", target_table="t_org_tgt", org_code="1001")
    before = _q("SELECT action_id, ID, ORG_NAME FROM t_org_tgt ORDER BY ID")
    _q("UPDATE t_org_src SET ORG_NAME='Org B v2', AMOUNT=99.99 WHERE ID=2")
    _q("INSERT INTO t_org_src VALUES (6,'1001','Org F','T-1001',60,'2026-01-06 00:00:00','r6')")
    _tool().sync(table="t_org_src", target_table="t_org_tgt", org_code="1001")
    after = _q("SELECT action_id, ID, ORG_NAME, AMOUNT FROM t_org_tgt ORDER BY ID")
    assert [r[1] for r in after] == [1, 2, 4, 5, 6]
    # 已存在的行 action_id 不变（说明是 UPDATE 而不是先删后插）
    ids_before = {r[1]: r[0] for r in before}
    ids_after = {r[1]: r[0] for r in after}
    for pk in ids_before:
        assert ids_before[pk] == ids_after[pk]
    assert after[1][2] == "Org B v2" and str(after[1][3]) == "99.99"


@needs_mysql
def test_stream_mode_without_primary_key(mysql_env):
    # insert 模式 + 无主键 -> 走服务端游标流式读取，参数化 WHERE 生效
    _q("CREATE TABLE t_org_src2 LIKE t_org_src")
    _q("INSERT INTO t_org_src2 SELECT * FROM t_org_src")
    try:
        res = _tool(mode="insert", primary_key=None, upsert_key=None).sync(table="t_org_src2", target_table="t_org_tgt", org_code="1002")
        assert res.status == "success" and res.source_rows == 1
        rows = _q("SELECT ID, ORG_CODE, inst_cde FROM t_org_tgt")
        assert rows == ((3, "1002", "T-1002"),)
    finally:
        _q("DROP TABLE IF EXISTS t_org_src2")


@needs_mysql
def test_batch_failure_records_error_and_resumes(mysql_env):
    # 仅 ID=2 的 ORG_NAME 超长：第 2 页写入失败，其余页正常
    _q("UPDATE t_org_src SET ORG_NAME='LongName B' WHERE ID=2")
    _q("ALTER TABLE t_org_tgt MODIFY ORG_NAME VARCHAR(7)")
    tool = _tool(batch_size=1)
    with pytest.raises(Exception):
        tool.sync(table="t_org_src", target_table="t_org_tgt", org_code="1001")
    # 第 1 页已提交，断点停在第 1 页末行
    assert _q("SELECT ID FROM t_org_tgt ORDER BY ID") == ((1,),)
    cp = _q("SELECT pk_1, row_count_done FROM _t_checkpoint")
    assert cp == (("1", 1),)
    # 失败页写入错误表，含错误行样本 JSON 与错误信息
    import json
    err = _q("SELECT pk_range, row_count, error_msg, rows_json FROM _t_error")
    assert len(err) == 1 and err[0][1] == 1 and "Data too long" in err[0][2]
    sample = json.loads(err[0][3])
    assert sample[0][0] == 2  # 失败的是 ID=2 那一行

    _q("ALTER TABLE t_org_tgt MODIFY ORG_NAME VARCHAR(100)")
    res = tool.sync(table="t_org_src", target_table="t_org_tgt", org_code="1001")
    assert res.status == "success"
    assert res.resumed_from == [1]
    assert res.written_rows == 4 and res.source_rows == 3  # 只补第 2、3、4 页
    rows = _q("SELECT ID, run_dt FROM t_org_tgt ORDER BY ID")
    assert [r[0] for r in rows] == [1, 2, 4, 5]
    assert len({r[1] for r in rows}) == 1  # 续传沿用首次 run_dt
    assert _q("SELECT COUNT(*) FROM _t_checkpoint")[0][0] == 0


@needs_mysql
def test_skip_mode_continues_after_failed_page(mysql_env):
    _q("UPDATE t_org_src SET ORG_NAME='LongName B' WHERE ID=2")
    _q("ALTER TABLE t_org_tgt MODIFY ORG_NAME VARCHAR(7)")
    res = _tool(batch_size=1, on_batch_failure="skip").sync(table="t_org_src", target_table="t_org_tgt", org_code="1001")
    assert res.status == "success" and res.error_batches == 1
    assert [r[0] for r in _q("SELECT ID FROM t_org_tgt ORDER BY ID")] == [1, 4, 5]
    assert _q("SELECT COUNT(*) FROM _t_error")[0][0] == 1


@needs_mysql
def test_composite_primary_key_keyset(mysql_env):
    _q("CREATE TABLE t_pair_src (A INT NOT NULL, B VARCHAR(10) NOT NULL, V VARCHAR(20), PRIMARY KEY (A,B))")
    _q("CREATE TABLE t_pair_tgt (action_id BIGINT AUTO_INCREMENT PRIMARY KEY, A INT NOT NULL, B VARCHAR(10) NOT NULL, V VARCHAR(20), inst_cde VARCHAR(20), run_dt DATETIME, UNIQUE KEY uk_ab (A,B))")
    _q("INSERT INTO t_pair_src VALUES (1,'a','v1'),(1,'b','v2'),(2,'a','v3'),(2,'b','v4'),(3,'a','v5')")
    try:
        tool = DBSyncTool(
            source_config=_src_cfg(), target_config=_src_cfg(),
            sync_config=_sync_cfg(batch_size=2, primary_key=["A", "B"], where=None, column_mapping={}, extra_columns={"inst_cde": "$org_code", "run_dt": "$run_dt"}),
        )
        res = tool.sync(table="t_pair_src", target_table="t_pair_tgt", org_code="X")
        assert res.batches == 3  # 5 行 / 每页 2 行
        rows = _q("SELECT A, B, V, inst_cde FROM t_pair_tgt ORDER BY A, B")
        assert [tuple(r[:3]) for r in rows] == [(1, "a", "v1"), (1, "b", "v2"), (2, "a", "v3"), (2, "b", "v4"), (3, "a", "v5")]
        assert all(r[3] == "X" for r in rows)
    finally:
        _q("DROP TABLE IF EXISTS t_pair_src")
        _q("DROP TABLE IF EXISTS t_pair_tgt")


@needs_mysql
def test_replace_mode_deletes_then_inserts(mysql_env):
    _tool().sync(table="t_org_src", target_table="t_org_tgt", org_code="1001")
    res = _tool(mode="replace", replace_where="ORG_CODE = ${org_code}").sync(table="t_org_src", target_table="t_org_tgt", org_code="1001")
    assert res.status == "success"
    assert [r[0] for r in _q("SELECT ID FROM t_org_tgt ORDER BY ID")] == [1, 2, 4, 5]


@needs_mysql
def test_invalid_primary_key_fails_fast(mysql_env):
    from adapters import SyncError
    with pytest.raises(SyncError, match="primary_key"):
        _tool(primary_key=["NO_SUCH_COL"]).sync(table="t_org_src", target_table="t_org_tgt", org_code="1001")


@needs_mysql
def test_single_task_yaml_config(tmp_path, monkeypatch):
    import yaml
    monkeypatch.setenv("PWD_TEST", MYSQL["password"])
    cfg = {
        "source": {"type": "mysql", "host": MYSQL["host"], "port": MYSQL["port"], "database": MYSQL["database"], "user": MYSQL["user"], "password": "${PWD_TEST}"},
        "target": {"type": "mysql", "host": MYSQL["host"], "port": MYSQL["port"], "database": MYSQL["database"], "user": MYSQL["user"], "password": "${PWD_TEST}"},
        "sync": {
            "table": "t_org_src", "target_table": "t_org_tgt", "org_code": "1002", "primary_key": [">ID".replace(">", "")],
            "batch_size": 10, "where": "ORG_CODE = '${org_code}'",
            "column_mapping": {"inst_cde": "MULTI_TENANCY_ID"}, "extra_columns": {"run_dt": "$run_dt"},
            "checkpoint_table": "_t_checkpoint", "error_table": "_t_error",
        },
    }
    path = tmp_path / "c.yaml"
    path.write_text(yaml.safe_dump(cfg, allow_unicode=True), encoding="utf-8")
    tool = DBSyncTool(config=str(path))
    res = tool.sync()
    assert res.status == "success" and res.source_rows == 1
    assert _q("SELECT ID FROM t_org_tgt") == ((3,),)


@needs_both
def test_mysql_to_postgresql(mysql_env):
    with _pg_conn() as conn:
        cur = conn.cursor()
        cur.execute('DROP TABLE IF EXISTS "t_org_tgt_pg"')
        cur.execute('''CREATE TABLE "t_org_tgt_pg" (
            action_id BIGSERIAL PRIMARY KEY, "ID" BIGINT NOT NULL, "ORG_CODE" VARCHAR(32) NOT NULL,
            "ORG_NAME" VARCHAR(100), "AMOUNT" NUMERIC(18,2), "CREATE_TIME" TIMESTAMP, "REMARK" TEXT,
            inst_cde VARCHAR(32), run_dt TIMESTAMP, CONSTRAINT uk_t_org_id UNIQUE ("ID"))''')
        conn.commit()
    src = _src_cfg()
    tgt = {"type": "postgresql", "host": PG["host"], "port": PG["port"], "user": PG["user"], "password": PG["password"], "database": PG["database"], "schema": "public"}
    sync = _sync_cfg(checkpoint_table="_t_checkpoint", error_table="_t_error")
    tool = DBSyncTool(source_config=src, target_config=tgt, sync_config=sync)
    res = tool.sync(table="t_org_src", target_table="t_org_tgt_pg", org_code="1001")
    assert res.status == "success" and res.written_rows == 4
    # update path on PG
    _q("UPDATE t_org_src SET ORG_NAME='Org A v2' WHERE ID=1")
    res = tool.sync(table="t_org_src", target_table="t_org_tgt_pg", org_code="1001")
    assert res.status == "success"
    with _pg_conn() as conn:
        cur = conn.cursor()
        cur.execute('SELECT "ID","ORG_NAME",inst_cde FROM "t_org_tgt_pg" ORDER BY "ID"')
        rows = cur.fetchall()
        cur.execute('DROP TABLE IF EXISTS "t_org_tgt_pg"')
        cur.execute('DROP TABLE IF EXISTS "_t_checkpoint"')
        cur.execute('DROP TABLE IF EXISTS "_t_error"')
        conn.commit()
    assert [(r[0], r[1], r[2]) for r in rows] == [(1, "Org A v2", "T-1001"), (2, "Org B", "T-1001"), (4, "Org D", None), (5, "Org E", "T-1001")]


# ============================================================================ PostgreSQL 源 -> MySQL 目标
def _pg_cfg(**over):
    cfg = {"type": "postgresql", "host": PG["host"], "port": PG["port"], "user": PG["user"],
           "password": PG["password"], "database": PG["database"], "schema": "public"}
    cfg.update(over)
    return cfg


@pytest.fixture()
def pg_source_env(mysql_env):
    """在 PG 中建一张“未加引号建表”的小写列源表（自然写法），以及一张带 jsonb/boolean/数组/bytea 的类型表。"""
    with _pg_conn() as conn:
        cur = conn.cursor()
        cur.execute("DROP TABLE IF EXISTS t_pg_src")
        cur.execute("""CREATE TABLE t_pg_src (
            id BIGINT PRIMARY KEY, org_code VARCHAR(32) NOT NULL, org_name VARCHAR(100),
            multi_tenancy_id VARCHAR(32), amount NUMERIC(18,2), is_active BOOLEAN,
            payload JSONB, tags TEXT[], raw BYTEA, created_at TIMESTAMPTZ)""")
        cur.execute("""INSERT INTO t_pg_src VALUES
            (1,'1001','Org A','T-1001',10.50,true,'{"k":1,"s":"中文"}',ARRAY['a','b'],'\\xdeadbeef','2026-01-01 10:00:00+08'),
            (2,'1001','Org B','T-1001',20.00,false,NULL,NULL,'\\x00','2026-01-02 11:00:00+08'),
            (3,'1002','Org C','T-1002',30.25,true,'{"k":2}',ARRAY[]::text[],NULL,NULL),
            (4,'1001','Org D',NULL,40.00,NULL,'[]',NULL,NULL,'2026-01-04 13:00:00+08')""")
        cur.execute("DROP TABLE IF EXISTS t_pg_quoted")
        cur.execute('''CREATE TABLE t_pg_quoted (
            "ID" BIGINT PRIMARY KEY, "ORG_CODE" VARCHAR(32) NOT NULL, "ORG_NAME" VARCHAR(100),
            "MULTI_TENANCY_ID" VARCHAR(32), "AMOUNT" NUMERIC(18,2))''')
        cur.execute('''INSERT INTO t_pg_quoted VALUES
            (1,'1001','Org A','T-1001',10.50),(2,'1001','Org B','T-1001',20.00),(3,'1002','Org C','T-1002',30.25)''')
        conn.commit()
    yield
    with _pg_conn() as conn:
        cur = conn.cursor()
        cur.execute("DROP TABLE IF EXISTS t_pg_src")
        cur.execute("DROP TABLE IF EXISTS t_pg_quoted")
        cur.execute('DROP TABLE IF EXISTS "_t_checkpoint"')
        cur.execute('DROP TABLE IF EXISTS "_t_error"')
        conn.commit()


def _pg_sync_tool(target_table, **sync_over):
    pg_src = _pg_cfg(session_options={"default_transaction_read_only": "on"})
    table = sync_over.pop("table", None)
    sync = _sync_cfg(**sync_over)
    sync["org_code"] = "1001"
    sync["table"] = table
    sync["target_table"] = target_table
    return DBSyncTool(source_config=pg_src, target_config=_src_cfg(), sync_config=sync)


def _pg_q(sql, params=None):
    with _pg_conn() as conn:
        cur = conn.cursor()
        cur.execute(sql, params)
        conn.commit()


@needs_both
def test_postgresql_source_lowercase_to_mysql_uppercase(pg_source_env):
    """PG 源（小写列 id/org_code/...）-> MySQL 目标（大写列 ID/ORG_CODE/...）：大小写不敏感直传 + 映射 + 额外列。"""
    _q("""CREATE TABLE t_pg_tgt (
        action_id BIGINT NOT NULL AUTO_INCREMENT, ID BIGINT NOT NULL, ORG_CODE VARCHAR(32) NOT NULL,
        ORG_NAME VARCHAR(100), AMOUNT DECIMAL(18,2), inst_cde VARCHAR(32), run_dt DATETIME,
        PRIMARY KEY (action_id), UNIQUE KEY uk_id (ID)) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4""")
    try:
        tool = _pg_sync_tool(
            "t_pg_tgt",
            table="t_pg_src",  # 配置写大写表名，PG 实际表名是小写 -> 自动回退
            primary_key=["ID"],            # 配置写大写主键列，PG 实际列是 id -> 自动回退
            where="ORG_CODE = ${org_code}",  # 模板里大写列名 -> 解析到 PG 实际列
            column_mapping={"inst_cde": "MULTI_TENANCY_ID"},
            extra_columns={"run_dt": "$run_dt"},
            exclude_columns=["is_active", "payload", "tags", "raw", "created_at"],
        )
        res = tool.sync(org_code="1001")
        assert res.status == "success" and res.source_rows == 3 and res.written_rows == 3
        rows = _q("SELECT ID, ORG_CODE, ORG_NAME, inst_cde, run_dt FROM t_pg_tgt ORDER BY ID")
        assert [(r[0], r[1], r[2], r[3]) for r in rows] == [(1, "1001", "Org A", "T-1001"), (2, "1001", "Org B", "T-1001"), (4, "1001", "Org D", None)]
        assert len({r[4] for r in rows}) == 1
        # upsert 更新路径：改源一条、重跑
        _pg_q("UPDATE t_pg_src SET org_name='Org B v2', amount=99.99 WHERE id=2")
        res = tool.sync(org_code="1001")
        assert res.status == "success"
        assert _q("SELECT action_id, ORG_NAME, AMOUNT FROM t_pg_tgt WHERE ID=2")[0][1:] == ("Org B v2", __import__("decimal").Decimal("99.99"))
        assert _q("SELECT COUNT(*) FROM t_pg_tgt")[0][0] == 3
    finally:
        _q("DROP TABLE IF EXISTS t_pg_tgt")


@needs_both
def test_postgresql_source_rich_types_to_mysql(pg_source_env):
    """PG 的 boolean/jsonb/text[]/bytea/timestamptz 写入 MySQL 的 TINYINT/JSON/BLOB/DATETIME。"""
    _q("""CREATE TABLE t_pg_types_tgt (
        action_id BIGINT NOT NULL AUTO_INCREMENT, ID BIGINT NOT NULL, ORG_CODE VARCHAR(32), ORG_NAME VARCHAR(100),
        is_active TINYINT(1), payload JSON, tags JSON, raw VARBINARY(64), created_at DATETIME,
        inst_cde VARCHAR(32), run_dt DATETIME, PRIMARY KEY (action_id), UNIQUE KEY uk_id (ID)) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4""")
    try:
        tool = _pg_sync_tool(
            "t_pg_types_tgt", table="t_pg_src", primary_key=["id"], where="org_code = ${org_code}",
            column_mapping={},
            extra_columns={"inst_cde": "$org_code", "run_dt": "$run_dt"},
            # 目标表没有 amount/multi_tenancy_id 列，工具会自动跳过；这里显式 exclude 验证 exclude 生效
            exclude_columns=["multi_tenancy_id", "amount"],
        )
        res = tool.sync(org_code="1001")
        assert res.status == "success" and res.written_rows == 3
        rows = _q("SELECT ID, is_active, payload, tags, HEX(raw), created_at, inst_cde FROM t_pg_types_tgt ORDER BY ID")
        import json as _json
        assert rows[0][0] == 1 and rows[0][1] == 1 and _json.loads(rows[0][2]) == {"k": 1, "s": "中文"}
        assert _json.loads(rows[0][3]) == ["a", "b"] and rows[0][4] == "DEADBEEF"
        assert str(rows[0][5]) == "2026-01-01 10:00:00"      # 带时区时间按本地墙上时间落 DATETIME
        assert rows[0][6] == "1001"
        assert rows[1][1] == 0 and rows[1][2] is None and rows[1][3] is None and rows[1][4] == "00"
        assert rows[2][0] == 4 and rows[2][1] is None and _json.loads(rows[2][2]) == [] and rows[2][4] is None
    finally:
        _q("DROP TABLE IF EXISTS t_pg_types_tgt")


@needs_both
def test_postgresql_quoted_mixed_case_columns(pg_source_env):
    """PG 加引号建的表（列名大写）：配置写大写列名/双引号写法都能同步到 MySQL。"""
    _q("""CREATE TABLE t_pg_q_tgt (
        action_id BIGINT NOT NULL AUTO_INCREMENT, ID BIGINT NOT NULL, ORG_CODE VARCHAR(32) NOT NULL, ORG_NAME VARCHAR(100),
        inst_cde VARCHAR(32), run_dt DATETIME, PRIMARY KEY (action_id), UNIQUE KEY uk_id (ID)) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4""")
    try:
        tool = _pg_sync_tool(
            "t_pg_q_tgt", table="t_pg_quoted", primary_key=["ID"], where='"ORG_CODE" = ${org_code}',
            column_mapping={"inst_cde": "MULTI_TENANCY_ID"}, extra_columns={"run_dt": "$run_dt"},
        )
        res = tool.sync(org_code="1001")
        assert res.status == "success" and res.source_rows == 2
        assert [tuple(r) for r in _q("SELECT ID, ORG_CODE, inst_cde FROM t_pg_q_tgt ORDER BY ID")] == [(1, "1001", "T-1001"), (2, "1001", "T-1001")]
        # 不加双引号（裸 ORG_CODE）也会按源列唯一匹配回退
        _q("TRUNCATE t_pg_q_tgt")
        tool2 = _pg_sync_tool(
            "t_pg_q_tgt", table="t_pg_quoted", primary_key=["ID"], where="ORG_CODE = ${org_code}",
            column_mapping={"inst_cde": "MULTI_TENANCY_ID"}, extra_columns={"run_dt": "$run_dt"},
        )
        res = tool2.sync(org_code="1002")
        assert res.status == "success" and res.source_rows == 1
        assert [tuple(r) for r in _q("SELECT ID, ORG_CODE FROM t_pg_q_tgt")] == [(3, "1002")]
    finally:
        _q("DROP TABLE IF EXISTS t_pg_q_tgt")


@needs_both
def test_postgresql_source_stream_mode_and_insert(pg_source_env):
    """PG 源无主键 -> 服务端游标流式读取写入 MySQL（参数化 WHERE 生效）。"""
    _q("""CREATE TABLE t_pg_stream_tgt (
        action_id BIGINT NOT NULL AUTO_INCREMENT, ID BIGINT NOT NULL, ORG_CODE VARCHAR(32), name VARCHAR(64),
        inst_cde VARCHAR(32), run_dt DATETIME, PRIMARY KEY (action_id)) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4""")
    try:
        # 无主键表：INSERT INTO ... SELECT 建一张没有主键的 PG 表
        _pg_q("DROP TABLE IF EXISTS t_pg_nopk")
        _pg_q("CREATE TABLE t_pg_nopk AS SELECT id, org_code, org_name FROM t_pg_src")
        _q("TRUNCATE t_pg_stream_tgt")
        tool2 = DBSyncTool(source_config=_pg_cfg(), target_config=_src_cfg(), sync_config={
            "mode": "insert", "batch_size": 2, "primary_key": None, "where": "org_code = ${org_code}",
            "org_code": "1001", "table": "t_pg_nopk", "target_table": "t_pg_stream_tgt",
            "column_mapping": {}, "exclude_columns": ["org_name"],
            "extra_columns": {"inst_cde": "$org_code", "run_dt": "$run_dt"},
            "checkpoint_table": "_t_checkpoint", "error_table": "_t_error",
            "retry": {"max_attempts": 1, "backoff_seconds": 0},
        })
        res = tool2.sync(org_code="1001")
        assert res.status == "success" and res.source_rows == 3
        assert [tuple(r) for r in _q("SELECT ID, ORG_CODE, inst_cde FROM t_pg_stream_tgt ORDER BY ID")] == [(1, "1001", "1001"), (2, "1001", "1001"), (4, "1001", "1001")]
    finally:
        _q("DROP TABLE IF EXISTS t_pg_stream_tgt")
        _pg_q("DROP TABLE IF EXISTS t_pg_nopk")
