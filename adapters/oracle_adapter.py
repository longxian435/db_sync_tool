"""Oracle 适配器（基于 python-oracledb，默认 Thin 模式，无需安装 Instant Client）。

支持 Oracle 12.1+（Thin 模式）；11g 需设置 config.thick=true 并使用 Thick 模式。
"""


import datetime as _dt
from typing import Any, Callable, Dict, Iterator, List, Sequence, Tuple, Union

from .base import AdapterError, BaseAdapter, TargetColumn

# Oracle 单条 SQL 的绑定变量总数不能超过 65535
MAX_BIND_VARS = 65_000
# 单条写语句的估算文本大小上限，超过则拆分
MAX_BATCH_SQL_BYTES = 4 * 1024 * 1024
# 每批最多行数，避免单条 MERGE 解析过慢
DEFAULT_MAX_ROWS_PER_STATEMENT = 1000
# 数据库当前时间查询（单行，无额外权限要求）
_CURRENT_TS_SQL = "SELECT SYSTIMESTAMP FROM DUAL"


class OracleAdapter(BaseAdapter):
    db_type = "oracle"

    def __init__(self, config: dict):
        super().__init__(config)
        self.conn = None
        self._thick_initialized = False
        self._oracledb = None

    # ------------------------------------------------------------------ 连接管理
    def _lib(self):
        if self._oracledb is None:
            import oracledb

            self._oracledb = oracledb
        return self._oracledb

    def _dsn(self) -> str:
        if self.config.get("dsn"):
            return self.config["dsn"]
        host = self.config.get("host", "127.0.0.1")
        port = int(self.config.get("port", 1521))
        service = self.config.get("service_name")
        sid = self.config.get("sid")
        if service:
            return f"{host}:{port}/{service}"
        if sid:
            return f"{host}:{port}:{sid}"
        raise AdapterError("Oracle 配置需要 service_name 或 sid（或直接提供 dsn）")

    def _ensure_thick(self) -> None:
        if self.config.get("thick") and not self._thick_initialized:
            lib = self._lib()
            lib_dir = self.config.get("thick_lib_dir")
            if lib_dir:
                lib.init_oracle_client(lib_dir=lib_dir)
            else:
                lib.init_oracle_client()
            self._thick_initialized = True

    def _connect_kwargs(self) -> dict:
        return dict(
            user=self.config["user"],
            password=self.config["password"],
            dsn=self._dsn(),
            tcp_connect_timeout=float(self.config.get("connect_timeout", 30)),
        )

    def connect(self) -> None:
        self._ensure_thick()
        self.close()
        self.conn = self._lib().connect(**self._connect_kwargs())

    def close(self) -> None:
        if self.conn is not None:
            try:
                self.conn.close()
            except Exception:  # noqa: BLE001
                pass
            self.conn = None

    def ping(self) -> bool:
        if self.conn is None:
            raise AdapterError("Oracle 未连接")
        cur = self.conn.cursor()
        try:
            cur.execute("SELECT 1 FROM DUAL")
            cur.fetchone()
        finally:
            cur.close()
        return True

    def _conn(self):
        if self.conn is None:
            self.connect()
        return self.conn

    def quote_ident(self, name: str) -> str:
        # Oracle 未加引号的标识符会转成大写；统一加双引号以保留配置里的大小写
        return '"' + name.replace('"', '""') + '"'

    def placeholder(self, index: int) -> str:
        return f":{index}"

    def limit_sql(self, sql: str, limit: int) -> str:
        return f"{sql} FETCH FIRST {int(limit)} ROWS ONLY"

    def resolve_table(self, table: str) -> str:
        """Oracle 表名大小写不敏感：按 upper 匹配库中实际表名；找不到则原样返回（后续报错信息更清晰）。"""
        tables = self.list_tables()
        if table in tables:
            return table
        upper = table.upper()
        for t in tables:
            if t.upper() == upper:
                return t
        # 允许 schema.table 写法
        if "." in table:
            schema, _, name = table.rpartition(".")
            _, rows = self.query(
                "SELECT table_name FROM all_tables WHERE owner = :1 AND table_name = :2",
                (schema.upper(), name.upper()),
            )
            if rows:
                return f"{schema}.{rows[0][0]}"
        return table

    def _qualified(self, table: str) -> str:
        if "." in table:
            schema, _, name = table.rpartition(".")
            return f"{self.quote_ident(schema)}.{self.quote_ident(name)}"
        owner = self.config.get("owner") or self.config.get("schema")
        if owner:
            return f"{self.quote_ident(owner)}.{self.quote_ident(table)}"
        return self.quote_ident(table)

    def qualified_table(self, table: str) -> str:
        return self._qualified(table)

    def effective_schema(self) -> str:
        """当前用户名作为默认 schema（用于元数据查询）。"""
        try:
            _, rows = self.query("SELECT SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA') FROM DUAL")
            if rows:
                return str(rows[0][0]).upper()
        except Exception:  # noqa: BLE001
            pass
        return (self.config.get("owner") or self.config.get("schema") or self.config.get("user") or "").upper()

    def _owner(self, schema: Union[str, None] = None) -> str:
        return (schema or self.config.get("owner") or self.effective_schema()).upper()

    @staticmethod
    def _row_to_native(value: Any) -> Any:
        """把 Oracle 专有类型转换为可跨库写入的 Python 原生类型。"""
        if value is None:
            return None
        # LOB：fetch_lobs=False 时返回定位器，必须在下一批 fetch 之前读掉
        if hasattr(value, "read") and not isinstance(value, (bytes, bytearray, memoryview, str)):
            value = value.read()
        elif isinstance(value, memoryview):
            value = bytes(value)
        if isinstance(value, float):
            # NaN/Inf 写入 MySQL 数值列会报错，转为 NULL
            if value != value or value in (float("inf"), float("-inf")):
                return None
        if isinstance(value, _dt.datetime):
            # 去掉 Oracle 时区（MySQL DATETIME 不带时区，带 tzinfo 的 datetime 写入会报错）
            if value.tzinfo is not None:
                return value.replace(tzinfo=None)
            return value
        return value

    # ------------------------------------------------------------------ 元数据
    def list_tables(self, schema: Union[str, None] = None) -> List[str]:
        owner = self._owner(schema)
        _, rows = self.query(
            "SELECT table_name FROM all_tables WHERE owner = :1", (owner,)
        )
        return [r[0] for r in rows]

    def get_columns(self, table: str, schema: Union[str, None] = None) -> List[TargetColumn]:
        owner = self._owner(schema)
        name = table.rpartition(".")[2].upper()
        _, rows = self.query(
            "SELECT column_name, nullable, data_default, data_type, identity_column, virtual_column "
            "FROM all_tab_columns WHERE owner = :1 AND table_name = :2 ORDER BY column_id",
            (owner, name),
        )
        out = []
        for name, nullable, default, data_type, identity, virtual in rows:
            extra = ""
            if identity == "YES":
                extra = "identity"
            if virtual in ("YES", "Y", "I"):
                extra = (extra + " generated").strip()
            out.append(
                TargetColumn(
                    name=name,
                    nullable=(nullable == "Y"),
                    default=default,
                    extra=extra,
                    data_type=str(data_type).lower(),
                )
            )
        return out

    def get_unique_keys(self, table: str, schema: Union[str, None] = None) -> List[List[str]]:
        owner = self._owner(schema)
        name = table.rpartition(".")[2].upper()
        _, rows = self.query(
            "SELECT cons.constraint_name, cols.column_name "
            "FROM all_constraints cons "
            "JOIN all_cons_columns cols ON cons.owner = cols.owner AND cons.constraint_name = cols.constraint_name "
            "WHERE cons.constraint_type IN ('P', 'U') AND cons.owner = :1 AND cons.table_name = :2 "
            "ORDER BY cons.constraint_name, cols.position",
            (owner, name),
        )
        keys: Dict[str, List[str]] = {}
        for name, col in rows:
            keys.setdefault(name, []).append(col)
        return list(keys.values())

    def current_timestamp(self) -> Any:
        _, rows = self.query(_CURRENT_TS_SQL)
        return self._row_to_native(rows[0][0])

    # ------------------------------------------------------------------ 查询 / 执行
    def query(self, sql: str, params: Union[Sequence[Any], None] = None) -> Tuple[List[str], List[tuple]]:
        with self.reconnect_guard():
            conn = self._conn()
            cur = conn.cursor()
            try:
                cur.execute(sql, list(params) if params else None)
                columns = [d[0] for d in cur.description] if cur.description else []
                rows = []
                if cur.description:
                    for r in cur.fetchall():
                        rows.append(tuple(self._row_to_native(v) for v in r))
                return columns, rows
            finally:
                cur.close()

    def execute(
        self, sql: str, params: Union[Sequence[Any], None] = None, *, commit: bool = True, auto_reconnect: bool = True
    ) -> int:
        if auto_reconnect:
            with self.reconnect_guard():
                return self._execute_raw(sql, params, commit)
        return self._execute_raw(sql, params, commit)

    def _execute_raw(self, sql: str, params: Union[Sequence[Any], None], commit: bool) -> int:
        conn = self._conn()
        cur = conn.cursor()
        try:
            cur.execute(sql, list(params) if params else None)
            affected = cur.rowcount
            if commit:
                conn.commit()
            return affected
        except Exception:
            try:
                conn.rollback()
            except Exception:  # noqa: BLE001
                pass
            raise
        finally:
            cur.close()

    def commit(self) -> None:
        self._conn().commit()

    def rollback(self) -> None:
        try:
            self._conn().rollback()
        except Exception:  # noqa: BLE001
            pass

    def fetch_page(self, sql: str, params: Union[Sequence[Any], None]) -> List[tuple]:
        # 分页 SQL 已由调用方通过 limit_sql 加上 FETCH FIRST n ROWS ONLY
        _, rows = self.query(sql, params)
        return rows

    def stream_batches(
        self,
        sql_builder: Callable[[Callable[[int], str]], str],
        params: Union[Sequence[Any], None],
        batch_size: int,
    ) -> Iterator[List[tuple]]:
        """普通游标 + arraysize 分批 fetchmany（Oracle 无需服务端命名游标即可流式拉取）。

        - fetch_lobs=False：LOB 以定位器返回，在 fetch 下一批之前转成字符串/字节；
        - 独立连接、关闭自动提交，保证整个读取处于同一读一致性快照。
        """
        with self.reconnect_guard():
            self._ensure_thick()
            stream = self._lib().connect(**self._connect_kwargs())
            stream.autocommit = False
            try:
                cur = stream.cursor()
                cur.arraysize = batch_size
                cur.prefetchrows = batch_size + 1
                cur.fetch_lobs = False
                sql = sql_builder(self.placeholder)
                if params:
                    cur.execute(sql, list(params))
                else:
                    cur.execute(sql)
                while True:
                    rows = cur.fetchmany(batch_size)
                    if not rows:
                        break
                    yield [tuple(self._row_to_native(v) for v in r) for r in rows]
                cur.close()
                stream.rollback()
            finally:
                try:
                    stream.close()
                except Exception:  # noqa: BLE001
                    pass

    # ------------------------------------------------------------------ 写入（Oracle 作为目标端时的实现，主路径不依赖）
    def max_rows_per_statement(self, column_count: int) -> int:
        max_binds = MAX_BIND_VARS // max(column_count, 1)
        cfg_max = int(self.config.get("max_rows_per_statement", DEFAULT_MAX_ROWS_PER_STATEMENT))
        return max(1, min(max_binds, cfg_max))

    def build_upsert_sql(
        self,
        table: str,
        columns: Sequence[str],
        rows: Sequence[Sequence[Any]],
        key_columns: Sequence[str],
        update_columns: Union[Sequence[str], None],
    ) -> Tuple[str, List[Any]]:
        """MERGE INTO ... USING (SELECT ... FROM DUAL UNION ALL ...) 实现多行 upsert。"""
        col_list = list(columns)
        key_set = {c.upper() for c in key_columns}
        update_cols = list(update_columns) if update_columns is not None else [
            c for c in col_list if c.upper() not in key_set
        ]
        update_cols = [c for c in update_cols if c.upper() not in key_set]

        src_alias, tgt_alias = "_s", "_t"
        select_parts: List[str] = []
        flat: List[Any] = []
        idx = 1
        for r_idx, row in enumerate(rows):
            if r_idx == 0:
                exprs = ", ".join(
                    f"CAST({self.placeholder(idx + i)} AS {self._cast_type(col_list[i])}) AS {self.quote_ident(col_list[i])}"
                    for i in range(len(col_list))
                )
            else:
                exprs = ", ".join(self.placeholder(idx + i) for i in range(len(col_list)))
            select_parts.append(f"SELECT {exprs} FROM DUAL")
            flat.extend(row)
            idx += len(col_list)
        using_sql = " UNION ALL ".join(select_parts)

        on_sql = " AND ".join(
            f"{tgt_alias}.{self.quote_ident(k)} = {src_alias}.{self.quote_ident(k)}" for k in key_columns
        )
        sql = (
            f"MERGE INTO {self._qualified(table)} {tgt_alias} "
            f"USING ({using_sql}) {src_alias} ON ({on_sql}) "
        )
        if update_cols:
            sets = ", ".join(
                f"{tgt_alias}.{self.quote_ident(c)} = {src_alias}.{self.quote_ident(c)}" for c in update_cols
            )
            sql += f"WHEN MATCHED THEN UPDATE SET {sets} "
        insert_cols = ", ".join(self.quote_ident(c) for c in col_list)
        insert_vals = ", ".join(f"{src_alias}.{self.quote_ident(c)}" for c in col_list)
        sql += f"WHEN NOT MATCHED THEN INSERT ({insert_cols}) VALUES ({insert_vals})"
        return sql, flat

    def _cast_type(self, column: str) -> str:
        """MERGE 源子查询首行绑定变量需要显式类型，否则 Oracle 会按 VARCHAR2 推断导致隐式转换问题。"""
        return self.config.get("_cast_types", {}).get(column.upper(), "VARCHAR2(4000)")

    def build_insert_sql(
        self,
        table: str,
        columns: Sequence[str],
        rows: Sequence[Sequence[Any]],
    ) -> Tuple[str, List[Any]]:
        col_sql = ", ".join(self.quote_ident(c) for c in columns)
        row_ph = "(" + ", ".join(["%s"] * len(columns)) + ")"
        values_sql = ", ".join([row_ph] * len(rows))
        return f"INSERT INTO {self._qualified(table)} ({col_sql}) VALUES {values_sql}", [v for r in rows for v in r]

    # ------------------------------------------------------------------ 断点
    def ensure_checkpoint_table(self, checkpoint_table: str, pk_columns: Sequence[str]) -> None:
        owner = self._owner()
        name = checkpoint_table.rpartition(".")[2].upper()
        _, rows = self.query(
            "SELECT column_name FROM all_tab_columns WHERE owner = :1 AND table_name = :2",
            (owner, name),
        )
        if not rows:
            pk_defs = ", ".join(f"{self.quote_ident(f'PK_{i + 1}')} VARCHAR2(512) NULL" for i in range(len(pk_columns)))
            sql = (
                f"CREATE TABLE {self._qualified(checkpoint_table)} ("
                f"TASK_KEY VARCHAR2(512) PRIMARY KEY, "
                f"{pk_defs}, "
                f"ROW_COUNT_DONE NUMBER(19) DEFAULT 0 NOT NULL, "
                f"RUN_DT TIMESTAMP, "
                f"UPDATED_AT TIMESTAMP DEFAULT SYSTIMESTAMP NOT NULL"
                f")"
            )
            self.execute(sql)
            return
        existing = {r[0].upper() for r in rows}
        for i in range(len(pk_columns)):
            col = f"PK_{i + 1}"
            if col not in existing:
                self.execute(
                    f"ALTER TABLE {self._qualified(checkpoint_table)} ADD ({self.quote_ident(col)} VARCHAR2(512))"
                )

    def read_checkpoint(
        self, checkpoint_table: str, task_key: str, pk_columns: Sequence[str]
    ) -> Union[Tuple[List[Any], int, Any], None]:
        names = [f"PK_{i + 1}" for i in range(len(pk_columns))]
        cols = ", ".join(self.quote_ident(n) for n in names)
        try:
            _, rows = self.query(
                f"SELECT {cols}, ROW_COUNT_DONE, RUN_DT FROM {self._qualified(checkpoint_table)} WHERE TASK_KEY = :1",
                (task_key,),
            )
        except Exception as exc:  # noqa: BLE001 - 断点表不存在时视为无断点
            if "ORA-00942" in str(exc):
                return None
            raise
        if not rows:
            return None
        row = rows[0]
        return list(row[:-2]), int(row[-2]), row[-1]

    def write_checkpoint(
        self,
        checkpoint_table: str,
        task_key: str,
        pk_columns: Sequence[str],
        pk_values: Sequence[Any],
        row_count_done: int,
        run_dt: Any,
        commit: bool = True,
    ) -> None:
        names = [f"PK_{i + 1}" for i in range(len(pk_columns))]
        all_cols = ["TASK_KEY", *names, "ROW_COUNT_DONE", "RUN_DT"]
        col_sql = ", ".join(self.quote_ident(c) for c in all_cols)
        ph = ", ".join(f":{i + 1}" for i in range(len(all_cols)))
        updates = ", ".join(
            f"{self.quote_ident(c)} = :{i + 2}" for i, c in enumerate([*names, "ROW_COUNT_DONE", "RUN_DT"])
        )
        sql = (
            f"MERGE INTO {self._qualified(checkpoint_table)} t "
            f"USING (SELECT :1 AS TASK_KEY FROM DUAL) s ON (t.TASK_KEY = s.TASK_KEY) "
            f"WHEN MATCHED THEN UPDATE SET {updates}, UPDATED_AT = SYSTIMESTAMP "
            f"WHEN NOT MATCHED THEN INSERT ({col_sql}) VALUES ({ph})"
        )
        params = [task_key, *[None if v is None else str(v) for v in pk_values], int(row_count_done), run_dt]
        self.execute(sql, params, commit=commit)

    def drop_checkpoint_row(self, checkpoint_table: str, task_key: str) -> None:
        try:
            self.execute(f"DELETE FROM {self._qualified(checkpoint_table)} WHERE TASK_KEY = :1", (task_key,))
        except Exception as exc:  # noqa: BLE001 - 断点表不存在时视为已清理
            if "ORA-00942" not in str(exc):
                raise

    # ------------------------------------------------------------------ 错误表
    def ensure_error_table(self, error_table: str) -> None:
        if error_table.upper() in {t.upper() for t in self.list_tables()}:
            return
        sql = (
            f"CREATE TABLE {self._qualified(error_table)} ("
            f"ID NUMBER(19) GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY, "
            f"TASK_KEY VARCHAR2(512) NOT NULL, "
            f"TARGET_TABLE VARCHAR2(255), "
            f"PK_RANGE VARCHAR2(1024), "
            f"ROW_COUNT NUMBER(10) DEFAULT 0 NOT NULL, "
            f"ERROR_MSG CLOB, "
            f"ROWS_JSON CLOB, "
            f"CREATED_AT TIMESTAMP DEFAULT SYSTIMESTAMP NOT NULL"
            f")"
        )
        self.execute(sql)

    def write_error_rows(
        self,
        error_table: str,
        task_key: str,
        target_table: str,
        error_msg: str,
        rows_json: Union[str, None],
        pk_desc: Union[str, None],
        row_count: int,
    ) -> None:
        sql = (
            f"INSERT INTO {self._qualified(error_table)} "
            f"(TASK_KEY, TARGET_TABLE, PK_RANGE, ROW_COUNT, ERROR_MSG, ROWS_JSON) "
            f"VALUES (:1, :2, :3, :4, :5, :6)"
        )
        self.execute(sql, (task_key, target_table, pk_desc, int(row_count), error_msg, rows_json))
