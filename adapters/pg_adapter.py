"""PostgreSQL 适配器（基于 psycopg2）。"""


import base64
import datetime as _dt
import decimal
import json
import logging
import re
from typing import Any, Callable, Dict, Iterator, List, Sequence, Tuple, Union

from .base import AdapterError, BaseAdapter, TargetColumn

# 单条语句占位符上限（PostgreSQL 协议限制）
MAX_PLACEHOLDERS = 60_000

logger = logging.getLogger("db_sync_tool.adapters.pg")


class PGAdapter(BaseAdapter):
    db_type = "postgresql"

    def __init__(self, config: dict):
        super().__init__(config)
        self.conn = None
        self._schema = config.get("schema") or "public"
        # 作为源库读取时，如何转换 PG 专有的 Python 类型（列为目标库类型适配）：
        #   json    - JSONB/数组等 -> JSON 文本（可写入 MySQL JSON/TEXT、PG json/jsonb）
        #   array   - Python list -> JSON 文本（与 json 相同；单独列出便于以后细分）
        #   binary  - bytea(memoryview) -> 原始字节（目标 BLOB/BYTEA）还是 base64 文本
        self._binary_as_text = str(config.get("binary_format", "bytes")).lower() in ("base64", "text")

    # ------------------------------------------------------------------ 连接管理
    def _connect_kwargs(self) -> dict:
        return dict(
            host=self.config.get("host", "127.0.0.1"),
            port=int(self.config.get("port", 5432)),
            user=self.config["user"],
            password=self.config["password"],
            dbname=self.config["database"],
            connect_timeout=int(self.config.get("connect_timeout", 30)),
        )

    def connect(self) -> None:
        import psycopg2

        self.close()
        self.conn = psycopg2.connect(**self._connect_kwargs())
        self.conn.autocommit = False
        self._apply_session_options(self.conn)

    def _apply_session_options(self, conn) -> None:
        """session_options：如 {"default_transaction_read_only": "on"}，对源库只读连接很有用。"""
        opts = self.config.get("session_options") or {}
        if not opts:
            return
        cur = conn.cursor()
        try:
            for key, value in opts.items():
                if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_.]*", str(key)):
                    raise AdapterError(f"session_options 中的参数名无效: {key!r}")
                cur.execute(f"SET {key} = %s", (str(value),))
            conn.commit()
        finally:
            cur.close()

    @staticmethod
    def _convert_value(value: Any, binary_as_text: bool = False) -> Any:
        """把 psycopg2 返回的 PG 专有 Python 类型转换为可跨库写入的原生值。

        - dict / list（jsonb/json/数组）-> JSON 文本（PyMySQL 不能绑定 dict，list 会被当作元组字面量）
        - memoryview（bytea）-> bytes；binary_format=base64 时 -> base64 文本
        - timedelta（interval）-> "HH:MM:SS" 文本
        - datetime 带时区 -> 去掉 tzinfo（MySQL DATETIME 不接受带 tz 的值，按会话时区的墙上时间写入）
        """
        if value is None:
            return None
        if isinstance(value, dict):
            return json.dumps(value, ensure_ascii=False, default=str)
        if isinstance(value, (list, tuple)):
            return json.dumps(value, ensure_ascii=False, default=str)
        if isinstance(value, (memoryview, bytearray)):
            raw = bytes(value)
            return base64.b64encode(raw).decode("ascii") if binary_as_text else raw
        if isinstance(value, _dt.timedelta):
            total = int(value.total_seconds())
            sign = "-" if total < 0 else ""
            total = abs(total)
            return f"{sign}{total // 3600:02d}:{(total % 3600) // 60:02d}:{total % 60:02d}"
        if isinstance(value, _dt.datetime):
            if value.tzinfo is not None:
                return value.replace(tzinfo=None)
            return value
        if isinstance(value, (str, int, float, bool, bytes, _dt.date, decimal.Decimal)):
            return value
        # 其余 PG 专有类型（IPv4Address、Range、IntEnum 等）：转成字符串
        return str(value)

    def _convert_row(self, row: Sequence[Any]) -> tuple:
        return tuple(self._convert_value(v, self._binary_as_text) for v in row)

    def close(self) -> None:
        if self.conn is not None:
            try:
                self.conn.close()
            except Exception:  # noqa: BLE001
                pass
            self.conn = None

    def ping(self) -> bool:
        if self.conn is None:
            raise AdapterError("PostgreSQL 未连接")
        if self.conn.closed:
            raise AdapterError("PostgreSQL 连接已关闭")
        return True

    def _conn(self):
        if self.conn is None or getattr(self.conn, "closed", 0):
            self.connect()
        return self.conn

    @property
    def schema(self) -> str:
        return self._schema

    def quote_ident(self, name: str) -> str:
        return '"' + name.replace('"', '""') + '"'

    def _qualified(self, table: str) -> str:
        return f"{self.quote_ident(self._schema)}.{self.quote_ident(table)}"

    def qualified_table(self, table: str) -> str:
        return self._qualified(table)

    def limit_sql(self, sql: str, limit: int) -> str:
        return f"{sql} LIMIT {int(limit)}"

    def resolve_table(self, table: str) -> str:
        """PG 未加引号的表名会被折叠成小写：配置里写成大写时按实际表名回退匹配（仅当大小写不敏感匹配唯一时）。"""
        tables = self.list_tables()
        if table in tables:
            return table
        matches = [t for t in tables if t.lower() == table.lower()]
        if len(matches) == 1:
            logger.warning("表名 %r 在 PostgreSQL 中实际为 %r（未加引号的标识符会转小写），已按实际表名同步", table, matches[0])
            return matches[0]
        return table

    # ------------------------------------------------------------------ 元数据
    def list_tables(self, schema: Union[str, None] = None) -> List[str]:
        _, rows = self.query(
            "SELECT table_name FROM information_schema.tables WHERE table_schema = %s", (schema or self._schema,)
        )
        return [r[0] for r in rows]

    def get_columns(self, table: str, schema: Union[str, None] = None) -> List[TargetColumn]:
        _, rows = self.query(
            "SELECT column_name, is_nullable, column_default, data_type, is_identity, is_generated "
            "FROM information_schema.columns WHERE table_schema = %s AND table_name = %s "
            "ORDER BY ordinal_position",
            (schema or self._schema, table),
        )
        out = []
        for name, nullable, default, data_type, is_identity, is_generated in rows:
            extra = ""
            if is_identity == "YES":
                extra = "identity"
            if is_generated == "ALWAYS":
                extra = (extra + " generated").strip()
            out.append(
                TargetColumn(
                    name=name,
                    nullable=(nullable == "YES"),
                    default=default,
                    extra=extra,
                    data_type=(data_type or "").lower(),
                )
            )
        return out

    def get_unique_keys(self, table: str, schema: Union[str, None] = None) -> List[List[str]]:
        """主键 + 唯一约束/唯一索引（由普通列组成，不含表达式索引）。"""
        _, rows = self.query(
            "SELECT i.relname AS index_name, a.attname AS column_name, array_position(ix.indkey, a.attnum) AS pos "
            "FROM pg_index ix "
            "JOIN pg_class i ON i.oid = ix.indexrelid "
            "JOIN pg_class t ON t.oid = ix.indrelid "
            "JOIN pg_namespace n ON n.oid = t.relnamespace "
            "JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum = ANY(ix.indkey) "
            "WHERE ix.indisunique AND n.nspname = %s AND t.relname = %s "
            "ORDER BY i.relname, pos",
            (schema or self._schema, table),
        )
        keys: Dict[str, List[str]] = {}
        for index_name, column, _pos in rows:
            keys.setdefault(index_name, []).append(column)
        return list(keys.values())

    def current_timestamp(self) -> Any:
        # LOCALTIMESTAMP 返回不带时区的 timestamp，便于写入各类目标列
        _, rows = self.query("SELECT LOCALTIMESTAMP")
        return rows[0][0]

    def table_exists(self, table: str, schema: Union[str, None] = None) -> bool:
        _, rows = self.query(
            "SELECT 1 FROM information_schema.tables WHERE table_schema = %s AND table_name = %s",
            (schema or self._schema, table),
        )
        return bool(rows)

    # ------------------------------------------------------------------ 查询 / 执行
    def query(self, sql: str, params: Union[Sequence[Any], None] = None) -> Tuple[List[str], List[tuple]]:
        with self.reconnect_guard():
            conn = self._conn()
            cur = conn.cursor()
            try:
                cur.execute(sql, params)
                columns = [d[0] for d in cur.description] if cur.description else []
                rows = [self._convert_row(r) for r in cur.fetchall()] if cur.description else []
                conn.commit()
                return columns, rows
            except Exception:
                try:
                    conn.rollback()
                except Exception:  # noqa: BLE001
                    pass
                raise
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
            cur.execute(sql, params)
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
        with self.reconnect_guard():
            conn = self._conn()
            cur = conn.cursor()
            try:
                cur.execute(sql, params)
                rows = [self._convert_row(r) for r in cur.fetchall()]
                conn.commit()
                return rows
            except Exception:
                try:
                    conn.rollback()
                except Exception:  # noqa: BLE001
                    pass
                raise
            finally:
                cur.close()

    def stream_batches(
        self,
        sql_builder: Callable[[Callable[[int], str]], str],
        params: Union[Sequence[Any], None],
        batch_size: int,
    ) -> Iterator[List[tuple]]:
        """使用服务端游标（带名称的游标）分批拉取。"""
        import psycopg2

        with self.reconnect_guard():
            # 流式读取使用独立连接（非自动提交，服务端游标要求处于事务中）
            stream = psycopg2.connect(**self._connect_kwargs())
            stream.autocommit = False
            self._apply_session_options(stream)
            try:
                cur = stream.cursor(name="sync_stream_cursor")
                cur.itersize = batch_size
                cur.execute(sql_builder(self.placeholder), params or ())
                while True:
                    rows = cur.fetchmany(batch_size)
                    if not rows:
                        break
                    yield [self._convert_row(r) for r in rows]
                cur.close()
                stream.rollback()
            finally:
                try:
                    stream.close()
                except Exception:  # noqa: BLE001
                    pass

    # ------------------------------------------------------------------ 写入
    def max_rows_per_statement(self, column_count: int) -> int:
        return max(1, MAX_PLACEHOLDERS // max(column_count, 1))

    def build_upsert_sql(
        self,
        table: str,
        columns: Sequence[str],
        rows: Sequence[Sequence[Any]],
        key_columns: Sequence[str],
        update_columns: Union[Sequence[str], None],
    ) -> Tuple[str, List[Any]]:
        col_sql = ", ".join(self.quote_ident(c) for c in columns)
        row_ph = "(" + ", ".join(["%s"] * len(columns)) + ")"
        values_sql = ", ".join([row_ph] * len(rows))
        key_set = {c.lower() for c in key_columns}
        update_cols = list(update_columns) if update_columns is not None else [
            c for c in columns if c.lower() not in key_set
        ]
        update_cols = [c for c in update_cols if c.lower() not in key_set]
        sql = f"INSERT INTO {self._qualified(table)} ({col_sql}) VALUES {values_sql}"
        if update_cols:
            assignments = ", ".join(f"{self.quote_ident(c)} = EXCLUDED.{self.quote_ident(c)}" for c in update_cols)
            sql += f" ON CONFLICT ({', '.join(self.quote_ident(k) for k in key_columns)}) DO UPDATE SET {assignments}"
        else:
            sql += f" ON CONFLICT ({', '.join(self.quote_ident(k) for k in key_columns)}) DO NOTHING"
        flat: List[Any] = []
        for row in rows:
            flat.extend(row)
        return sql, flat

    def build_insert_sql(
        self,
        table: str,
        columns: Sequence[str],
        rows: Sequence[Sequence[Any]],
    ) -> Tuple[str, List[Any]]:
        col_sql = ", ".join(self.quote_ident(c) for c in columns)
        row_ph = "(" + ", ".join(["%s"] * len(columns)) + ")"
        values_sql = ", ".join([row_ph] * len(rows))
        sql = f"INSERT INTO {self._qualified(table)} ({col_sql}) VALUES {values_sql}"
        flat: List[Any] = []
        for row in rows:
            flat.extend(row)
        return sql, flat

    # ------------------------------------------------------------------ 断点
    def ensure_checkpoint_table(self, checkpoint_table: str, pk_columns: Sequence[str]) -> None:
        pk_defs = ", ".join(f"{self.quote_ident(f'pk_{i + 1}')} VARCHAR(512) NULL" for i in range(len(pk_columns)))
        sql = (
            f"CREATE TABLE IF NOT EXISTS {self._qualified(checkpoint_table)} ("
            f"task_key VARCHAR(512) PRIMARY KEY, "
            f"{pk_defs}, "
            f"row_count_done BIGINT NOT NULL DEFAULT 0, "
            f"run_dt TIMESTAMP NULL, "
            f"updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP"
            f")"
        )
        self.execute(sql)
        for i in range(len(pk_columns)):
            self.execute(
                f"ALTER TABLE {self._qualified(checkpoint_table)} "
                f"ADD COLUMN IF NOT EXISTS {self.quote_ident(f'pk_{i + 1}')} VARCHAR(512) NULL"
            )

    def read_checkpoint(
        self, checkpoint_table: str, task_key: str, pk_columns: Sequence[str]
    ) -> Union[Tuple[List[Any], int, Any], None]:
        if not self.table_exists(checkpoint_table):
            return None
        names = [f"pk_{i + 1}" for i in range(len(pk_columns))]
        cols = ", ".join(self.quote_ident(n) for n in names)
        _, rows = self.query(
            f"SELECT {cols}, row_count_done, run_dt FROM {self._qualified(checkpoint_table)} WHERE task_key = %s",
            (task_key,),
        )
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
        names = [f"pk_{i + 1}" for i in range(len(pk_columns))]
        all_cols = ["task_key", *names, "row_count_done", "run_dt"]
        col_sql = ", ".join(self.quote_ident(c) for c in all_cols)
        ph = ", ".join(["%s"] * len(all_cols))
        updates = ", ".join(
            f"{self.quote_ident(c)} = EXCLUDED.{self.quote_ident(c)}"
            for c in [*names, "row_count_done", "run_dt"]
        )
        sql = (
            f"INSERT INTO {self._qualified(checkpoint_table)} ({col_sql}) VALUES ({ph}) "
            f"ON CONFLICT (task_key) DO UPDATE SET {updates}, updated_at = CURRENT_TIMESTAMP"
        )
        params = [task_key, *[None if v is None else str(v) for v in pk_values], int(row_count_done), run_dt]
        self.execute(sql, params, commit=commit)

    def drop_checkpoint_row(self, checkpoint_table: str, task_key: str) -> None:
        if self.table_exists(checkpoint_table):
            self.execute(f"DELETE FROM {self._qualified(checkpoint_table)} WHERE task_key = %s", (task_key,))

    # ------------------------------------------------------------------ 错误表
    def ensure_error_table(self, error_table: str) -> None:
        sql = (
            f"CREATE TABLE IF NOT EXISTS {self._qualified(error_table)} ("
            f"id BIGSERIAL PRIMARY KEY, "
            f"task_key VARCHAR(512) NOT NULL, "
            f"target_table VARCHAR(255) NULL, "
            f"pk_range VARCHAR(1024) NULL, "
            f"row_count INT NOT NULL DEFAULT 0, "
            f"error_msg TEXT NULL, "
            f"rows_json TEXT NULL, "
            f"created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP"
            f")"
        )
        self.execute(sql)
        self.execute(
            f"CREATE INDEX IF NOT EXISTS idx_{error_table}_task_key ON {self._qualified(error_table)} (task_key)"
        )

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
            f"(task_key, target_table, pk_range, row_count, error_msg, rows_json) "
            f"VALUES (%s, %s, %s, %s, %s, %s)"
        )
        self.execute(sql, (task_key, target_table, pk_desc, int(row_count), error_msg, rows_json))
