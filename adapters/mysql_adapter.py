"""MySQL 适配器（基于 PyMySQL）。"""


from typing import Any, Callable, Dict, Iterator, List, Sequence, Tuple, Union

from .base import AdapterError, BaseAdapter, TargetColumn

# 单条预处理语句的占位符总数上限（MySQL 16MB 协议包对预处理语句元数据的限制约 65535）。
MAX_PLACEHOLDERS = 60_000


class MySQLAdapter(BaseAdapter):
    db_type = "mysql"

    def __init__(self, config: dict):
        super().__init__(config)
        self.conn = None
        self._database = config.get("database")
        if not self._database:
            raise AdapterError("MySQL 配置缺少 database")

    # ------------------------------------------------------------------ 连接管理
    def _connect_kwargs(self) -> dict:
        return dict(
            host=self.config.get("host", "127.0.0.1"),
            port=int(self.config.get("port", 3306)),
            user=self.config["user"],
            password=self.config["password"],
            database=self._database,
            charset=self.config.get("charset", "utf8mb4"),
            connect_timeout=int(self.config.get("connect_timeout", 30)),
            read_timeout=int(self.config.get("read_timeout", 600)),
            write_timeout=int(self.config.get("write_timeout", 600)),
            autocommit=False,
        )

    def connect(self) -> None:
        import pymysql

        self.close()
        self.conn = pymysql.connect(cursorclass=pymysql.cursors.Cursor, **self._connect_kwargs())

    def close(self) -> None:
        if self.conn is not None:
            try:
                self.conn.close()
            except Exception:  # noqa: BLE001
                pass
            self.conn = None

    def ping(self) -> bool:
        if self.conn is None:
            raise AdapterError("MySQL 未连接")
        self.conn.ping(reconnect=True)
        return True

    def _conn(self):
        if self.conn is None:
            self.connect()
        return self.conn

    @property
    def database(self) -> str:
        return self._database

    def quote_ident(self, name: str) -> str:
        return "`" + name.replace("`", "``") + "`"

    # ------------------------------------------------------------------ 元数据
    def list_tables(self, schema: Union[str, None] = None) -> List[str]:
        db = schema or self._database
        _, rows = self.query(
            "SELECT TABLE_NAME FROM information_schema.TABLES WHERE TABLE_SCHEMA = %s", (db,)
        )
        return [r[0] for r in rows]

    def get_columns(self, table: str, schema: Union[str, None] = None) -> List[TargetColumn]:
        db = schema or self._database
        _, rows = self.query(
            "SELECT COLUMN_NAME, IS_NULLABLE, COLUMN_DEFAULT, EXTRA, DATA_TYPE "
            "FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = %s AND TABLE_NAME = %s "
            "ORDER BY ORDINAL_POSITION",
            (db, table),
        )
        out = []
        for name, nullable, default, extra, data_type in rows:
            extra_l = (extra or "").lower()
            flags = []
            if "auto_increment" in extra_l:
                flags.append("auto_increment")
            # EXTRA 里的 DEFAULT_GENERATED 只是“默认值是表达式”，不是计算列
            if "virtual generated" in extra_l or "stored generated" in extra_l:
                flags.append("generated")
            out.append(
                TargetColumn(
                    name=name,
                    nullable=(nullable == "YES"),
                    default=default,
                    extra=" ".join(flags),
                    data_type=(data_type or "").lower(),
                )
            )
        return out

    def get_unique_keys(self, table: str, schema: Union[str, None] = None) -> List[List[str]]:
        db = schema or self._database
        _, rows = self.query(
            "SELECT INDEX_NAME, COLUMN_NAME FROM information_schema.STATISTICS "
            "WHERE TABLE_SCHEMA = %s AND TABLE_NAME = %s AND NON_UNIQUE = 0 "
            "ORDER BY INDEX_NAME, SEQ_IN_INDEX",
            (db, table),
        )
        keys: Dict[str, List[str]] = {}
        for index_name, column in rows:
            keys.setdefault(index_name, []).append(column)
        return list(keys.values())

    def current_timestamp(self) -> Any:
        _, rows = self.query("SELECT NOW()")
        return rows[0][0]

    def table_exists(self, table: str, schema: Union[str, None] = None) -> bool:
        db = schema or self._database
        _, rows = self.query(
            "SELECT 1 FROM information_schema.TABLES WHERE TABLE_SCHEMA = %s AND TABLE_NAME = %s",
            (db, table),
        )
        return bool(rows)

    # ------------------------------------------------------------------ 查询 / 执行
    def query(self, sql: str, params: Union[Sequence[Any], None] = None) -> Tuple[List[str], List[tuple]]:
        with self.reconnect_guard():
            cur = self._conn().cursor()
            try:
                cur.execute(sql, params)
                columns = [d[0] for d in cur.description] if cur.description else []
                return columns, list(cur.fetchall())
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
            affected = cur.execute(sql, params)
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
            cur = self._conn().cursor()
            try:
                cur.execute(sql, params)
                return list(cur.fetchall())
            finally:
                cur.close()

    def stream_batches(
        self,
        sql_builder: Callable[[Callable[[int], str]], str],
        params: Union[Sequence[Any], None],
        batch_size: int,
    ) -> Iterator[List[tuple]]:
        import pymysql.cursors

        with self.reconnect_guard():
            # 独立连接做流式读取：SSCursor 会长时间占用连接，不能和写入共用同一连接
            stream = pymysql.connect(cursorclass=pymysql.cursors.SSCursor, **{**self._connect_kwargs(), "autocommit": True})
            try:
                cur = stream.cursor()
                try:
                    cur.execute(sql_builder(self.placeholder), params or ())
                    while True:
                        rows = cur.fetchmany(batch_size)
                        if not rows:
                            break
                        yield list(rows)
                finally:
                    cur.close()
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
        # 无论调用方传什么，冲突时都不更新键列
        update_cols = [c for c in update_cols if c.lower() not in key_set]

        sql = f"INSERT INTO {self.quote_ident(table)} ({col_sql}) VALUES {values_sql}"
        if update_cols:
            assignments = ", ".join(
                f"{self.quote_ident(c)} = VALUES({self.quote_ident(c)})" for c in update_cols
            )
            sql += f" ON DUPLICATE KEY UPDATE {assignments}"
        else:
            # 没有可更新的列时，用“键列赋值为自身”保证冲突时不报错也不改数据
            k = self.quote_ident(key_columns[0])
            sql += f" ON DUPLICATE KEY UPDATE {k} = {k}"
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
        sql = f"INSERT INTO {self.quote_ident(table)} ({col_sql}) VALUES {values_sql}"
        flat: List[Any] = []
        for row in rows:
            flat.extend(row)
        return sql, flat

    # ------------------------------------------------------------------ 断点
    def ensure_checkpoint_table(self, checkpoint_table: str, pk_columns: Sequence[str]) -> None:
        # pk_i 列均为可空：不同任务的主键列数可以不同，共用同一张断点表
        pk_defs = ", ".join(f"{self.quote_ident(f'pk_{i + 1}')} VARCHAR(512) NULL" for i in range(len(pk_columns)))
        sql = (
            f"CREATE TABLE IF NOT EXISTS {self.quote_ident(checkpoint_table)} ("
            f"task_key VARCHAR(512) NOT NULL, "
            f"{pk_defs}, "
            f"row_count_done BIGINT NOT NULL DEFAULT 0, "
            f"run_dt DATETIME NULL, "
            f"updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP, "
            f"PRIMARY KEY (task_key)"
            f") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4"
        )
        self.execute(sql)
        # 已有断点表若是为单列主键任务创建的，补齐缺少的 pk_i 列
        self._ensure_columns(checkpoint_table, [f"pk_{i + 1}" for i in range(len(pk_columns))])

    def _ensure_columns(self, table: str, columns: Sequence[str]) -> None:
        _, rows = self.query(
            "SELECT COLUMN_NAME FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = %s AND TABLE_NAME = %s",
            (self._database, table),
        )
        existing = {r[0].lower() for r in rows}
        for col in columns:
            if col.lower() not in existing:
                self.execute(
                    f"ALTER TABLE {self.quote_ident(table)} ADD COLUMN {self.quote_ident(col)} VARCHAR(512) NULL"
                )

    def read_checkpoint(
        self, checkpoint_table: str, task_key: str, pk_columns: Sequence[str]
    ) -> Union[Tuple[List[Any], int, Any], None]:
        if not self.table_exists(checkpoint_table):
            return None
        names = [f"pk_{i + 1}" for i in range(len(pk_columns))]
        cols = ", ".join(self.quote_ident(n) for n in names)
        _, rows = self.query(
            f"SELECT {cols}, row_count_done, run_dt FROM {self.quote_ident(checkpoint_table)} WHERE task_key = %s",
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
            f"{self.quote_ident(c)} = VALUES({self.quote_ident(c)})"
            for c in [*names, "row_count_done", "run_dt"]
        )
        sql = (
            f"INSERT INTO {self.quote_ident(checkpoint_table)} ({col_sql}) VALUES ({ph}) "
            f"ON DUPLICATE KEY UPDATE {updates}"
        )
        params = [task_key, *[None if v is None else str(v) for v in pk_values], int(row_count_done), run_dt]
        self.execute(sql, params, commit=commit)

    def drop_checkpoint_row(self, checkpoint_table: str, task_key: str) -> None:
        if self.table_exists(checkpoint_table):
            self.execute(f"DELETE FROM {self.quote_ident(checkpoint_table)} WHERE task_key = %s", (task_key,))

    # ------------------------------------------------------------------ 错误表
    def ensure_error_table(self, error_table: str) -> None:
        sql = (
            f"CREATE TABLE IF NOT EXISTS {self.quote_ident(error_table)} ("
            f"id BIGINT NOT NULL AUTO_INCREMENT, "
            f"task_key VARCHAR(512) NOT NULL, "
            f"target_table VARCHAR(255) NULL, "
            f"pk_range VARCHAR(1024) NULL, "
            f"row_count INT NOT NULL DEFAULT 0, "
            f"error_msg TEXT NULL, "
            f"rows_json LONGTEXT NULL, "
            f"created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP, "
            f"PRIMARY KEY (id), "
            f"KEY idx_task_key (task_key)"
            f") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4"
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
            f"INSERT INTO {self.quote_ident(error_table)} "
            f"(task_key, target_table, pk_range, row_count, error_msg, rows_json) "
            f"VALUES (%s, %s, %s, %s, %s, %s)"
        )
        self.execute(sql, (task_key, target_table, pk_desc, int(row_count), error_msg, rows_json))
