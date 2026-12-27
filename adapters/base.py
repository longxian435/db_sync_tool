"""数据库适配层抽象基类。

所有数据库（Oracle / MySQL / PostgreSQL）都实现同一套最小接口：
- query()                     执行单条查询，返回 (列名列表, 行列表)
- fetch_page()                按键集分页读取（千万级数据分批），每次调用是独立查询
- stream_batches()            服务端游标流式分批读取（无主键时使用）
- upsert_batch() / insert_batch()   批量写入（多行语句）
- read_checkpoint() / write_checkpoint()  断点续传位点（存放在目标库）
- ensure_error_table() / write_error_rows() 错误行落表

“目标端”只要求 MySQL / PostgreSQL（需要 upsert 能力）；Oracle 作为源端（也实现了写入接口以备扩展）。
"""


from abc import ABC, abstractmethod
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Any, Callable, Iterator, List, Sequence, Tuple, Union


class SyncError(Exception):
    """同步过程中可预期的错误基类。"""


class AdapterError(SyncError):
    """数据库操作失败。"""


@dataclass
class TargetColumn:
    """表的一个列定义。"""

    name: str
    nullable: bool = True
    default: Any = None
    extra: str = ""        # 驱动返回的扩展信息，如 MySQL 的 "auto_increment"、PG/Oracle 的 "identity"/"generated"
    data_type: str = ""    # 小写数据类型名，如 varchar / number / timestamp

    def is_auto_generated(self) -> bool:
        """是否自增/标识/生成列（作为目标表写入时应跳过）。"""
        text = (self.extra or "").lower()
        return any(k in text for k in ("auto_increment", "identity", "generated"))

    def is_virtual(self) -> bool:
        """是否虚拟列/计算列（作为源表读取时应跳过，不能写入）。"""
        text = (self.extra or "").lower()
        return "generated" in text or "virtual" in text


class BaseAdapter(ABC):
    """数据库适配器基类。同步引擎只依赖这里定义的方法。"""

    db_type: str = ""

    def __init__(self, config: dict):
        self.config = config

    # ------------------------------------------------------------------ 连接管理
    @abstractmethod
    def connect(self) -> None:
        """建立（或重建）连接。"""

    @abstractmethod
    def close(self) -> None:
        """关闭连接，幂等。"""

    @abstractmethod
    def ping(self) -> bool:
        """检查连接是否可用，不可用时抛 AdapterError。"""

    @contextmanager
    def reconnect_guard(self, label: str = "") -> Iterator[None]:
        """连接断开类错误时自动重连一次，然后原样上抛由上层重试。

        - 只重连“断连 / 超时”这类瞬时错误；业务错误（如数据不合法）原样抛出；
        - contextmanager 捕获异常后不能再 yield（否则任何 Python 版本都会报
          RuntimeError: generator didn't stop after throw()），故重连后 re-raise，
          写入路径由引擎的整批重试兜底。
        """
        try:
            yield
        except Exception as exc:  # noqa: BLE001 - 驱动异常类型各异，按特征判断
            if not self.is_connection_error(exc):
                raise
            self.close()
            self.connect()
            raise

    @staticmethod
    def is_connection_error(exc: BaseException) -> bool:
        text = f"{type(exc).__name__}: {exc}".lower()
        markers = (
            "lost connection", "gone away", "server has gone away", "connection reset",
            "connection refused", "broken pipe", "timed out", "operationalerror 2013",
            "operationalerror 2006", "ora-03113", "ora-03114", "ora-12541", "ora-12571",
            "ora-12170", "dpi-1080", "server closed the connection", "interfaceerror",
        )
        return any(m in text for m in markers)

    # ------------------------------------------------------------------ 标识符
    @abstractmethod
    def quote_ident(self, name: str) -> str:
        """安全引用标识符（防止 SQL 注入）。"""

    def placeholder(self, index: int) -> str:
        """第 index（从 1 开始）个绑定参数的占位符。"""
        return "%s"

    def limit_sql(self, sql: str, limit: int) -> str:
        """给 SELECT 语句加上取前 limit 行的限制。"""
        return f"{sql} LIMIT {int(limit)}"

    def resolve_table(self, table: str) -> str:
        """把用户写的表名解析为库中实际表名（默认原样返回，Oracle 覆盖为大小写不敏感匹配）。"""
        return table

    def qualified_table(self, table: str) -> str:
        """带 schema 的引用表名（默认只引用表名，PG/Oracle 覆盖为追加 schema/owner）。"""
        return self.quote_ident(table)

    # ------------------------------------------------------------------ 元数据
    @abstractmethod
    def list_tables(self, schema: Union[str, None] = None) -> List[str]:
        """列出库中已有的表名。"""

    @abstractmethod
    def get_columns(self, table: str, schema: Union[str, None] = None) -> List[TargetColumn]:
        """读取表的列定义（按列顺序）。"""

    @abstractmethod
    def get_unique_keys(self, table: str, schema: Union[str, None] = None) -> List[List[str]]:
        """读取表上的唯一约束/唯一索引/主键（每项为列名列表）。"""

    @abstractmethod
    def current_timestamp(self) -> Any:
        """数据库当前时间（用于 run_dt，保证使用目标数据库的时钟）。"""

    # ------------------------------------------------------------------ 查询
    @abstractmethod
    def query(self, sql: str, params: Union[Sequence[Any], None] = None) -> Tuple[List[str], List[tuple]]:
        """执行 SELECT，返回 (列名, 行)。"""

    @abstractmethod
    def execute(
        self, sql: str, params: Union[Sequence[Any], None] = None, *, commit: bool = True, auto_reconnect: bool = True
    ) -> int:
        """执行单条写语句，返回受影响行数。

        commit=False 时留在事务中，由调用方稍后 commit()/rollback() 实现一批多语句的原子写入。
        auto_reconnect=False 时断连错误直接抛给调用方，由调用方决定整批重试还是重连。
        """

    @abstractmethod
    def commit(self) -> None:
        """提交当前事务。"""

    @abstractmethod
    def rollback(self) -> None:
        """回滚当前事务（连接已断时忽略错误）。"""

    @abstractmethod
    def fetch_page(self, sql: str, params: Union[Sequence[Any], None]) -> List[tuple]:
        """执行一条“已带行数限制”的分页查询并取回本页全部行。"""

    @abstractmethod
    def stream_batches(
        self,
        sql_builder: Callable[[Callable[[int], str]], str],
        params: Union[Sequence[Any], None],
        batch_size: int,
    ) -> Iterator[List[tuple]]:
        """用服务端游标（不把千万行一次性读入内存）逐批产出数据行。

        sql_builder(ph) 接收“占位符生成函数” ph(index)->str（index 从 1 开始）并返回完整 SQL，
        各适配器传入自己的 ph 以保证绑定参数语法正确（%s / :1）。
        """

    # ------------------------------------------------------------------ 写入
    @abstractmethod
    def build_upsert_sql(
        self,
        table: str,
        columns: Sequence[str],
        rows: Sequence[Sequence[Any]],
        key_columns: Sequence[str],
        update_columns: Union[Sequence[str], None],
    ) -> Tuple[str, List[Any]]:
        """生成多行 upsert 语句及扁平参数列表。

        key_columns: 冲突检测的唯一键列；update_columns: 冲突时要更新的列（None = 除键外全部列）。
        """

    @abstractmethod
    def build_insert_sql(
        self,
        table: str,
        columns: Sequence[str],
        rows: Sequence[Sequence[Any]],
    ) -> Tuple[str, List[Any]]:
        """生成多行 INSERT 语句及扁平参数列表。"""

    def upsert_batch(
        self,
        table: str,
        columns: Sequence[str],
        rows: Sequence[Sequence[Any]],
        key_columns: Sequence[str],
        update_columns: Union[Sequence[str], None] = None,
    ) -> int:
        if not rows:
            return 0
        sql, flat_params = self.build_upsert_sql(table, columns, rows, key_columns, update_columns)
        return self.execute(sql, flat_params)

    def insert_batch(
        self,
        table: str,
        columns: Sequence[str],
        rows: Sequence[Sequence[Any]],
    ) -> int:
        if not rows:
            return 0
        sql, flat_params = self.build_insert_sql(table, columns, rows)
        return self.execute(sql, flat_params)

    @abstractmethod
    def max_rows_per_statement(self, column_count: int) -> int:
        """受语句长度 / 绑定变量个数上限约束，一条写语句最多放多少行。"""

    def split_rows(
        self, rows: Sequence[Sequence[Any]], column_count: int
    ) -> Iterator[List[Sequence[Any]]]:
        """按数据库上限（单语句最大行数 + 估算字节数）把一批行拆成若干条可执行的写语句。"""
        max_rows = max(1, self.max_rows_per_statement(column_count))
        size_limit = int(self.config.get("max_batch_sql_bytes", 8 * 1024 * 1024))
        chunk: List[Sequence[Any]] = []
        est = 0
        for row in rows:
            row_size = 160 + 110 * column_count
            for v in row:
                if isinstance(v, (bytes, bytearray, memoryview)):
                    row_size += len(v) * 2 + 20
                elif isinstance(v, str):
                    row_size += len(v.encode("utf-8", "surrogatepass")) * 2 + 10
            if chunk and (est + row_size > size_limit or len(chunk) >= max_rows):
                yield chunk
                chunk, est = [], 0
            chunk.append(row)
            est += row_size
        if chunk:
            yield chunk

    # ------------------------------------------------------------------ 断点
    @abstractmethod
    def ensure_checkpoint_table(self, checkpoint_table: str, pk_columns: Sequence[str]) -> None:
        """断点表不存在时自动创建。"""

    @abstractmethod
    def read_checkpoint(
        self, checkpoint_table: str, task_key: str, pk_columns: Sequence[str]
    ) -> Union[Tuple[List[Any], int, Any], None]:
        """读取上次成功的断点：(最后一行的主键值列表, 已同步行数, 当时的 run_dt)；没有则返回 None。"""

    @abstractmethod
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
        """记录本批成功后最后一行的位点。

        commit=False 时留在当前事务中，与数据写入同一事务提交，保证断点与数据一致。
        """

    @abstractmethod
    def drop_checkpoint_row(self, checkpoint_table: str, task_key: str) -> None:
        """删除指定任务的位点（同步完整成功后清理）。"""

    # ------------------------------------------------------------------ 错误表
    @abstractmethod
    def ensure_error_table(self, error_table: str) -> None:
        """错误表不存在时自动创建。"""

    @abstractmethod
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
        """写入一条错误记录（错误行 JSON 或整批样本 + 错误信息）。"""
