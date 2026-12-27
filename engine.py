"""同步引擎：读取 -> 字段映射/转换 -> 批量写入（含重试、错误表、断点续传）。

数据流（千万级数据量下的内存与事务控制）：

    keyset 分页（按主键 WHERE (k1,k2) > (v1,v2) ORDER BY k1,k2 LIMIT/FETCH N）
      └─ 每页 N 行 -> 目标列映射（inst_cde <- MULTI_TENANCY_ID 等）-> 多行 INSERT ... ON DUPLICATE KEY UPDATE
            └─ 整页多条写入语句在同一事务提交（upsert/insert）
            └─ 失败：整批重试 max_attempts 次 -> 仍失败则写错误表并按 on_batch_failure 处理

关键约定：
- 源端列名按数据库元数据返回的实际大小写匹配；目标端列名同理；
- primary_key 写源端列名；upsert 的冲突键由它经 column_mapping 映射得到，也可显式 upsert_key；
- extra_columns 的值：$org_code -> 机构号，$run_dt -> 本次同步日期，其余按常量；
- 映射与转换在内存中逐批完成：每批只保留一页数据，常驻内存与总行数无关。
"""


import datetime as _dt
import json
import logging
import re
import time
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Sequence, Set, Tuple, Union

from adapters import BaseAdapter, SyncError
from config import TaskSpec

logger = logging.getLogger("db_sync_tool.engine")

_VAR_RE = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)\}|\$([A-Za-z_][A-Za-z0-9_]*)")


class SyncAborted(SyncError):
    """同步中止（数据错误重试耗尽等）。"""


class SchemaError(SyncError):
    """源/目标表结构不符合约定。"""


@dataclass
class SyncResult:
    task: str
    table: str
    target_table: str
    org_code: Union[str, None]
    mode: str
    status: str          # success | failed
    source_rows: int = 0
    written_rows: int = 0
    error_batches: int = 0
    resumed_from: Union[List[Any], None] = None
    run_dt: Any = None
    elapsed_seconds: float = 0.0
    error: Union[str, None] = None
    batches: int = 0

    def to_dict(self) -> dict:
        d = self.__dict__.copy()
        if isinstance(d.get("run_dt"), (_dt.datetime, _dt.date)):
            d["run_dt"] = d["run_dt"].isoformat()
        return d


# ---------------------------------------------------------------------------- 变量 / 条件模板
def compile_template(template: str, variables: Dict[str, Any], ph: Callable[[int], str]) -> Tuple[str, List[Any]]:
    """把条件模板编译为 SQL 片段 + 绑定参数。

    支持 ``${org_code}``、``$org_code`` 以及 ``'{org_code}'`` 三种写法；
    只要变量出现在模板中，就替换为绑定参数占位符（不拼接进 SQL 文本，杜绝注入）。
    模板里引用 ``$run_dt`` 时同样生成占位参数，值由调用方放在 variables 中。
    """
    params: List[Any] = []
    pieces: List[str] = []
    i = 0
    n = len(template)
    while i < n:
        ch = template[i]
        # 模式 A: '${var}' 或 '{var}'（带单引号，整体替换为占位符）
        if ch == "'":
            end = template.find("'", i + 1)
            if end > i:
                inner = template[i + 1:end]
                m = re.fullmatch(r"\$\{([A-Za-z_][A-Za-z0-9_]*)\}|\{([A-Za-z_][A-Za-z0-9_]*)\}", inner)
                if m:
                    name = m.group(1) or m.group(2)
                    if name in variables:
                        params.append(variables[name])
                        pieces.append(ph(len(params)))
                        i = end + 1
                        continue
        # 模式 B: ${var} / $var
        m = _VAR_RE.match(template, i)
        if m:
            name = m.group(1) or m.group(2)
            if name in variables:
                params.append(variables[name])
                pieces.append(ph(len(params)))
                i = m.end()
                continue
        pieces.append(ch)
        i += 1
    return "".join(pieces), params


# 模板里引用的列名：裸标识符（非变量、非字符串字面量、非函数调用），用于大小写回退解析
_SQL_KEYWORDS = {
    "and", "or", "not", "in", "is", "null", "like", "between", "exists", "true", "false",
    "where", "order", "by", "asc", "desc", "case", "when", "then", "else", "end", "cast", "as",
    "interval", "current_date", "current_timestamp", "date", "timestamp", "to_date", "to_char",
}


def resolve_template_columns(
    template: str, source_columns: Sequence[str], quote: Callable[[str], str]
) -> str:
    """把模板里的裸列名（不加引号的标识符）替换为源表实际列名的引用形式。

    解决“配置里写 ORG_CODE，但 PostgreSQL 源表实际列是加引号的大写/小写 org_code”的差异：
    - 裸标识符按大小写不敏感匹配源表列名（唯一命中时），替换为 quote(实际列名)
      （PG: "ORG_CODE"；MySQL: `ORG_CODE`；Oracle: "ORG_CODE"）
    - 字符串字面量 '...'、双引号标识符 "..."（视为用户精确指定）、变量 ${x}/$x、函数名 f(...) 原样保留。
    """
    if not source_columns:
        return template
    lookup: Dict[str, str] = {}
    for c in source_columns:
        lookup.setdefault(c.lower(), c)

    out: List[str] = []
    i, n = 0, len(template)
    while i < n:
        ch = template[i]
        if ch == "'":  # 单引号字符串字面量原样保留
            j = template.find("'", i + 1)
            j = n - 1 if j == -1 else j
            out.append(template[i:j + 1])
            i = j + 1
            continue
        if ch == '"':  # 双引号标识符：用户已精确指定，原样保留
            j = template.find('"', i + 1)
            j = n - 1 if j == -1 else j
            out.append(template[i:j + 1])
            i = j + 1
            continue
        if ch == "$":
            m = _VAR_RE.match(template, i)
            if m:
                out.append(m.group(0))
                i = m.end()
                continue
        if ch.isalpha() or ch == "_":
            j = i
            while j < n and (template[j].isalnum() or template[j] == "_"):
                j += 1
            word = template[i:j]
            prev = template[:i].rstrip()[-1:] or ""
            nxt = template[j:].lstrip()[:1] or ""
            is_func_call = nxt == "("
            if not is_func_call and word.lower() not in _SQL_KEYWORDS and prev != ":" and word.lower() in lookup:
                out.append(quote(lookup[word.lower()]))
            else:
                out.append(word)
            i = j
            continue
        out.append(ch)
        i += 1
    return "".join(out)


# ---------------------------------------------------------------------------- 字段映射计划
@dataclass
class ColumnPlan:
    source_cols: List[str]      # 从源端 SELECT 的列（顺序）
    target_cols: List[str]      # 写入目标端的列（顺序）：前 len(source_cols) 个与源列一一对应，其后为 extra 常量列
    constants: List[Any]        # 与 target_cols 等长：源列段为 None（取行值），常量段为实际值
    pk_source_idx: List[int]    # primary_key 在 source_cols 中的下标（分页/断点用）
    upsert_key: List[str]       # 目标端冲突键列
    update_columns: Union[List[str], None]  # upsert 冲突时更新的目标列
    pk_kinds: List[str] = field(default_factory=list)  # 每个主键列的取值类型：int/float/datetime/date/str
    # 源表实际列名（含引号列/虚拟列，仅用于 where 模板里裸列名的大小写回退解析）
    column_aliases: List[str] = field(default_factory=list)


def _pk_kind_from_datatype(data_type: str) -> str:
    t = (data_type or "").lower()
    if any(k in t for k in ("timestamp",)):
        return "datetime"
    if t == "date":
        return "date"
    if any(k in t for k in ("int", "number", "numeric", "decimal", "serial")):
        return "int"
    if any(k in t for k in ("float", "double", "real")):
        return "float"
    return "str"


def _coerce_pk(kind: str, value: Any) -> Any:
    """断点位点以字符串存储；按主键类型还原为源端可比较的 Python 值。"""
    if value is None or kind == "str":
        return value
    if kind == "int":
        try:
            return int(str(value))
        except ValueError:
            try:
                return int(float(str(value)))
            except ValueError:
                return value
    if kind == "float":
        try:
            return float(str(value))
        except ValueError:
            return value
    if kind == "datetime":
        return _parse_iso_datetime(value)
    if kind == "date":
        return _parse_iso_date(value)
    return value


def _parse_iso_datetime(value: Any) -> Any:
    """datetime.fromisoformat 是 3.7+ API；3.6 用正则解析常见格式兜底（3.7+ 行为不变）。"""
    txt = str(value).strip()
    if hasattr(_dt.datetime, "fromisoformat"):
        try:
            return _dt.datetime.fromisoformat(txt)
        except ValueError:
            return value
    m = re.match(r"^(\d{4})-(\d{1,2})-(\d{1,2})[T ](\d{1,2}):(\d{2})(?::(\d{2}))?(?:\.(\d{1,6}))?", txt)
    if not m:
        return value
    y, mo, d, h, mi, s, frac = m.groups()
    try:
        return _dt.datetime(int(y), int(mo), int(d), int(h), int(mi), int(s or 0), int((frac or "").ljust(6, "0")))
    except ValueError:
        return value


def _parse_iso_date(value: Any) -> Any:
    """date.fromisoformat 是 3.7+ API；3.6 用 strptime 兜底（3.7+ 行为不变）。"""
    txt = str(value).strip()[:10]
    if hasattr(_dt.date, "fromisoformat"):
        try:
            return _dt.date.fromisoformat(txt)
        except ValueError:
            return value
    try:
        return _dt.datetime.strptime(txt, "%Y-%m-%d").date()
    except ValueError:
        return value


# ---------------------------------------------------------------------------- 结构校验
class SchemaValidator:
    """校验源/目标表结构，并推导字段映射计划。"""

    def __init__(self, spec: TaskSpec, source: BaseAdapter, target: BaseAdapter):
        self.spec = spec
        self.sync = spec.sync
        self.source = source
        self.target = target

    def resolve(self, run_dt: Any) -> ColumnPlan:
        spec, sync = self.spec, self.sync
        src_cols = self.source.get_columns(spec.table, spec.source_schema)
        if not src_cols:
            raise SchemaError(f"源表不存在或无权访问: {spec.table}（schema={spec.source_schema or '默认'}）")
        tgt_cols = self.target.get_columns(spec.target_table, spec.target_schema)
        if not tgt_cols:
            raise SchemaError(f"目标表不存在或无权访问: {spec.target_table}（schema={spec.target_schema or '默认'}）")
        src_by_name = {c.name: c for c in src_cols}
        tgt_by_name = {c.name: c for c in tgt_cols}

        # ---- 配置里写的列名大小写与库中实际不一致时（如 PG 小写 id / MySQL 大写 ID），
        #      按“忽略大小写且唯一匹配”解析为库中实际列名；有歧义则保持原样，后续报错里能看到真实列名。
        def _resolve_name(wanted: str, pool: Dict[str, str], db_label: str) -> str:
            if wanted in pool:
                return wanted
            matches = [real for real in pool if real.lower() == wanted.lower()]
            if len(matches) == 1:
                logger.info("%s 列名 %r 按实际列名 %r 使用（大小写不敏感匹配）", db_label, wanted, matches[0])
                return matches[0]
            return wanted

        tgt_name_map = {c: _resolve_name(c, tgt_by_name, "目标表") for c in tgt_by_name}
        def _resolve_src(name: str) -> str:
            if name in src_by_name:
                return name
            matches = [real for real in src_by_name if real.lower() == name.lower()]
            return matches[0] if len(matches) == 1 else name

        mapping = {tgt_name_map.get(t, t): _resolve_src(s)
                   for t, s in (sync.get("column_mapping") or {}).items()}   # {目标列: 源列}

        def _target_for_source(src_name: str, consumed: Set[str]) -> Union[str, None]:
            """源列没显式映射时找目标表里的同名列：
            先精确匹配；没有精确匹配时，再看目标表里是否有唯一的大小写不敏感同名（PG 源小写 -> MySQL 目标大写）。"""
            if src_name in tgt_by_name:
                return src_name
            cands = [t for t in tgt_by_name if t.lower() == src_name.lower() and t not in consumed]
            return cands[0] if len(cands) == 1 else None

        def _source_for_target(tname: str, consumed_targets: Set[str], consumed_src: Set[str]) -> Union[str, None]:
            """目标列没显式来源时找源表里的同名列（精确优先，其次大小写不敏感唯一匹配）。"""
            if tname in src_by_name and tname not in consumed_src:
                return tname
            cands = [s for s in src_by_name if s.lower() == tname.lower() and s not in consumed_src]
            return cands[0] if len(cands) == 1 else None
        extra = {tgt_name_map.get(t, t): v for t, v in (sync.get("extra_columns") or {}).items()}  # {目标列: 常量 | $builtin}
        exclude = {next((real for real in src_by_name if real.lower() == c.lower()), c)
                   for c in (sync.get("exclude_columns") or [])}
        auto_inc = {next((real for real in tgt_by_name if real.lower() == c.lower()), c)
                    for c in (sync.get("auto_increment_columns") or [])}
        auto_inc |= {c.name for c in tgt_cols if c.is_auto_generated()}   # 目标表自增/生成列一律跳过

        # ---- 配置项本身是否有效
        unknown_extra = [c for c in extra if c not in tgt_by_name]
        if unknown_extra:
            raise SchemaError(f"extra_columns 中的列 {unknown_extra} 在目标表 {spec.target_table} 中不存在")
        unknown_map_tgt = [c for c in mapping if c not in tgt_by_name]
        if unknown_map_tgt:
            raise SchemaError(f"column_mapping 的目标列 {unknown_map_tgt} 在目标表 {spec.target_table} 中不存在")
        unknown_map_src = [c for c in mapping.values() if c not in src_by_name]
        if unknown_map_src:
            raise SchemaError(f"column_mapping 的源列 {unknown_map_src} 在源表 {spec.table} 中不存在")
        dup_tgt = [c for c in mapping if mapping[c] in mapping and c != mapping[c]]
        if dup_tgt:
            raise SchemaError(f"column_mapping 存在重复映射的目标列: {dup_tgt}")
        for c in auto_inc:
            if c not in tgt_by_name:
                raise SchemaError(f"auto_increment_columns 中的列 {c} 在目标表 {spec.target_table} 中不存在")
        unknown_excl = [c for c in exclude if c not in src_by_name and c not in tgt_by_name]
        if unknown_excl:
            raise SchemaError(f"exclude_columns 中的列 {unknown_excl} 在源/目标表中都不存在")
        dup_extra = [c for c in extra if c in auto_inc]
        if dup_extra:
            raise SchemaError(f"extra_columns 不能包含自增列 {dup_extra}")
        mapped_sources = set(mapping.values())
        overlap = [c for c in mapping if c in extra]
        if overlap:
            raise SchemaError(f"列 {overlap} 同时出现在 column_mapping 与 extra_columns 中")
        # mapping 的源列若又作为同名目标列直传，会造成重复
        for tgt, src in mapping.items():
            if src == tgt and tgt not in extra:
                raise SchemaError(f"column_mapping 中 {tgt}: {src} 是自身映射，无需配置")

        # ---- 目标表有、但没有任何来源的必填列（无默认值且非自增）
        missing: List[str] = []
        for tc in tgt_cols:
            if tc.name in auto_inc or tc.name in extra or tc.name in mapping:
                continue
            if tc.name in exclude:
                continue
            if _source_for_target(tc.name, set(mapping.keys()), set(mapping.values())) is not None:
                continue
            if tc.nullable or tc.default is not None or tc.is_auto_generated():
                continue
            missing.append(tc.name)
        if missing:
            raise SchemaError(
                f"目标表 {spec.target_table} 的非空列 {missing} 在源表 {spec.table} 中没有来源，"
                f"且未在 extra_columns / column_mapping / exclude_columns 中配置"
            )

        # ---- 构造列计划：以源列顺序为基准
        reverse_map = {src: tgt for tgt, src in mapping.items()}  # 源列 -> 目标列名
        source_cols: List[str] = []
        target_cols: List[str] = []
        skipped_not_in_target: List[str] = []
        for sc in src_cols:
            name = sc.name
            if sc.is_virtual() or name in exclude:
                continue
            if name in reverse_map:
                tgt_name = reverse_map[name]
            else:
                tgt_name = _target_for_source(name, set(target_cols))
                if tgt_name is None:
                    skipped_not_in_target.append(name)
                    continue
            if tgt_name in auto_inc:
                continue
            if tgt_name not in tgt_by_name:
                skipped_not_in_target.append(name)
                continue
            if tgt_name in target_cols:
                raise SchemaError(f"目标列 {tgt_name} 被多个源列写入（检查 column_mapping）")
            source_cols.append(name)
            target_cols.append(tgt_name)
        if skipped_not_in_target:
            logger.info("源表列 %s 在目标表中不存在，已跳过", skipped_not_in_target)
        # 同名目标表多出的非空列已在上方报错；可空/有默认值的列如果没有来源且不在 mapping/extra 中，交由数据库填默认值

        # ---- extra_columns：常量 / 内置变量列（run_dt、org_code 等由引擎运行时填入）
        extras_resolved: Dict[str, Any] = {}
        for tgt_name, raw in extra.items():
            extras_resolved[tgt_name] = self._resolve_extra_value(tgt_name, raw, run_dt)

        all_target_cols = target_cols + list(extras_resolved.keys())
        if not all_target_cols:
            raise SchemaError(f"没有任何可写入的列: {spec.table} -> {spec.target_table}")

        # ---- 主键（源端列名）：配置大小写与源列不符时按唯一匹配回退
        pk = [_resolve_src(k) for k in sync["primary_key"]]
        if pk:
            missing_pk = [k for k in pk if k not in source_cols]
            if missing_pk:
                raise SchemaError(
                    f"primary_key {missing_pk} 不在源端可读列中（可用源列: {source_cols[:20]}）；"
                    f"检查 primary_key 拼写或 exclude_columns"
                )
        src_idx = {c: i for i, c in enumerate(source_cols)}
        pk_idx = [src_idx[k] for k in pk] if pk else []
        pk_kinds = [_pk_kind_from_datatype(src_by_name[k].data_type) for k in pk] if pk else []

        # ---- upsert 冲突键（目标端列名）
        if sync["mode"] == "upsert":
            if sync.get("upsert_key"):
                upsert_key = [next((c for c in all_target_cols if c.lower() == k.lower()), k) for k in sync["upsert_key"]]
            else:
                upsert_key = [reverse_map.get(k, k) for k in pk]
                upsert_key = [next((c for c in all_target_cols if c.lower() == k.lower()), k) for k in upsert_key]
            missing_uk = [k for k in upsert_key if k not in all_target_cols]
            if missing_uk:
                raise SchemaError(f"upsert 冲突键 {missing_uk} 不在写入列中（写入列: {all_target_cols}）")
            if not sync.get("skip_schema_check", False):
                self._validate_unique_key(upsert_key)
            update_cols = sync.get("update_columns")
            if update_cols is None:
                update_cols = [c for c in all_target_cols if c not in upsert_key]
            else:
                update_cols = [next((c for c in all_target_cols if c.lower() == u.lower()), u) for u in update_cols]
                missing_upd = [c for c in update_cols if c not in all_target_cols]
                if missing_upd:
                    raise SchemaError(f"update_columns 中的列 {missing_upd} 不在写入列中")
        else:
            upsert_key = []
            update_cols = None

        constants: List[Any] = [None] * len(target_cols) + [extras_resolved[c] for c in extras_resolved]
        logger.info(
            "字段映射: 源表 %d 列 -> 写入目标 %d 列（%d 列映射, %d 个额外列, 跳过自增/生成列 %s）",
            len(src_cols), len(all_target_cols), len(mapping), len(extras_resolved), sorted(auto_inc),
        )
        aliases = [c.name for c in src_cols]
        return ColumnPlan(
            source_cols=source_cols,
            target_cols=all_target_cols,
            constants=constants,
            pk_source_idx=pk_idx,
            upsert_key=upsert_key,
            update_columns=update_cols,
            pk_kinds=pk_kinds,
            column_aliases=aliases,
        )

    @staticmethod
    def _resolve_extra_value(col: str, raw: Any, run_dt: Any) -> Any:
        if isinstance(raw, str) and raw.startswith("$"):
            name = raw[1:]
            if name == "run_dt":
                return run_dt
            if name == "org_code":
                return None  # 运行时由引擎按任务填入
        return raw

    def _validate_unique_key(self, upsert_key: List[str]) -> None:
        """upsert 冲突键必须在目标表上存在匹配的唯一索引（MySQL 尤其依赖唯一索引做冲突检测）。"""
        uniq = self.target.get_unique_keys(self.spec.target_table, self.spec.target_schema)
        if not uniq:
            raise SchemaError(
                f"目标表 {self.spec.target_table} 没有主键/唯一索引；upsert 模式要求冲突键 {upsert_key} "
                f"上有主键或唯一索引（可设 skip_schema_check: true 跳过校验）"
            )
        lower_sets = [tuple(k.lower() for k in u) for u in uniq]
        target = tuple(k.lower() for k in upsert_key)
        if target not in lower_sets:
            raise SchemaError(
                f"目标表 {self.spec.target_table} 的唯一索引 {uniq} 中没有与 upsert 冲突键 {upsert_key} 匹配的唯一索引；"
                f"请在该列组上建唯一索引，或用 sync.upsert_key 指定已有唯一键，或设 skip_schema_check: true"
            )


# ---------------------------------------------------------------------------- 引擎
class SyncEngine:
    def __init__(
        self,
        spec: TaskSpec,
        source: BaseAdapter,
        target: BaseAdapter,
        on_batch_committed: Union[Callable[[int, int], None], None] = None,
    ):
        self.spec = spec
        self.sync = spec.sync
        self.source = source
        self.target = target
        self.on_batch_committed = on_batch_committed
        self.log = logger
        self._runtime_vars: Dict[str, Any] = {}
        self._run_dt: Any = None

    @property
    def task_key(self) -> str:
        return (
            f"{self.spec.source['type']}|{self.spec.table}->{self.spec.target['type']}|"
            f"{self.spec.target_table}|org={self.spec.org_code or ''}|mode={self.sync['mode']}"
        )

    # ------------------------------------------------------------------ 主流程
    def run(self) -> SyncResult:
        started = time.monotonic()
        spec, sync = self.spec, self.sync
        result = SyncResult(
            task=spec.name, table=spec.table, target_table=spec.target_table,
            org_code=spec.org_code, mode=sync["mode"], status="failed",
        )
        try:
            variables: Dict[str, Any] = {**spec.vars}
            if spec.org_code is not None:
                variables.setdefault("org_code", spec.org_code)

            # 断点续传时沿用首次同步的 run_dt，保证同一任务的数据 run_dt 一致
            resume = self._load_resume_state()
            now = self.target.current_timestamp()
            self._run_dt = resume["run_dt"] if resume and resume["run_dt"] is not None else now
            variables["run_dt"] = self._run_dt
            self._runtime_vars = variables
            result.run_dt = self._run_dt

            plan = SchemaValidator(spec, self.source, self.target).resolve(self._run_dt)
            self._inject_runtime_constants(plan, variables)
            self._column_aliases = plan.column_aliases

            if sync["mode"] == "replace":
                result = self._run_replace(plan, result, variables)
            elif plan.pk_source_idx:
                result = self._run_keyset(plan, result, variables, resume)
            else:
                result = self._run_stream(plan, result, variables)

            result.status = "success"
            result.elapsed_seconds = round(time.monotonic() - started, 3)
            return result
        except Exception as exc:
            result.status = "failed"
            result.error = f"{type(exc).__name__}: {exc}"
            result.elapsed_seconds = round(time.monotonic() - started, 3)
            raise

    def _inject_runtime_constants(self, plan: ColumnPlan, variables: Dict[str, Any]) -> None:
        """把 extra_columns 里声明的 $org_code 等运行时变量替换为实际值。"""
        n_src = len(plan.source_cols)
        extra = self.sync.get("extra_columns") or {}
        for i in range(n_src, len(plan.target_cols)):
            col = plan.target_cols[i]
            raw = extra.get(col)
            if isinstance(raw, str) and raw.startswith("$"):
                name = raw[1:]
                if name in variables:
                    plan.constants[i] = variables[name]
                elif raw == "$org_code":
                    plan.constants[i] = self.spec.org_code
                else:
                    raise SchemaError(f"extra_columns.{col} 引用了未知变量 {raw}")

    # ------------------------------------------------------------------ 行构造
    @staticmethod
    def _build_target_rows(plan: ColumnPlan, rows: Sequence[Sequence[Any]]) -> List[tuple]:
        n_src = len(plan.source_cols)
        const_tail = tuple(plan.constants[n_src:])
        return [tuple(row[:n_src]) + const_tail for row in rows]

    @staticmethod
    def _pk_values_from_row(plan: ColumnPlan, row: Sequence[Any]) -> List[Any]:
        return [row[i] for i in plan.pk_source_idx]

    # ------------------------------------------------------------------ 写入 + 重试
    def _write_batch(self, plan: ColumnPlan, target_rows: List[tuple], batch_no: int) -> int:
        """把一页数据写入目标端（整页一个事务），失败自动重试，耗尽后抛异常。"""
        retry_cfg = self.sync.get("retry") or {}
        max_attempts = max(1, int(retry_cfg.get("max_attempts", 3)))
        backoff = float(retry_cfg.get("backoff_seconds", 5))
        last_exc: Union[Exception, None] = None
        for attempt in range(1, max_attempts + 1):
            try:
                return self._write_once(plan, target_rows)
            except Exception as exc:  # noqa: BLE001
                last_exc = exc
                self.target.rollback()
                if attempt < max_attempts:
                    wait = backoff * (2 ** (attempt - 1))
                    self.log.warning(
                        "批次 %d 写入失败（第 %d/%d 次尝试）: %s；%.1fs 后重试",
                        batch_no, attempt, max_attempts, exc, wait,
                    )
                    time.sleep(wait)
                    if BaseAdapter.is_connection_error(exc):
                        try:
                            self.target.connect()
                        except Exception as reconnect_exc:  # noqa: BLE001
                            self.log.error("目标库重连失败: %s", reconnect_exc)
                else:
                    self.log.error("批次 %d 写入失败，已重试 %d 次: %s", batch_no, max_attempts, exc)
        assert last_exc is not None
        raise last_exc

    def _write_once(self, plan: ColumnPlan, target_rows: List[tuple]) -> int:
        n_cols = len(plan.target_cols)
        written = 0
        for chunk in self.target.split_rows(target_rows, n_cols):
            if self.sync["mode"] == "upsert":
                sql, flat = self.target.build_upsert_sql(
                    self.spec.target_table, plan.target_cols, chunk, plan.upsert_key, plan.update_columns
                )
            else:
                sql, flat = self.target.build_insert_sql(self.spec.target_table, plan.target_cols, chunk)
            # 同一页的多条语句不提交，最后统一 commit；断连错误抛给上层重试
            self.target.execute(sql, flat, commit=False, auto_reconnect=False)
            written += len(chunk)
        self.target.commit()
        return written

    def _record_error(self, batch_no: int, pk_values: Union[List[Any], None], rows: Sequence[Sequence[Any]], exc: Exception) -> None:
        """把失败的批次写入错误表（错误表自身失败不影响主流程）。"""
        sync = self.sync
        err_table = sync.get("error_table") or "_db_sync_error"
        sample_limit = int(sync.get("error_sample_rows", 50) or 50)
        try:
            sample = rows[:sample_limit]
            rows_json = json.dumps([list(r) for r in sample], ensure_ascii=False, default=str, separators=(",", ":"))
            max_bytes = int(sync.get("max_error_json_bytes", 2 * 1024 * 1024))
            if len(rows_json.encode("utf-8")) > max_bytes:
                kept: List[str] = []
                used = 2
                for r in sample:
                    item = json.dumps(list(r), ensure_ascii=False, default=str, separators=(",", ":"))
                    size = len(item.encode("utf-8"))
                    if used + size > max_bytes:
                        break
                    kept.append(item)
                    used += size + 1
                rows_json = "[" + ",".join(kept) + "]"
            try:
                self.target.ensure_error_table(err_table)
            except Exception:  # noqa: BLE001
                self.target.connect()
                self.target.ensure_error_table(err_table)
            self.target.write_error_rows(
                error_table=err_table,
                task_key=self.task_key,
                target_table=self.spec.target_table,
                error_msg=f"批次 {batch_no}: {type(exc).__name__}: {str(exc)[:4000]}",
                rows_json=rows_json,
                pk_desc=None if pk_values is None else f"after pk={pk_values}",
                row_count=len(rows),
            )
            self.log.info("失败批次已写入错误表 %s（批次 %d，%d 行）", err_table, batch_no, len(rows))
        except Exception as err_exc:  # noqa: BLE001
            self.log.error("写入错误表失败: %s", err_exc)

    # ------------------------------------------------------------------ 断点
    def _use_resume(self, plan: ColumnPlan) -> bool:
        return (
            bool(self.sync.get("resume"))
            and bool(plan.pk_source_idx)
            and self.sync["mode"] in ("upsert", "insert")
        )

    def _load_resume_state(self) -> Union[dict, None]:
        """在结构校验之前读取断点位点（只依赖 primary_key 与目标库断点表）。"""
        sync = self.sync
        if not sync.get("resume") or sync["mode"] not in ("upsert", "insert") or not sync["primary_key"]:
            return None
        table = sync.get("checkpoint_table") or "_db_sync_checkpoint"
        try:
            self.target.ensure_checkpoint_table(table, sync["primary_key"])
            cp = self.target.read_checkpoint(table, self.task_key, sync["primary_key"])
        except Exception as exc:  # noqa: BLE001 - 断点读取失败不阻塞主流程
            self.log.warning("读取断点失败，按首次同步处理: %s", exc)
            return None
        if not cp:
            return None
        pk_vals, done, run_dt = cp
        return {"pk": list(pk_vals), "done": int(done), "run_dt": run_dt}

    def _save_checkpoint(self, plan: ColumnPlan, pk_values: List[Any], done: int) -> None:
        if not self._use_resume(plan):
            return
        table = self.sync.get("checkpoint_table") or "_db_sync_checkpoint"
        self.target.write_checkpoint(
            table, self.task_key, self.spec.sync["primary_key"], pk_values, done, self._run_dt, commit=True
        )

    def _clear_checkpoint(self, plan: ColumnPlan) -> None:
        if not self._use_resume(plan):
            return
        table = self.sync.get("checkpoint_table") or "_db_sync_checkpoint"
        try:
            self.target.drop_checkpoint_row(table, self.task_key)
        except Exception as exc:  # noqa: BLE001
            self.log.warning("清理断点失败（不影响同步结果）: %s", exc)

    # ------------------------------------------------------------------ WHERE chunk 构造
    def _build_where(self, variables: Dict[str, Any], base_index: int, ph: Callable[[int], str]) -> Tuple[str, List[Any]]:
        """由 sync.where、sync.filters 生成基础过滤条件（参数的占位符编号从 base_index+1 开始）。

        若源库是 PostgreSQL 等大小写敏感库、而模板里写的列名大小写与源列不一致（如 ORG_CODE vs org_code），
        只在唯一匹配时替换为源表实际列名（由 SchemaValidator 生成的 column_aliases 决定）。
        """
        sync = self.sync
        source_columns = getattr(self, "_column_aliases", [])
        templates: List[str] = []
        if sync.get("where"):
            templates.append(str(sync["where"]))
        templates.extend(str(f) for f in (sync.get("filters") or []))
        pieces: List[str] = []
        params: List[Any] = []
        for tpl in templates:
            tpl = resolve_template_columns(tpl, source_columns, self.source.quote_ident)
            offset = len(params)
            sql_part, p = compile_template(tpl, variables, lambda n: ph(base_index + offset + n))
            pieces.append(f"({sql_part})")
            params.extend(p)
        return " AND ".join(pieces), params

    # ------------------------------------------------------------------ 流式模式（无主键）
    def _run_stream(self, plan: ColumnPlan, result: SyncResult, variables: Dict[str, Any]) -> SyncResult:
        sync = self.sync
        batch_size = sync["batch_size"]
        self.log.info(
            "流式模式（无主键，不记录断点）: %s -> %s, where=%s, batch=%d",
            self.spec.table, self.spec.target_table, sync.get("where") or "(全部)", batch_size,
        )

        # 基础过滤条件与参数只计算一次；sql_builder 里必须使用同样的占位符编号
        where_sql, where_params = self._build_where(variables, 0, self.source.placeholder)

        def sql_builder(ph: Callable[[int], str]) -> str:
            cols = ", ".join(self.source.quote_ident(c) for c in plan.source_cols)
            sql = f"SELECT {cols} FROM {self.source.qualified_table(self.spec.table)}"
            if where_sql:
                sql += f" WHERE {where_sql}"
            if plan.pk_source_idx:
                order = ", ".join(self.source.quote_ident(plan.source_cols[i]) for i in plan.pk_source_idx)
                sql += f" ORDER BY {order}"
            return sql

        batch_no = 0
        for rows in self.source.stream_batches(sql_builder, where_params, batch_size):
            batch_no += 1
            target_rows = self._build_target_rows(plan, rows)
            last_pk = self._pk_values_from_row(plan, rows[-1]) if plan.pk_source_idx else None
            try:
                written = self._write_batch(plan, target_rows, batch_no)
                result.written_rows += written
                result.batches += 1
            except Exception as exc:  # noqa: BLE001
                result.error_batches += 1
                self._record_error(batch_no, last_pk, target_rows, exc)
                if sync["on_batch_failure"] == "abort":
                    raise SyncAborted(f"批次 {batch_no} 写入失败: {exc}") from exc
                self.log.warning("跳过失败批次 %d（%d 行）", batch_no, len(rows))
            result.source_rows += len(rows)
            if batch_no % 10 == 0:
                self.log.info("已处理 %d 批，%d 行", batch_no, result.source_rows)
        return result

    # ------------------------------------------------------------------ keyset 分页模式（有主键）
    def _run_keyset(
        self, plan: ColumnPlan, result: SyncResult, variables: Dict[str, Any], resume: Union[dict, None]
    ) -> SyncResult:
        sync = self.sync
        page_size = sync["batch_size"]
        pk_names = [plan.source_cols[i] for i in plan.pk_source_idx]
        pk_kinds = plan.pk_kinds

        cursor_pk: Union[List[Any], None] = None
        if resume:  # replace 模式传入 None：清空后不续传
            cursor_pk = [_coerce_pk(pk_kinds[i], v) for i, v in enumerate(resume["pk"])]
            result.resumed_from = list(cursor_pk)
            result.written_rows = int(resume["done"])
            self.log.info("从断点续传: pk > %s，已完成 %d 行", cursor_pk, resume["done"])

        self.log.info(
            "keyset 分页模式: %s -> %s, pk=%s, where=%s, page=%d, upsert_key=%s",
            self.spec.table, self.spec.target_table, pk_names,
            sync.get("where") or "(全部)", page_size, plan.upsert_key or "-",
        )

        page_no = 0
        while True:
            page_no += 1
            rows = self._fetch_page(plan, variables, cursor_pk, page_size)
            if not rows:
                break
            self._validate_page_order(plan, rows, cursor_pk)
            target_rows = self._build_target_rows(plan, rows)
            last_pk = self._pk_values_from_row(plan, rows[-1])
            try:
                written = self._write_batch(plan, target_rows, page_no)
            except Exception as exc:  # noqa: BLE001
                result.error_batches += 1
                self._record_error(page_no, last_pk, target_rows, exc)
                if sync["on_batch_failure"] == "abort":
                    raise SyncAborted(f"第 {page_no} 页（pk>{cursor_pk}）写入失败: {exc}") from exc
                self.log.warning("跳过失败页 %d（%d 行）", page_no, len(rows))
                written = 0
            result.written_rows += written
            result.source_rows += len(rows)
            result.batches += 1
            cursor_pk = last_pk
            # 数据已提交后再记录断点：若两步之间崩溃，重启后本页会被幂等重放（upsert）
            self._save_checkpoint(plan, cursor_pk, result.written_rows)
            if self.on_batch_committed:
                self.on_batch_committed(page_no, result.written_rows)
            self.log.info(
                "第 %d 页完成: %d 行 -> 目标, 累计 %d 行, 末行 pk=%s",
                page_no, written, result.written_rows, cursor_pk,
            )
            if len(rows) < page_size:
                break

        self._clear_checkpoint(plan)
        return result

    def _fetch_page(
        self, plan: ColumnPlan, variables: Dict[str, Any], cursor_pk: Union[List[Any], None], page_size: int
    ) -> List[tuple]:
        cols = ", ".join(self.source.quote_ident(c) for c in plan.source_cols)
        pk_cols = [plan.source_cols[i] for i in plan.pk_source_idx]
        pk_sql = ", ".join(self.source.quote_ident(c) for c in pk_cols)
        ph = self.source.placeholder

        params: List[Any] = []
        where_sql, p = self._build_where(variables, 0, ph)
        params.extend(p)
        clauses = [where_sql] if where_sql else []
        if cursor_pk is not None:
            # 行值比较 (k1,k2) > (v1,v2)：Oracle / MySQL / PostgreSQL 均支持
            phs = ", ".join(ph(len(params) + i + 1) for i in range(len(pk_cols)))
            params.extend(cursor_pk)
            clauses.append(f"({pk_sql}) > ({phs})")
        sql = f"SELECT {cols} FROM {self.source.qualified_table(self.spec.table)}"
        if clauses:
            sql += " WHERE " + " AND ".join(f"({c})" for c in clauses)
        sql += f" ORDER BY {pk_sql}"
        return self.source.fetch_page(self.source.limit_sql(sql, page_size), params)

    def _validate_page_order(self, plan: ColumnPlan, rows: Sequence[Sequence[Any]], prev_pk: Union[List[Any], None]) -> None:
        """防御性检查：本页按主键严格递增（保证 keyset 分页不漏行 / 不死循环）。"""
        try:
            first_pk = self._pk_values_from_row(plan, rows[0])
            if prev_pk is not None and tuple(first_pk) <= tuple(prev_pk):
                raise SyncError(
                    f"主键排序异常：本页首行 pk={first_pk} 未大于上一页末行 pk={prev_pk}；"
                    f"请检查 primary_key 与源表排序规则"
                )
            last = first_pk
            for r in rows[1:]:
                cur = self._pk_values_from_row(plan, r)
                if tuple(cur) <= tuple(last):
                    raise SyncError(f"源端返回的主键顺序异常: {cur} 未大于 {last}，无法保证分页不重不漏")
                last = cur
        except TypeError as exc:
            raise SyncError(f"主键值类型不一致，无法比较: {exc}") from exc

    # ------------------------------------------------------------------ replace 模式
    def _run_replace(self, plan: ColumnPlan, result: SyncResult, variables: Dict[str, Any]) -> SyncResult:
        """replace：先按条件删除（或 TRUNCATE）目标表数据，再按 insert 语义重灌。"""
        sync = self.sync
        if sync.get("truncate"):
            self.log.info("replace 模式: TRUNCATE 目标表后重灌")
            self.target.execute(f"TRUNCATE TABLE {self.target.qualified_table(self.spec.target_table)}")
        else:
            tpl = str(sync["replace_where"])
            params: List[Any] = []
            where_sql, p = compile_template(tpl, variables, lambda n: self.target.placeholder(len(params) + n))
            params.extend(p)
            deleted = self.target.execute(
                f"DELETE FROM {self.target.qualified_table(self.spec.target_table)} WHERE {where_sql}", params
            )
            self.log.info("replace 模式: 按条件删除目标表 %d 行（%s）", deleted, tpl)

        saved_mode = sync["mode"]
        sync["mode"] = "insert"
        try:
            if plan.pk_source_idx:
                return self._run_keyset(plan, result, variables, None)
            return self._run_stream(plan, result, variables)
        finally:
            sync["mode"] = saved_mode
