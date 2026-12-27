# 数据库同步工具（db_sync_tool）

按机构（`org_code`）把源库表数据同步到目标库，面向**千万级**数据量的定时同步场景。

| 能力 | 说明 |
|---|---|
| 源库 | Oracle、MySQL / MariaDB、PostgreSQL |
| 目标库 | MySQL、PostgreSQL（需要 upsert 能力） |
| 同步模式 | `upsert`（默认，存在则更新/不存在则插入）、`insert`、`replace`（按条件删除后重灌 / TRUNCATE） |
| 分批策略 | 按主键 **keyset 分页**（`WHERE (pk...) > (上一页末值) ORDER BY pk LIMIT N`），内存占用只与 `batch_size` 有关；无主键时退化为服务端游标流式读取 |
| 字段映射 | 同名直传；`column_mapping` 做单列重命名/搬迁（如 `inst_cde <- MULTI_TENANCY_ID`）；`extra_columns` 写常量或内置变量（`$org_code`、`$run_dt`）；目标表自增列自动跳过 |
| 容错 | 单批失败整批在事务内回滚并指数退避重试（默认 3 次）；耗尽后把错误行 JSON + 错误原因写入目标库错误表，然后按 `on_batch_failure` 中止或跳过 |
| 断点续传 | 每页提交后记录位点（`task_key -> pk 值, 已同步行数, run_dt`）；失败后重新执行同一命令自动从上次位点继续，并沿用首次的 `run_dt`；全部成功后清理位点 |
| 告警 | 邮件（SMTP SSL / STARTTLS）；失败必发，含任务、错误、库表、机构、续传提示 |
| 安全 | 密码只从 `env` 文件 / 环境变量注入（`${VAR}` / `${VAR:-默认}`），不写进 `config.yaml`；SQL 条件模板里的变量编译为绑定参数，不拼接字符串；标识符统一引用；日志与告警不含密码 |

## 目录结构

```
db_sync_tool/
├── sync_tool.py          # 主入口：DBSyncTool 工具类 + CLI
├── engine.py             # 同步引擎：分页、字段映射、重试、错误表、断点续传
├── config.py             # 配置加载 / 环境变量展开 / 校验
├── alerting.py           # 邮件告警
├── adapters/
│   ├── base.py           # 适配器抽象基类
│   ├── oracle_adapter.py # Oracle（python-oracledb）
│   ├── mysql_adapter.py  # MySQL（PyMySQL）
│   └── pg_adapter.py     # PostgreSQL（psycopg2）
├── config.yaml           # 配置模板（多任务，含字段映射与告警；密码写 ${变量名}）
├── env.example           # env 文件模板（可提交到 git）
├── env                   # 实际密码文件（已生成，自行填写；勿提交，已在 .gitignore）
├── .gitignore            # 忽略 env / logs / 缓存
├── requirements.txt
├── requirements-py37.txt # Python 3.7 专用依赖（锁定 3.7 可安装的库版本）
├── cron_setup.sh         # Linux crontab 安装脚本
└── tests/                # 单元测试 + 本机 MySQL/PG 集成测试
```

## 安装

```bash
pip install -r requirements.txt
chmod 600 config.yaml env        # env 不存在时先执行：cp env.example env
```

> 服务器 Python 为 **3.7.x** 时改用 `pip install -r requirements-py37.txt --only-binary=:all:`（psycopg2-binary==2.9.9、PyMySQL<1.1.2、PyYAML<6.0.2、cryptography<42、oracledb 1.x）。加 `--only-binary=:all:` 可避免 pip 找不到 wheel 时退回源码编译（psycopg2 源码编译需要 `pg_config`）。
>
> 服务器 Python 为 **3.6.x** 时改用 `pip install -r requirements-py36.txt --only-binary=:all:`（dataclasses backport、psycopg2-binary==2.8.7、PyMySQL<1.1、PyYAML<6.0.2、cryptography<40、oracledb 1.x；代码已全面兼容 3.6）。注意 3.6 的 pip 最高 21.x，需先 `python -m pip install --upgrade "pip<22"`；若配置了返回 JSON 格式索引的私服（旧 pip 只认 text/html），安装时加 `-i https://pypi.org/simple` 直连官方源。

Oracle 11g 需要 `thick: true` 并安装 Instant Client（在连接配置里写 `thick_lib_dir` 或配置 `LD_LIBRARY_PATH`）；12.1+ 默认 Thin 模式免客户端。

## 使用

### 0. 先填 env 文件（密码 / 账号只放这里）

项目目录已生成 `env`（从 `env.example` 复制）。打开 `env`，把等号右边的值填上即可：

```ini
# ---- 源库：PostgreSQL（config.yaml -> sources.pg_src）
SRC_PG_PASSWORD=

# ---- 源库：Oracle（config.yaml -> sources.ora_src）
SRC_PASSWORD=

# ---- 源库：MySQL（config.yaml -> sources.mysql_src）
SRC_MYSQL_PASSWORD=

# ---- 目标库：MySQL（config.yaml -> targets.mysql_tgt）
TGT_PASSWORD=

# ---- 目标库：PostgreSQL（config.yaml -> targets.pg_tgt）
TGT_PG_PASSWORD=

# ---- 邮件告警 SMTP（config.yaml -> alert.email）
SMTP_USER=
SMTP_PASSWORD=
SMTP_SENDER=
```

- `SMTP_USER` 同时作为登录账号和发件人；发件地址与登录账号不同时才填 `SMTP_SENDER`，留空回退到 `SMTP_USER`（`config.yaml` 中对应 `sender: "${SMTP_SENDER:-}"`）。
- **PostgreSQL 源 → MySQL 目标**（`config.yaml` 的 `sources.pg_src` + `targets.mysql_tgt`，示例任务 `pg_org_info_1001`）：填 `SRC_PG_PASSWORD`（PG 源账号）与 `TGT_PASSWORD`（MySQL 目标账号）即可。
- 填写规则：**等号右边直接写值，不要带引号**（值首尾有空格时才用双引号或单引号包起来）；值里的 `#`、`!`、`$`、反引号都不需要转义，只有行首 `#` 才是注释。也可以写成 `export KEY=VALUE`。`--env-file` 按字面量读取，不做变量展开。
- 只填 `config.yaml` 实际用到的连接对应的变量；没用到的留空或删掉都可以。**用到了但没填**，启动时会报 `环境变量 XXX 未设置`，不会静默用空密码去连。
- `env` 文件中的变量只在进程里尚未设置时才写入（`os.environ.setdefault`），不会覆盖当前 shell 已 export 的同名变量。
- 只提交 `env.example`，不要提交 `env`（`.gitignore` 已排除）；`config.yaml` 里只有 `${变量名}`，没有明文密码。

### 1. 配置文件（推荐，密码不落盘）

编辑 `config.yaml`：`sources` / `targets` 写连接（密码写 `${变量名}`），`tasks` 写“表 × 机构”，`defaults` 写公共同步参数。对应你确认的需求，核心片段如下：

```yaml
sources:
  ora_src:
    type: oracle
    host: 10.0.0.1
    port: 1521
    service_name: ORCL
    user: src_user
    password: "${SRC_PASSWORD}"        # 值在 env 文件里，不写明文

targets:
  mysql_tgt:
    type: mysql
    host: 10.0.0.2
    port: 3306
    database: target_db
    user: tgt_user
    password: "${TGT_PASSWORD}"

defaults:
  batch_size: 5000
  mode: upsert
  auto_increment_columns: [action_id]   # 目标表自增主键，写入时跳过
  retry: {max_attempts: 3, backoff_seconds: 5}

tasks:
  - name: org_info_1001
    source: ora_src
    target: mysql_tgt
    table: ORG_INFO
    org_code: "1001"
    primary_key: [ID]
    where: "ORG_CODE = ${org_code}"     # 机构过滤（编译为绑定参数）；${org_code} 是任务变量，不是环境变量
    column_mapping:
      inst_cde: MULTI_TENANCY_ID        # 指定字段映射
    extra_columns:
      run_dt: $run_dt                   # 同步日期 = 目标库当前时间
```

> `inst_cde` 在 `column_mapping` 和 `extra_columns` 里**只能二选一**：
> - 若 `inst_cde` 是“来源目标表的 `MULTI_TENANCY_ID` 字段”（源表列改名过去）→ 用 `column_mapping: {inst_cde: MULTI_TENANCY_ID}`，不要放 `extra_columns`；
> - 若 `inst_cde` 要写“本次同步的机构编号 org_code”（与源表某列无关）→ 用 `extra_columns: {inst_cde: $org_code}`，不要放 `column_mapping`。
>
> 两者同时配置同一列会直接报 `SchemaError`，避免静默覆盖。

`primary_key` 写**源表**主键列；upsert 冲突键默认取 `primary_key` 经 `column_mapping` 映射后的目标列名，也可用 `upsert_key` 显式指定。工具会校验该列组在目标表上确有唯一索引（MySQL 的 `ON DUPLICATE KEY UPDATE` 依赖唯一索引触发），不满足会在同步前报错（可设 `skip_schema_check: true` 跳过）。

```bash
# 1) 填好 env 文件后，用 --env-file 从文件加载密码变量（推荐）
python sync_tool.py --env-file ./env --list-tasks       # 列出任务（列表不需要密码，但也会校验变量）
python sync_tool.py --env-file ./env --dry-run          # 只校验连接 + 表结构 + 字段映射 + 唯一索引，不写入
python sync_tool.py --env-file ./env --task org_info_1001   # 跑一个任务
python sync_tool.py --env-file ./env --all              # 跑全部任务

# 2) 也可以不用 --env-file，先手动 export 再运行
export SRC_PASSWORD='...' TGT_PASSWORD='...' SMTP_USER='...' SMTP_PASSWORD='...'
python sync_tool.py --task org_info_1001
```

> `--env-file` 默认**不启用**，不传时只读当前进程已有环境变量（与手动 `export` 的用法兼容）；`cron_setup.sh` 安装的定时任务则自动带上同目录的 `./env`。
>
> **不要用 `source env` / `. ./env` 加载密码文件**：shell 会把密码里的 `$`、反引号、`!` 当特殊字符展开或执行。`--env-file` 按字面量读取（不做任何展开），密码里有这些字符也原样保留；值两边有空格时用引号包起来。

### 2. 命令行单任务（参数覆盖）

```bash
python sync_tool.py --env-file ./env \
  --table ORG_INFO --org-code 1001 --primary-key ID \
  --where "ORG_CODE = \${org_code}" --batch-size 5000 \
  --mode upsert --dry-run
# 其他参数：--fresh（忽略断点）  --no-resume  --on-batch-failure abort|skip
#           --target-table  --env-file ./env（从文件加载密码变量）  --log-file  --log-level DEBUG
```

单任务配置文件里 `sync` 段可以直接写 `table`、`org_code`、`primary_key`、`where`、`column_mapping`、`extra_columns`、`auto_increment_columns`，命令行参数会覆盖同名项。运行结束会向 stdout 打印一行 JSON 汇总，退出码 0 = 全部成功，1 = 有任务失败，2 = 配置错误。

### 3. Python API

```python
from sync_tool import DBSyncTool
import os

# 方式 A：从 env 文件加载密码（与命令行 --env-file 等价，按字面量读取）
from sync_tool import load_env_file
load_env_file("./env")           # 或自己 os.environ.setdefault(...)

tool = DBSyncTool(
    source_config={"type": "oracle", "host": "10.0.0.1", "port": 1521, "service_name": "ORCL",
                   "user": "src_user", "password": os.environ["SRC_PASSWORD"]},
    target_config={"type": "mysql", "host": "10.0.0.2", "port": 3306, "database": "target_db",
                   "user": "tgt_user", "password": os.environ["TGT_PASSWORD"]},
    sync_config={
        "mode": "upsert", "batch_size": 5000, "primary_key": ["ID"],
        "where": "ORG_CODE = ${org_code}",
        "column_mapping": {"inst_cde": "MULTI_TENANCY_ID"},
        "extra_columns": {"run_dt": "$run_dt"},
        "auto_increment_columns": ["action_id"],
    },
)
result = tool.sync(table="ORG_INFO", org_code="1001")
print(result.source_rows, result.written_rows, result.run_dt)

# 方式 B：使用配置文件（config.yaml 里的 ${VAR} 从 os.environ 或 env= 字典展开）
tool = DBSyncTool(config="config.yaml", task="org_info_1001")
result = tool.sync()            # 失败抛 SyncError（子类 SchemaError / SyncAborted）
all_results = tool.sync_all()   # 全部任务
```

> Python API 里 `DBSyncTool(config=...)` 不会自动读取 `./env`：要么提前 `export`，要么传 `env={"SRC_PASSWORD": "...", ...}`，要么像上面那样先 `load_env_file("./env")`。

### 4. PostgreSQL 源 → MySQL 目标

`config.yaml` 的 `sources.pg_src` 已预留 PG 源连接，任务示例 `pg_org_info_1001` 演示了完整写法；运行：

```bash
python sync_tool.py --env-file ./env --task pg_org_info_1001 --dry-run   # 先校验
python sync_tool.py --env-file ./env --task pg_org_info_1001
```

配置要点：

```yaml
sources:
  pg_src:
    type: postgresql
    host: 10.0.0.5
    port: 5432
    database: src_db
    schema: public                # 表所在 schema（默认 public）
    user: src_ro
    password: "${SRC_PG_PASSWORD}"
    # session_options: {default_transaction_read_only: "on"}   # 可选：源库只读会话
    # binary_format: base64                                   # bytea 写 base64 文本（默认 bytes）

tasks:
  - name: pg_org_info_1001
    source: pg_src
    target: mysql_tgt
    table: org_info               # PG 实际表名
    target_table: ORG_INFO        # MySQL 目标表
    org_code: "1001"
    primary_key: [id]             # PG 源端主键列（PG 实际列名）
    where: "org_code = ${org_code}"
    column_mapping: {inst_cde: multi_tenancy_id}   # 目标列: 源列（二选一，见下）
    # extra_columns: {inst_cde: $org_code}         # 或：机构码写本次 org_code
    extra_columns: {run_dt: $run_dt}
    auto_increment_columns: [action_id]
```

**表名 / 列名大小写**（PostgreSQL 特有，最容易踩坑）：

- PG 未加引号建的表和列，实际都是**小写**（`create table ORG_INFO(ID ...)` 建出来的是 `org_info` 和 `id`）；只有建表时加了双引号（`"ORG_INFO"`）才保留大写。用 `psql \dt`、`\d 表名` 可看到实际名称；**建议统一按 PG 实际名写配置**（小写）。
- 如果配置里写了不同的大小写（如源表 `org_info` 而配置写 `ORG_INFO`、模板写 `ORG_CODE = ${org_code}`、`primary_key: [ID]`），工具会按**忽略大小写且唯一匹配**解析到 PG 实际列，并给出 `WARNING ... 实际为 'xxx'` 日志；存在同名仅大小写不同的列时不猜，直接报错并列出真实列名。
- 直传列同理：PG 小写列 `org_code` 会自动对上 MySQL 大写的 `ORG_CODE`。显式 `column_mapping` 里目标列名写 MySQL 实际名，源列名写 PG 实际名。
- where 模板里加的引号由工具自动完成（PG 用双引号，MySQL 用反引号）；模板里**自己写的双引号标识符** `"ORG_CODE"` 被视为精确大小写原样保留。

**PG 类型 → MySQL 列**（读取时自动转换，写入端建的 MySQL 列类型按下表）：

| PG 源列类型 | 读到的 Python 值 | 转成（写入值） | MySQL 目标列建议 |
|---|---|---|---|
| `boolean` | `True/False` | `1/0` | `TINYINT(1)` |
| `json` / `jsonb` | `dict` / `list` | JSON 文本（UTF-8，中文不转义） | `JSON` 或 `LONGTEXT` |
| 数组 `text[]` / `int[]` 等 | `list` | JSON 文本（`["a","b"]`） | `JSON` 或 `TEXT` |
| `bytea` | `memoryview` | 原始 `bytes`（`binary_format: base64` 则 base64 文本） | `VARBINARY` / `BLOB`（base64 时 `TEXT`） |
| `timestamptz` | 带时区的 `datetime` | 去掉时区（按 PG 会话时区的本地时间） | `DATETIME` |
| `timestamp` / `date` / `time` | `datetime`/`date`/`time` | 原样 | `DATETIME` / `DATE` / `TIME` |
| `interval` | `timedelta` | `"HH:MM:SS"` 文本 | `VARCHAR(20)` 或 `TIME` |
| `numeric` | `Decimal` | `Decimal` | `DECIMAL(p,s)` |
| `uuid` / `inet` 等 | `str` | 原样 | `CHAR(36)` / `VARCHAR` |
| 其他未列类型 | 转为字符串 | 原样 | `TEXT` |

> 转换在读取端（PG 适配器）完成，所以对 `insert` / `upsert` / `replace` 和无主键流式模式都生效；`jsonb` 里的中文保持 UTF-8 原文。不想同步的大字段（如 `bytea`）用 `exclude_columns` 排除。

**PG 源只读账号**：PG 源只做 `SELECT` + 读 `information_schema`/`pg_index` 元数据；可在连接里加 `session_options: {default_transaction_read_only: "on"}` 强制只读事务，或在 PG 侧只授予 `SELECT` 和 `USAGE ON SCHEMA`。

## 同步模式怎么选

| 模式 | 行为 | 适用 |
|---|---|---|
| `upsert` | 主键/唯一键存在则更新，不存在则插入；每页一个事务；支持断点续传 | **默认**。重跑幂等，能反映源表的更新和新增 |
| `insert` | 纯插入；主键冲突会报错并进错误表 | 流水表追加 |
| `replace` | 先 `DELETE ... WHERE replace_where`（或用 `truncate: true` 显式整表清空），再插入 | 只有删除也需同步时（upsert 不会删目标表的行），或小表全量刷新 |

> 说明：`replace` 的“删除 + 插入”整体不是原子的（千万级数据不能放进一个事务）。如果中途失败，目标表会处于部分数据状态，重新执行即可；需要“要么全有要么全无”时，用 `upsert` 或由 DBA 在同一库内用 `RENAME TABLE` 做影子表切换。

## 千万级数据的处理方式

- **读取**：按 `primary_key`（支持复合主键，如 `[ORG_CODE, ID]`）做 keyset 分页：`WHERE (k1,k2) > (:v1,:v2) AND <org 条件> ORDER BY k1,k2`。每页是一次独立短查询，避免 `OFFSET` 越翻越慢，也避免长事务；内存里只有一页数据。复合主键使用行值比较 `(k1,k2) > (v1,v2)`（Oracle / MySQL / PostgreSQL 均支持）。
- **写入**：每页内再按数据库上限自动拆成多条语句（MySQL 预处理语句占位符上限约 6 万、单条 SQL 估算 8MB；PostgreSQL 同理），同一页的所有语句在同一事务中提交。
- **分页正确性**：每页会校验主键严格递增（防止源表排序规则异常或 NULL 主键导致漏行/死循环）；`primary_key` 必须唯一且非空，且在同步期间不要有主键值被修改。宽表（单行数 KB 以上）建议把 `batch_size` 降到 1000~2000。
- **断点**：每页提交成功后把“末页主键值、已同步行数、run_dt”写入目标库 `_db_sync_checkpoint`（`task_key` 区分表/机构/模式）。若提交数据后、写断点前进程崩溃，重启后该页会被 `upsert` 幂等重放。目标库中的目标表所在账号需要有建表权限（自动创建 `_db_sync_checkpoint` / `_db_sync_error`），或提前由 DBA 建好。
- **进度**：每页打一行日志（页号、行数、累计、末行主键）；crontab 中追加到 `logs/cron.log`。

## 失败处理与告警

1. 单页写入失败 → 回滚该页事务 → 等待 `backoff_seconds × 2^(n-1)` 后重试（断连类错误会先重连），最多 `max_attempts` 次。
2. 重试耗尽 → 把该页样本行（默认前 50 行，JSON）与错误信息写入 `_db_sync_error`：
   - `on_batch_failure: abort`（默认）：任务中止，**断点停在上一页**，发失败邮件；修复后重跑同一命令从断点续传。
   - `on_batch_failure: skip`：记录错误后继续下一页，任务最终为“成功（有跳过批次）”，发汇总邮件；跳过的数据在 `_db_sync_error` 里可查。
3. 结构/配置类错误（列缺失、缺唯一索引、主键列不存在、连接失败）在写入前就会失败并告警，不产生任何数据变更。

邮件配置见 `config.yaml` 的 `alert` 段；`use_ssl: true` 用于 465，`use_tls: true`（且 `use_ssl: false`）用于 587。告警发送失败只记日志，不影响同步结果。

## 定时任务（Linux crontab）

前置：已完成「0. 先填 env 文件」，`./env` 与 `./config.yaml` 的权限为 600。

```bash
# 预览（不会修改 crontab；会检查 env 文件是否存在、权限是否过宽）
./cron_setup.sh --cron "0 2 * * *" --task org_info_1001 --print
# 安装（按标记幂等替换，重复安装不会产生重复行）
./cron_setup.sh --cron "0 2 * * *" --task org_info_1001 --install
./cron_setup.sh --cron "0 2 * * *" --task org_info_1002 --install
# 卸载
./cron_setup.sh --remove --task org_info_1001
# 使用自定义路径的 env 文件
./cron_setup.sh --cron "0 2 * * *" --task org_info_1001 --env-file /etc/db_sync/env --install
```

脚本生成的 crontab 行（`--print` 可看到实际内容）：

```cron
0 2 * * * cd '/path/to/db_sync_tool' && 'python3' sync_tool.py --config '/path/to/db_sync_tool/config.yaml' --env-file '/path/to/db_sync_tool/env' --task org_info_1001 --no-log-file >> '/path/to/db_sync_tool/logs/cron.log' 2>&1
```

说明：

- crontab 行里**只出现 env 文件路径**，不出现任何密码；密码由工具自己的 `--env-file` 按字面量读取，不经过 shell。
- 安装了定时任务后，不用再手动执行 `export`；手动运行调试时请用 `python sync_tool.py --env-file ./env ...`。
- 脚本依赖 `crontab` 命令（cronie / vixie-cron）。
- **防重入**：脚本本身不锁。若定时间隔小于单次同步耗时（千万级数据时可能发生），后一次会并发执行同一任务。两种处理：把 `--cron` 间隔拉长到大于最坏耗时；或用 flock 包装，例如把 `--cron` 换成自写的包装命令行：
  ```cron
  0 2 * * * cd /path/to/db_sync_tool && flock -n /tmp/org_info_1001.lock python3 sync_tool.py --config config.yaml --env-file ./env --task org_info_1001 --no-log-file >> logs/cron.log 2>&1
  ```
- Windows 上开发调试直接用终端命令行；生产定时按要求使用 Linux crontab。

## 测试

```bash
python -m pytest tests/test_unit.py -q          # 纯单元测试，无需数据库

# 集成测试需要本机有可写的测试库（会建/删 t_ 前缀表与 _t_ 前缀表）
export SYNC_TEST_MYSQL="host=127.0.0.1;port=3306;user=root;password=***;database=sync_test"
export SYNC_TEST_PG="host=127.0.0.1;port=5432;user=postgres;password=***;database=sync_test"
python -m pytest tests -q
```

集成测试覆盖：机构过滤、字段映射与额外列、自增列跳过、upsert 更新路径（已存在行不换 action_id）、无主键流式模式、复合主键分页、批次失败重试 + 错误表 + 断点续传（run_dt 一致）、skip 模式、replace 模式、单任务 YAML + 环境变量、MySQL → PostgreSQL，以及 **PostgreSQL → MySQL**（PG 小写列到 MySQL 大写列的大小写不敏感直传、加引号混合大小写列、boolean/jsonb/text[]/bytea/timestamptz 类型转换、PG 无主键流式模式、PG 只读会话、2000 行分页）。

Oracle 适配器在本机无 Oracle 实例，未做真库联调；其分页 SQL（`FETCH FIRST n ROWS ONLY`）、绑定变量 `:1`、`MERGE` upsert、LOB/时区转换按 python-oracledb 文档实现，上线前请先用 `--dry-run` 对只读账号验证表结构与字段映射。

#=======================================================================================
> 在确认一个场景，当我原表 和 目标表只有一个字段需要映射时使用下方配置映射：
column_mapping:
inst_cde: MULTI_TENANCY_ID        # 指定字段映射

其它一样字段是否不需要映射呢？

Thought for 1m 5s, ran 1 shell command

是的，只需要映射“名字不同”的那一列，其它同名字段会自动直传，不需要写出来。

你这份配置（column_mapping: {inst_cde: MULTI_TENANCY_ID} 加 extra_columns: {run_dt: $run_dt}）实际推导出的写入列如下（刚才用代码验证）：

source_cols : ['ID', 'ORG_CODE', 'ORG_NAME', 'MULTI_TENANCY_ID', 'AMOUNT', 'CREATE_TIME']
target_cols : ['ID', 'ORG_CODE', 'ORG_NAME', 'inst_cde',          'AMOUNT', 'CREATE_TIME', 'run_dt']

可以看到：ID / ORG_CODE / ORG_NAME / AMOUNT / CREATE_TIME 都没有出现在配置里，但都自动写入了；MULTI_TENANCY_ID 被改名成 inst_cde；action_id 自增列自动跳过；run_dt 是 extra_columns 里的常量列。

需要写进配置的，只有四类例外：

┌─────────────────────────────────────────────┬────────────────────────────────────────────────────────────────────┐
│                    情况                     │                              需要配置                              │
├─────────────────────────────────────────────┼────────────────────────────────────────────────────────────────────┤
│ 目标列名与源列名不同（改名或换位置）        │ column_mapping: {目标列: 源列} —— 只列出这一列                     │
├─────────────────────────────────────────────┼────────────────────────────────────────────────────────────────────┤
│ 目标表多出、源表没有对应列的列（如 run_dt） │ extra_columns（常量或 $org_code / $run_dt）                        │
├─────────────────────────────────────────────┼────────────────────────────────────────────────────────────────────┤
│ 目标表自增/计算列（如 action_id）           │ 不用配（自动跳过）；写 auto_increment_columns 只是显式声明，可省略 │
├─────────────────────────────────────────────┼────────────────────────────────────────────────────────────────────┤
│ 不想同步的源列                              │ exclude_columns（可选）                                            │
└─────────────────────────────────────────────┴────────────────────────────────────────────────────────────────────┘

几个已验证的边界行为：

1. 源表里如果原本也有一个叫 inst_cde 的列，同时又把 MULTI_TENANCY_ID 映射到 inst_cde，不会静默覆盖，而是直接报错：SchemaError: 目标列 inst_cde 被多个源列写入（检查 column_mapping）。
2. 源表有而目标表没有的同名列：自动跳过，只打一条 INFO 日志（“源表列 [...] 在目标表中不存在，已跳过”）。
3. 目标表的非空列既不在源表、也没在 extra_columns 或 column_mapping 里：同步前报结构错误并列出列名，不会写脏数据；可空或有默认值的列则交给数据库填默认。
4. 大小写：同名列直传精确匹配优先；只有仅大小写不同时（PG 小写 org_code → MySQL 大写 ORG_CODE）才会忽略大小写唯一匹配。

结论：你只需要保留这一条 column_mapping: inst_cde: MULTI_TENANCY_ID 加 extra_columns: run_dt: $run_dt 即可，其余同名字段不用映射。若确认情况下 run_dt 也需要 inst_cde: $org_code 写入机构号，注意同一个 inst_cde 只能在 column_mapping 和 extra_columns 里出现一次（两者同时写会报 SchemaError）。

Baked for 1m 10s · done 2:00



#下方是3.6.8版本使用说明

正常——--list-tasks 也需要先展开密码变量。带上 env 文件再验证:

Thought for 4m 50s, ran 1 shell command

CLI 在 3.6.8 上完全正常。最后做一次 --dry-run(真实连接 PG 源和 MySQL 目标，校验表结构、字段映射，但不写入)：

Ran 1 shell command

全链路验证通过——真实连上 PG 源、读表结构、算好字段映射，exit 0。改造完成，总结如下：

完成：工程已全面支持 Python 3.6.8,并在本机实测通过

验证结果(全部在真实 3.6.8 上)

┌──────────────────────────────────────────────────────┬───────────┐
│                        验证项                        │   结果    │
├──────────────────────────────────────────────────────┼───────────┤
│ 11 个 .py 文件语法编译(py_compile)                   │ ✅ 通过   │
├──────────────────────────────────────────────────────┼───────────┤
│ 全工程导入 + 核心逻辑冒烟测试                        │ ✅ 通过   │
├──────────────────────────────────────────────────────┼───────────┤
│ CLI --list-tasks(真实读配置)                         │ ✅ exit 0 │
├──────────────────────────────────────────────────────┼───────────┤
│ --dry-run(真连 PG 源 + MySQL 目标，校验映射 5694 行) │ ✅ exit 0 │
└──────────────────────────────────────────────────────┴───────────┘

改了什么

代码层(9 个源文件)
- 删除全部 from __future__ import annotations(3.7+ 语法，3.6 直接 SyntaxError)
- 约 110 处 X | None / list[str] / dict[str, Any] 注解 → Union[X, None] / List[str] / Dict[str, Any](用 tokenize 脚本转换，注释和字符串里的 | 未被误伤，如 mode: upsert | insert | replace)
- datetime.fromisoformat(3.7+ API)→ 新增 _parse_iso_datetime / _parse_iso_date 兜底函数，3.6 走正则解析，3.7+ 行为不变
- 顺手修了 base.py 里 contextmanager 捕获异常后又 yield 的 bug(任何版本都会 RuntimeError,原逻辑想“重连后重放”也实现不了)

依赖层
- 新增 requirements-py36.txt(带 UTF-8 BOM,防中文 Windows GBK 解码坑):dataclasses==0.8(backport)、psycopg2-binary>=2.8.6,<2.9、PyMySQL<1.1、PyYAML<6.0.2、cryptography<40;requirements.txt / requirements-py37.txt 也加了 BOM
- README 更新了 3.6 安装说明

你的 Python 3.6.8 环境本身(这是最初报错的根因)
- 它是 embeddable 发行版,python36._pth 里 #import site 被注释——所以 site-packages 永远不进 sys.path,pip 装了也找不到。我已启用 import site
- 原来那个 pip.exe 报 No module named 'pip' 就是这个原因。现已装好 pip 21.3.1(3.6 支持的最高版)
- 注意：你本机 pip 配置了 localhost:8081 私服，但它返回 JSON 索引，旧 pip 只认 text/html,装 3.6 的包需加 -i https://pypi.org/simple

使用方式

python -m pip install -r requirements-py36.txt --only-binary=:all: -i https://pypi.org/simple
python -I sync_tool.py --dry-run --env-file env
python -I sync_tool.py --env-file env

一个提醒:3.6 已 EOL(2021 年),cryptography 39.x 是最后支持它的版本，后续不再有安全更新；如果这套工具要长期跑在生产上，建议还是规划升级服务器 Python。

Baked for 14m 16s · done 8:07

python sync_tool.py --env-file ./env --task pg_org_info_1001


