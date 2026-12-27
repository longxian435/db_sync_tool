#!/usr/bin/env bash
# ============================================================================
# 定时任务安装脚本（Linux crontab）
#   用法:
#     ./cron_setup.sh --cron "0 2 * * *" --task org_info_1001 --print      # 只打印 crontab 行
#     ./cron_setup.sh --cron "0 2 * * *" --task org_info_1001 --install    # 幂等安装（按标记替换）
#     ./cron_setup.sh --remove                                             # 卸载
#   说明:
#     - 密码通过 env 文件注入（默认 ./env，权限应为 600）：crontab 行里只出现 --env-file 路径，
#       不出现任何密码，也不会 source env（所以密码里的 $ / ` 等字符不会被 shell 展开）
#     - 注意：本脚本不防重入。定时任务间隔小于单次同步耗时（千万级数据时可能如此）时，
#       请把 --cron 间隔拉长，或自行用 flock 包装（示例见 README「定时任务」一节）
# ============================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PYTHON_BIN="${PYTHON_BIN:-$(command -v python3 || command -v python || true)}"
CRON_EXPR=""
TASK=""
ENV_FILE="${ENV_FILE:-$SCRIPT_DIR/env}"
MODE="print"
TAG="db_sync_tool"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --cron)     CRON_EXPR="$2"; shift 2 ;;
    --task)     TASK="$2"; shift 2 ;;
    --env-file) ENV_FILE="$2"; shift 2 ;;
    --python)   PYTHON_BIN="$2"; shift 2 ;;
    --tag)      TAG="$2"; shift 2 ;;
    --print)    MODE="print"; shift ;;
    --install)  MODE="install"; shift ;;
    --remove)   MODE="remove"; shift ;;
    -h|--help)  sed -n '2,13p' "$0"; exit 0 ;;
    *) echo "未知参数: $1" >&2; exit 2 ;;
  esac
done

MARK_BEGIN="# >>> ${TAG}:${TASK:-all} >>>"
MARK_END="# <<< ${TAG}:${TASK:-all} <<<"

current_crontab() { crontab -l 2>/dev/null || true; }

strip_block() {
  # 删除已有同标记块，保证重复安装不产生重复行
  current_crontab | awk -v b="$MARK_BEGIN" -v e="$MARK_END" '
    $0 == b { skip = 1; next }
    $0 == e { skip = 0; next }
    !skip { print }
  '
}

if [[ "$MODE" == "remove" ]]; then
  strip_block | crontab -
  echo "已移除定时任务块: ${TAG}:${TASK:-all}"
  exit 0
fi

if [[ -z "$CRON_EXPR" ]]; then
  echo "必须指定 --cron \"0 2 * * *\"" >&2; exit 2
fi
if [[ -z "$PYTHON_BIN" ]]; then
  echo "未找到 python3，请用 --python 指定解释器路径" >&2; exit 2
fi

TASK_ARG=""
if [[ -n "$TASK" ]]; then
  TASK_ARG="--task ${TASK}"
fi

# 日志追加到 logs/cron.log；密码由 sync_tool.py 的 --env-file 读取（不经过 shell，避免 $ 等字符被展开）
LOG_DIR="$SCRIPT_DIR/logs"
CMD="cd '${SCRIPT_DIR}' && '${PYTHON_BIN}' sync_tool.py --config '${SCRIPT_DIR}/config.yaml' --env-file '${ENV_FILE}' ${TASK_ARG} --no-log-file >> '${LOG_DIR}/cron.log' 2>&1"
CRON_LINE="${CRON_EXPR} ${CMD}"

BLOCK="${MARK_BEGIN}
${CRON_LINE}
${MARK_END}"

if [[ "$MODE" == "print" ]]; then
  echo "$BLOCK"
  if [[ -f "$ENV_FILE" ]]; then
    PERM="$(stat -c '%a' "$ENV_FILE" 2>/dev/null || stat -f '%Lp' "$ENV_FILE" 2>/dev/null || true)"
    if [[ -n "$PERM" && "$PERM" != "600" && "$PERM" != "400" ]]; then
      echo "警告: ${ENV_FILE} 权限为 ${PERM}，建议 chmod 600 ${ENV_FILE}" >&2
    fi
  fi
  exit 0
fi

# install
if [[ ! -f "$ENV_FILE" ]]; then
  echo "警告: 环境变量文件不存在: $ENV_FILE（crontab 中将无法读取密码变量）" >&2
fi
if [[ -f "$ENV_FILE" ]]; then
  PERM="$(stat -c '%a' "$ENV_FILE" 2>/dev/null || stat -f '%Lp' "$ENV_FILE" 2>/dev/null || true)"
  if [[ -n "$PERM" && "$PERM" != "600" && "$PERM" != "400" ]]; then
    echo "警告: ${ENV_FILE} 权限为 ${PERM}，建议 chmod 600 ${ENV_FILE}" >&2
  fi
fi
mkdir -p "$LOG_DIR"
{ strip_block; echo "$BLOCK"; } | crontab -
echo "已安装定时任务:"
echo "$BLOCK"
echo
echo "当前 crontab:"
crontab -l
