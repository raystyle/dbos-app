#!/bin/sh
# px-scan —— httpx 批量探测封装（走 dbos-app 代理池 → gluetun VPN 出口）
#
# 用法:
#   px-scan <urls.txt>                          # 基础扫描（状态码+标题），结果存 ~/px-scan-results/
#   px-scan <urls.txt> -o /tmp/out.txt           # 自定义输出
#   px-scan <urls.txt> -r 20                     # 限速 20 请求/秒（默认，保护 VPN 出口）
#   px-scan <urls.txt> -f csv                    # 字段制（csv/json）
#   px-scan <urls.txt> --tech --ip --follow      # 附加探测项
#   echo "https://x.com" | px-scan -              # stdin（"-" 读标准输入）
#
# 代理: http://localhost:8888（gost 双协议池 → 3× gluetun NordVPN 出口轮换）
# 也可覆盖: PROXY=socks5://localhost:1080 px-scan ...
set -e

PROXY="${PROXY:-http://localhost:8888}"
RATE="${RATE:-20}"          # 默认 20 rps——150 默认对单 VPN 出口太猛
OUT=""
FMT="silent"
EXTRA=""

usage() {
  sed -n '2,12p' "$0" | sed 's/^# \{0,1\}//'
  exit 1
}

[ $# -lt 1 ] && usage
URLS="$1"; shift

while [ $# -gt 0 ]; do
  case "$1" in
    -r) RATE="$2"; shift 2 ;;
    -o) OUT="$2"; shift 2 ;;
    -f) FMT="$2"; shift 2 ;;                       # silent | csv | json
    --tech) EXTRA="$EXTRA -tech-detect"; shift ;;   # 技术栈指纹
    --ip)   EXTRA="$EXTRA -ip -cname"; shift ;;     # 解析 IP/CNAME
    --follow) EXTRA="$EXTRA -follow-redirects"; shift ;;
    --code)  EXTRA="$EXTRA -status-code"; shift ;;  # csv/json 模式默认带
    --title) EXTRA="$EXTRA -title"; shift ;;
    --tls)   EXTRA="$EXTRA -tls-probe"; shift ;;    # 探 TLS 信息
    --location) EXTRA="$EXTRA -location"; shift ;; # 跳转目标
    --cdn)   EXTRA="$EXTRA -cdn"; shift ;;           # CDN 检测
    --wc)    EXTRA="$EXTRA -web-server"; shift ;;    # Server 头
    --rt)    EXTRA="$EXTRA -response-time"; shift ;; # 响应时间
    *) echo "未知参数: $1" >&2; usage ;;
  esac
done

# 输入源: 文件 / "-"（stdin）
case "$URLS" in
  -) INPUT="$(mktemp /tmp/px-scan-urls.XXXXXX)"; trap 'rm -f "$INPUT"' EXIT
     cat > "$INPUT" ;;
  *) INPUT="$URLS"; [ -f "$INPUT" ] || { echo "输入文件不存在: $INPUT" >&2; exit 1; } ;;
esac
N=$(grep -cve '^\s*$' "$INPUT" 2>/dev/null || echo 0)
echo "==> 目标 $N 个 | 代理 $PROXY | 限速 ${RATE}rps" >&2

# 输出落点: 未指定则 ~/px-scan-results/<输入名>-<时间戳>.txt
if [ -z "$OUT" ]; then
  mkdir -p "$HOME/px-scan-results"
  BASE=$(basename "$INPUT"); BASE=${BASE%.txt}; [ "$BASE" = "-" ] && BASE=stdin
  [ "$BASE" = "px-scan-urls" ] && BASE=stdin   # mktemp 名归一
  OUT="$HOME/px-scan-results/${BASE}-$(date +%Y%m%d-%H%M%S).txt"
fi

# 字段集: silent=紧凑行; csv/json=httpx 完整字段
case "$FMT" in
  silent) ARGS="-silent -status-code -title" ;;
  csv)    ARGS="-csv -status-code -title" ;;
  json)   ARGS="-json -status-code -title" ;;
  *)      echo "未知格式: $FMT (silent|csv|json)" >&2; exit 1 ;;
esac

# 代理探活（fail-fast：池挂了别空转）
if ! curl -s -o /dev/null --max-time 5 -x "$PROXY" http://example.com; then
  echo "!! 代理 $PROXY 不可用（proxy-pool 在 dbos-app 栈内）" >&2; exit 2
fi

httpx -l "$INPUT" -proxy "$PROXY" -rl "$RATE" $ARGS $EXTRA -o "$OUT" 2>/dev/null

HITS=$(grep -cve '^\s*$' "$OUT" 2>/dev/null || echo 0)
echo "==> 完成: $HITS/$N 存活 | 结果: $OUT" >&2
[ "$HITS" -gt 0 ] && head -5 "$OUT"
