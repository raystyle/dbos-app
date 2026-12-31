#!/usr/bin/env bash
# clean-chrome linux 腿终验：经 bcm-fork MCP 面（与生产 worker-browser 同道）
# 用法: ./chrome-accept.sh [URL]   缺省 x.com 403 复测 + 全指纹面
set -uo pipefail
MCP=http://100.64.0.10:8080/mcp
H1='Content-Type: application/json'
H2='Accept: application/json, text/event-stream'

# 1. initialize 拿 session
SID=$(curl -s -D - -o /dev/null -X POST "$MCP" -H "$H1" -H "$H2" \
  -d '{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"accept","version":"1.0"}}}' \
  | grep -i mcp-session-id | tr -d '\r' | awk '{print $2}')
[ -z "$SID" ] && { echo "FAIL: no session id"; exit 1; }
curl -s -X POST "$MCP" -H "$H1" -H "$H2" -H "mcp-session-id: $SID" \
  -d '{"jsonrpc":"2.0","method":"notifications/initialized"}' >/dev/null

call() { # $1=tool $2=args-json → text
  local r
  r=$(curl -s -m 120 -X POST "$MCP" -H "$H1" -H "$H2" -H "mcp-session-id: $SID" \
    -d "{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"tools/call\",\"params\":{\"name\":\"$1\",\"arguments\":$2}}")
  # SSE 帧或 JSON 响应都可能——剥 data: 前缀取 content text
  printf '%s' "$r" | grep -o '"text":"[^"]*"' | tail -1 | sed 's/"text":"//;s/"$//' \
    || printf '%s' "$r" | head -c 200
}

echo "== 1. x.com 403 复测（主场景） =="
OUT=$(call navigate '{"url":"https://x.com","wait":"load"}')
echo "$OUT" | head -c 300; echo

echo "== 2. 指纹面 =="
FP='(()=>{const c=document.createElement("canvas");const g=c.getContext("webgl");const d=g.getExtension("WEBGL_debug_renderer_info");return JSON.stringify({lang:navigator.language,langs:navigator.languages,brands:navigator.userAgentData?navigator.userAgentData.brands.map(b=>b.brand+":"+b.version).join("|"):"n/a",pt:matchMedia("(pointer:fine)").matches?"fine":"coarse",hov:matchMedia("(hover:hover)").matches?"hover":"none",touch:navigator.maxTouchPoints,sw:screen.width,sh:screen.height,aw:screen.availWidth,ah:screen.availHeight,oiw:outerWidth===innerWidth,gl_vendor:g.getParameter(d.UNMASKED_VENDOR_WEBGL),gl_renderer:g.getParameter(d.UNMASKED_RENDERER_WEBGL)})})()'
OUT=$(call evaluate_js "{\"expression\":\"$FP\"}")
echo "$OUT" | head -c 600; echo

echo "== 3. 工具链回归（snapshot 读面） =="
OUT=$(call read_text '{}')
echo "$OUT" | head -c 200; echo
echo "== done =="
