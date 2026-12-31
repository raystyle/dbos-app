#!/usr/bin/env python3
"""clean-chrome 终验指纹面：经 bcm-fork MCP 道采集，判红/绿基线。"""
import json, urllib.request

MCP = "http://100.64.0.10:8080/mcp"

def post(body, sid=None):
    req = urllib.request.Request(MCP, method="POST")
    req.add_header("Content-Type", "application/json")
    req.add_header("Accept", "application/json, text/event-stream")
    if sid:
        req.add_header("mcp-session-id", sid)
    with urllib.request.urlopen(req, json.dumps(body).encode(), timeout=120) as r:
        return r.headers, r.read().decode()

def init():
    h, _ = post({"jsonrpc": "2.0", "id": 1, "method": "initialize",
                 "params": {"protocolVersion": "2025-06-18", "capabilities": {},
                            "clientInfo": {"name": "accept", "version": "1.0"}}})
    return h["mcp-session-id"]

def call(sid, tool, args):
    _, body = post({"jsonrpc": "2.0", "id": 2, "method": "tools/call",
                    "params": {"name": tool, "arguments": args}}, sid)
    for line in body.splitlines():
        if line.startswith("data: {"):
            d = json.loads(line[6:])
            if "result" in d:
                for c in d["result"].get("content", []):
                    if c.get("type") == "text":
                        return c["text"]
    return body[:300]

FP = """(()=>{const c=document.createElement("canvas");const g=c.getContext("webgl");const d=g.getExtension("WEBGL_debug_renderer_info");
return JSON.stringify({
 lang:navigator.language,
 langs:navigator.languages.join(","),
 brands:(navigator.userAgentData?navigator.userAgentData.brands.map(b=>b.brand+":"+b.version).join("|"):"na"),
 pt_fine:matchMedia("(pointer:fine)").matches,
 any_fine:matchMedia("(any-pointer:fine)").matches,
 hov:matchMedia("(hover:hover)").matches,
 any_hov:matchMedia("(any-hover:hover)").matches,
 touch:navigator.maxTouchPoints,
 screen:screen.width+"x"+screen.height,
 avail:screen.availWidth+"x"+screen.availHeight,
 outer_eq_inner:outerWidth===innerWidth,
 gl_vendor:g.getParameter(d.UNMASKED_VENDOR_WEBGL),
 gl_renderer:g.getParameter(d.UNMASKED_RENDERER_WEBGL),
 ua:navigator.userAgent.slice(0,80)
})})()"""

sid = init()
call(sid, "navigate", {"url": "https://example.com"})
raw = call(sid, "evaluate_js", {"expression": FP})
txt = raw.strip()
if txt.startswith('"'):
    inner = json.loads("[%s]" % txt)
    fp = json.loads(inner[0])
else:
    fp = json.loads(txt[txt.index("{"):txt.rindex("}")+1])
if "value" in fp:  # bcm evaluate_js 外层 {type,value} 包装
    fp = json.loads(fp["value"])

checks = [
    ("语言 en-US",              fp["lang"] == "en-US", fp["lang"]),
    ("brands 三 entry",         len(fp["brands"].split("|")) == 3, fp["brands"]),
    ("pointer fine",            fp["pt_fine"] and fp["any_fine"], f"pt={fp['pt_fine']} any={fp['any_fine']}"),
    ("hover 悬停",              fp["hov"] and fp["any_hov"], f"hov={fp['hov']} any={fp['any_hov']}"),
    ("maxTouchPoints=0",        fp["touch"] == 0, str(fp["touch"])),
    ("几何 1920x1080",          fp["screen"] == "1920x1080", f"screen={fp['screen']} avail={fp['avail']}"),
    ("outer=inner",             fp["outer_eq_inner"], str(fp["outer_eq_inner"])),
    ("WebGL Intel 厂商",        "Intel" in fp["gl_vendor"], fp["gl_vendor"]),
    ("无 SwiftShader 裸串",     "SwiftShader" not in fp["gl_renderer"], fp["gl_renderer"][:70]),
]
print(f"{'检查项':<20} {'结果':<6} 实测值")
ok = 0
for name, passed, detail in checks:
    print(f"{name:<20} {'✅' if passed else '❌'}    {detail}")
    ok += passed
print(f"\n{ok}/{len(checks)} 绿")

# x.com 主场景（与指纹同 parse 道）
def _parse(raw):
    s = raw.strip()
    if s.startswith('"'):
        s = json.loads("[%s]" % s)[0]
    obj = json.loads(s[s.index("{"):s.rindex("}")+1])
    if "value" in obj and "t" not in obj:  # {type,value} 包装
        obj = json.loads(obj["value"])
    return obj

call(sid, "navigate", {"url": "https://x.com"})
x = _parse(call(sid, "evaluate_js", {"expression":
    "JSON.stringify({t:document.title,b:(document.body?document.body.innerText:'').slice(0,60)})"}))
blocked = x["t"] in ("Just a moment...", "Attention Required! | Cloudflare") or "403" in x["b"]
print(f"\nx.com 主场景: {'❌ 403/挑战页' if blocked else '✅ 正常渲染'} — title={x['t']!r} body[:60]={x['b']!r}")
