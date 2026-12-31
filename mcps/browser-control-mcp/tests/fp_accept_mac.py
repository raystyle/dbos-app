#!/usr/bin/env python3
"""mac 腿终验：裸 CDP dump-dom 道采集指纹（与 linux 腿 fp_accept 同判据）。"""
import json, subprocess, sys, tempfile, os

CHROME = "/tmp/macxred/chromium-155.0.8059.39-aarch64-apple-darwin/Chromium.app/Contents/MacOS/Chromium"

FP = r"""(()=>{const c=document.createElement("canvas");const g=c.getContext("webgl");const d=g.getExtension("WEBGL_debug_renderer_info");
return JSON.stringify({
 lang:navigator.language,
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
 platform:navigator.platform
})})()"""

def dump(url_snippet):
    # 纯 setTimeout 道（判例：load listener 在 virtual-time 预算下会 TIMEOUT）
    doc = ("data:text/html,<script>setTimeout(()=>{document.title=(" + FP + ")()},500)</script>"
           "<body>x</body>")
    r = subprocess.run([CHROME, "--headless", "--no-sandbox", "--disable-gpu-sandbox",
                        "--virtual-time-budget=5000", "--dump-dom", doc],
                       capture_output=True, text=True, timeout=90)
    out = r.stdout
    import re
    m = re.search(r"<title>(\{.*\})</title>", out)
    if m:
        return json.loads(m.group(1))
    m2 = re.search(r"<title>([^<]*)</title>", out)
    raise SystemExit(f"no fp in title: {m2 and m2.group(1)[:120]}\nstderr: {r.stderr[:200]}")

fp = dump(FP)
checks = [
    ("语言 en-US",       fp["lang"] == "en-US", fp["lang"]),
    ("brands 三 entry",  len(fp["brands"].split("|")) == 3, fp["brands"]),
    ("pointer fine",     fp["pt_fine"] and fp["any_fine"], f"pt={fp['pt_fine']} any={fp['any_fine']}"),
    ("hover 悬停",       fp["hov"] and fp["any_hov"], f"hov={fp['hov']} any={fp['any_hov']}"),
    ("maxTouchPoints=0", fp["touch"] == 0, str(fp["touch"])),
    ("几何 1080p",       fp["screen"] == "1920x1080", f"screen={fp['screen']} avail={fp['avail']}"),
    ("outer=inner",      fp["outer_eq_inner"], str(fp["outer_eq_inner"])),
    ("WebGL 真实硬件",   "Apple" in fp["gl_renderer"] or "Apple" in fp["gl_vendor"], f"{fp['gl_vendor']} / {fp['gl_renderer'][:60]}"),
    ("无 SwiftShader",   "SwiftShader" not in fp["gl_renderer"], fp["gl_renderer"][:70]),
]
print(f"{'检查项':<18} {'结果':<4} 实测值")
ok = 0
for name, passed, detail in checks:
    print(f"{name:<18} {'✅' if passed else '❌'}   {detail}")
    ok += passed
print(f"\n{ok}/{len(checks)} 绿")
sys.exit(0 if ok == len(checks) else 1)
