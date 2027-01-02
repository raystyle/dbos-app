---
type: Worker
name: worker-tls
role: TLS/SSH 指纹探针(grip 吸收+SSH 自解析;第七 worker)
admin_port: 3010
vmid: pi-worker-tls-1
queue: tls
capabilities: [ja3, ja4, ja4s, hassh, socks5-tunnel, cert-summary]
PRODUCES: ["[[Dataset/tls-probes]]", "[[Dataset/ssh-probes]]"]
EMITS_TO: ["[[ObservabilityPlane/otel-otlp]]", "[[ObservabilityPlane/sysdb-receipts]]"]
USES: ["[[DbosPrimitive/dbos-queue]]", "[[DbosPrimitive/dbos-workflow]]", "[[DbosPrimitive/dbos-step]]"]
---
owner 裁定(2027-01-02,参考 github.com/yourpwnguy/grip MIT 定制):
grip tls/fp 纯函数核 vendor(third_party/grip)——JA3/JA4/JA4S+
证书摘要;net 面自写 SOCKS5 隧道(全代理裁定,socks5://proxy-pool:1080
任意端口透传,HTTP CONNECT fallback)。

双协议:proto=tls(ja4 指纹面)/proto=ssh(banner+KEXINIT→HASSH,
RFC 4253 自解析,DEBUG/IGNORE 夹层重读判例)。
into_std nonblocking 残留判例(sync IO 须 set_nonblocking(false))。
api POST /api/v1/tls/jobs;control 注册表 worker-tls:3010。
