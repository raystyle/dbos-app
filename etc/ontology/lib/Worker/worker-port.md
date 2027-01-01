---
type: Worker
name: worker-port
role: TCP 端口扫描(SOCKS5 代理+banner 嗅探)
admin_port: 3007
vmid: pi-worker-port-1
capabilities: [probe-port]
PRODUCES: ["[[Dataset/bronze]]"]
---
