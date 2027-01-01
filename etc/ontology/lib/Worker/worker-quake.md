---
type: Worker
name: worker-quake
role: 360 Quake 资产查询(scroll 翻页+AIMD 限流)
admin_port: 3008
vmid: pi-worker-quake-1
capabilities: [fetch-quake-assets]
PRODUCES: ["[[Dataset/bronze]]"]
---
