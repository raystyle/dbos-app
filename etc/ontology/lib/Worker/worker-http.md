---
type: Worker
name: worker-http
role: httpx 批量服务探测(强制代理,分块检查点)
admin_port: 3006
vmid: pi-worker-scan-1
capabilities: [probe-http, content-archive]
PRODUCES: ["[[Dataset/bronze]]"]
---
原 worker-scan 更名;KAFKA_GROUP_ID=worker-scan 锚消费位(v2 双轨期)。api 前缀 /api/v1/http/*(命名对齐裁定:路由前缀=worker 本体名)。
