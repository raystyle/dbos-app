---
type: Worker
name: worker-browser
role: chrome-service 真实渲染抓取(重 JS/X 站)
admin_port: 3005
vmid: pi-worker-browser-1
capabilities: [browse-render, extract]
PRODUCES: ["[[Dataset/bronze]]"]
---
