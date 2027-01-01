---
type: Worker
name: worker-downloader
role: 文件/语料下载(spider/llms/direct 三模式)
admin_port: 3002
vmid: pi-worker-downloader-1
capabilities: [download, crawl]
PRODUCES: ["[[Dataset/bronze]]"]
---
