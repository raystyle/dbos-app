---
type: WorkerScript
name: html-to-text
engine: nu
contract: html→{title,text,chars} 行(正则清洗)
RUNS_ON: ["[[Worker/worker-pipe]]"]
---
