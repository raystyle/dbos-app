---
type: WorkerScript
name: bronze-lake
engine: python-uv
contract: 行集→staging parquet→PyIceberg commitTable(bronze 信封+_batch_id 幂等)
RUNS_ON: ["[[Worker/worker-pipe]]"]
WRITES: ["[[Dataset/bronze]]"]
---
deploy/scripts/bronze_lake.py;PyIceberg 0.12 锁版;Bearer 鉴权 Basin catalog。
