---
type: Dataset
name: gold
layer: gold
format: iceberg-parquet
namespace: gold
BINDS: ["[[LayerContract/gold-pure-function]]"]
---
金层=纯函数 F(snapshot ids,code_sha256,params);DBOS schedule 增量产线;
重建 diff=0 验收。
