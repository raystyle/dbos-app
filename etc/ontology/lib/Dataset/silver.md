---
type: Dataset
name: silver
layer: silver
format: iceberg-parquet
namespace: silver
BINDS: ["[[LayerContract/silver-quality-gate]]"]
FLOWS_TO: ["[[Dataset/gold]]"]
---
银层=新的工作流,主要是 pipe 的工作(owner 裁定):silver-gate.nu 质量门产出。
