---
type: Repo
license: MIT
name: pola-rs/polars
role: adopted
stars: 40943
version: 0.55.2
---

Polars 0.55.2 计算引擎（2026-08-06 发版；workspace main 0.55.1）。feature lazy/parquet/async/cloud/aws/aws-config；scan_parquet 接受 ScanArgsParquet.cloud_options，CloudOptions::with_aws 接受 (AmazonS3ConfigKey, value) 走 object_store；内部自带 polars_core::runtime::ASYNC 并在 frame/mod.rs 使用 spawn_blocking。
