---
type: LayerContract
name: bronze-envelope
layer: bronze
enforcement: bronze_lake.py 信封化(commitTable 前置)
fields: [_source, _source_ref, _batch_id, _workflow_id, _fetched_at, _payload_sha256, _schema_version, ingest_date]
BINDS: ["[[Dataset/bronze]]"]
---
