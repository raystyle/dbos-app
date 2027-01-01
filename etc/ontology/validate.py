"""按 ontology-graph-spec 2.0.0 schema 校验 etc/ontology/ontology.yaml。

结构门（研究判例 d1-config-projection-single-source 的第①门）：
spec 的 closed shape 校验 + 命名词汇表提取（nodes/relationships 的
name 字段清单——喂 v2-ontology-naming-alignment）。
"""
import json
import sys

import jsonschema
import yaml

doc = yaml.safe_load(open("etc/ontology/ontology.yaml"))
schema = json.load(open("/tmp/ogs-schema.json"))

validator = jsonschema.Draft202012Validator(schema)
errors = sorted(validator.iter_errors(doc), key=lambda e: list(e.path))
if errors:
    for e in errors[:10]:
        print(f"INVALID {'/'.join(map(str, e.path))}: {e.message[:160]}")
    sys.exit(1)

nodes = doc["nodes"]
rels = doc["relationships"]
print(f"valid: {len(nodes)} nodes, {len(rels)} relationships")

# 关系端点存在性（spec 之外的自检：from/to 的 node 须指向已定义 node id）
for rid, r in rels.items():
    for end in ("from", "to"):
        target = r[end]["node"] if isinstance(r[end], dict) else r[end]
        if target not in nodes:
            print(f"DANGLING {rid}.{end} -> {target}")
            sys.exit(1)
print("endpoints: all resolve")

# 命名词汇表（v2-ontology-naming-alignment 的输入面）
print("\n== vocabulary ==")
for nid, n in sorted(nodes.items()):
    print(f"  {n['labels']['identifier']:14s} {nid}")
verbs = sorted({r["type"] for r in rels.values()})
print(f"  relationship types: {', '.join(verbs)}")
