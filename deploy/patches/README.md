# nisshi 自维护补丁集（用户裁定 2026-12-30：不提上游，本仓长期维护）

上游：https://github.com/nisshi-io/nisshi（钉 v0.9.2）
镜像：`nisshi-iceberg:0.9.2`（pi-server 生产，compose 钉版）
补丁：`nisshi-iceberg-catalog-token.patch`（v3，2 文件 3 处改动）

## 补丁内容（为什么存在）

| # | 文件 | 改动 | 根因 |
|---|---|---|---|
| 1 | `src/.../berg.rs` | `ICEBERG_CATALOG_TOKEN`/`ICEBERG_CREDENTIAL` → REST catalog **Bearer 鉴权透传** | 0.9.2 只支持 basic 静态凭据；Cloudflare Basin Catalog 要 Bearer |
| 2 | `src/.../berg.rs` | `ICEBERG_CATALOG_VENDED=1` → **不注入静态 S3 props**，让 Basin `loadTable` 响应自带的临时 SigV4 凭据生效 | Basin `__r2_data_catalog/` 拒静态键（官方 vended credentials 机制） |
| 3 | `src/.../json/arrow.rs` | **跳过未声明属性**（无 field id 的字段不进 iceberg writer） | 0.9.2 实码违反自家 data-lake.md 的 "takes none" 承诺；上游 HEAD 已重写为 schema 驱动+拒绝语义（升级后本项补丁可退役） |

兼容性：无鉴权 catalog / 纯 parquet / delta 模式不受影响（过滤仅影响未声明属性入湖）。

## 重建（pi-server，BuildKit 缓存增量分钟级）

```sh
git clone --depth 1 --branch v0.9.2 https://github.com/nisshi-io/nisshi.git ~/nisshi-src
rm ~/nisshi-src/.dockerignore          # 上游 dockerignore 只留 dist/，会排除全部源码
git -C ~/nisshi-src apply <dbos-app>/deploy/patches/nisshi-iceberg-catalog-token.patch
docker build -f <dbos-app>/deploy/Dockerfile.nisshi-patch -t nisshi-iceberg:0.9.2 ~/nisshi-src
```

## 升级 runbook（换 nisshi 版本时）

1. 改 clone 分支/tag → 新版本
2. `git apply --check` 验补丁：
   ```sh
   git -C ~/nisshi-src apply --check <dbos-app>/deploy/patches/nisshi-iceberg-catalog-token.patch
   ```
   - **干净应用** → 直接重建
   - **冲突** → 手工 rebase 三处（对照上表定位），diff 上游新实现（尤其 #3：上游已重写为 schema 驱动，若新版本原生支持则退役 #3 只留 #1/#2）
3. 镜像 tag 跟版本走（`nisshi-iceberg:0.10.0` 式），compose 同步钉版
4. **Basin 回归验收**（不可省）：
   - `nisshi cat produce` 进 jobs topic（validation=false）→ 湖写不报 `TopicWithoutSchema`
   - R2 `__r2_data_catalog/` 下临时凭据可列出表（vended 生效）
   - 未声明属性记录入湖成功（含全 null 列批次——0.9.2 Null bug 对照）
   - 无鉴权 catalog / parquet 模式抽查一单

## 维护纪律

- 补丁版本号（文件头 `v3`）随改动递增；每次 rebase 记一行变更
- 上游大版本（1.0/重写）发布时重估三项是否还需要
- 上游 issue 跟踪口（未提 PR，但跟踪）：catalog 鉴权面与 vended-credentials 是其 Roadmap 候选
