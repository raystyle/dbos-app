"""资产台账探活刷新：pentest wide CSV × scan-results 流对拍合并。

用法（py 项目内）:
  uv run python refresh_assets.py <wide.csv> <job_id> [keep_status]
  # keep_status 逗号分隔（owner 裁定 2026-12-31 默认 "200,301"——
  # 503 等拒答资产不要，只留确认存活+跳转）

逻辑：
  1. 读台账（ip/port/service_name/老 status_code/title/server）
  2. 从 scan-results 流取该 job 全部新鲜行（url→status/title/techs/rt_ms）
  3. url 键连接 → 新列 fresh_status/fresh_title/fresh_techs/fresh_rt_ms/alive
  4. 输出三块：存活总览 / 变化明细（状态码变了·死了·标题变了）/ 合并 CSV
"""
from __future__ import annotations

import sys
from pathlib import Path

import polars as pl

sys.path.insert(0, str(Path(__file__).resolve().parent / "src"))
from pxtool import remote  # noqa: E402


def build_url(ip: str, port: int, ssl: bool) -> str:
    return f"{'https' if ssl else 'http'}://{ip}:{port}"


def main() -> None:
    wide_csv, job_id = sys.argv[1], sys.argv[2]
    keep = {int(s) for s in (sys.argv[3] if len(sys.argv) > 3 else "200,301").split(",")}
    out_csv = str(Path(wide_csv).with_name(Path(wide_csv).stem + "_refresh.csv"))

    # 老台账（每行一个 doc；ip:port 可能重复——doc 级保留）
    old = pl.read_csv(wide_csv)
    old = old.with_columns(
        pl.col("service_name").str.contains("ssl").alias("_ssl")
    ).with_columns(
        (pl.when(pl.col("_ssl"))
         .then(pl.lit("https://")).otherwise(pl.lit("http://"))
         + pl.col("ip") + pl.lit(":") + pl.col("port").cast(pl.Utf8)
        ).alias("url")
    )

    # 新鲜流数据
    v = remote.results(job=job_id, offset=0)
    rows = v.get("rows", [])
    if not rows:
        sys.exit("该 job 流内无记录")
    fresh = pl.DataFrame(rows).with_columns(pl.col("rt_ms").cast(pl.Float64, strict=False))

    # 合并（doc 级左连）
    merged = old.join(
        fresh.select(
            pl.col("url").alias("_furl"), "status", "title", "techs", "rt_ms"
        ),
        left_on="url", right_on="_furl", how="left",
    ).rename({
        "status": "fresh_status", "title": "fresh_title",
        "techs": "fresh_techs", "rt_ms": "fresh_rt_ms",
    }).with_columns(
        pl.col("fresh_status").is_not_null().alias("alive")
    )

    # ---- 存活总览 ----
    total, alive = merged.height, merged["alive"].sum()
    print(f"== 台账 {total} doc / 唯一 url {old['url'].n_unique()} ==")
    print(f"存活: {alive}（{100 * alive / total:.1f}%）/ 探不到: {total - alive}")

    # ---- 变化明细 ----
    st_changed = merged.filter(
        pl.col("alive") & (pl.col("fresh_status") != pl.col("status_code"))
    )
    print(f"\n[状态码变化] {st_changed.height} doc")
    if st_changed.height:
        print(st_changed.select("ip", "port", "status_code", "fresh_status")
              .group_by(["status_code", "fresh_status"]).len()
              .sort("len", descending=True).head(15))

    dead = merged.filter(
        ~pl.col("alive") & (pl.col("verdict") == "confirmed")
    ).select("ip", "port", "old_title" if "old_title" in merged.columns else "title",
             "status_code").unique()
    print(f"\n[原 confirmed 现探不到] {dead.height} 个 ip:port")
    if 0 < dead.height <= 30:
        print(dead)

    # 新状态码分布
    print("\n[新状态码分布]")
    print(merged.filter(pl.col("alive")).group_by("fresh_status").len()
          .sort("len", descending=True).head(12))

    # 技术栈 top
    tech = (merged.filter(pl.col("alive") & (pl.col("fresh_techs") != ""))
            .with_columns(pl.col("fresh_techs").str.split(",").alias("t"))
            .explode("t").with_columns(pl.col("t").str.strip_chars().alias("t"))
            .filter(pl.col("t") != "")
            .group_by("t").len().sort("len", descending=True))
    if tech.height:
        print("\n[技术栈 top 20]")
        print(tech.head(20))

    # 响应时间分位
    rt = merged.filter(pl.col("fresh_rt_ms") > 0)["fresh_rt_ms"]
    if rt.len():
        print(f"\n[响应 ms] p50={rt.median():.0f} p90={rt.quantile(0.9):.0f} max={rt.max():.0f}")

    # ---- 产出过滤（owner 裁定 2026-12-31：只要 200/301，503 等拒答资产不要）----
    # 统计仍报全量口径，落盘只留 keep 状态集
    kept = merged.filter(pl.col("alive") & pl.col("fresh_status").is_in(sorted(keep)))
    dropped = alive - kept.height
    print(f"\n[产出过滤] 保留 {kept.height} 行（状态 ∈ {sorted(keep)}），弃 {dropped} 行拒答/非白名单")

    merged.drop("_ssl", "_furl", "url", strict=False).write_csv(out_csv)
    kept.drop("_ssl", "_furl", "url", strict=False).write_csv(
        str(Path(out_csv).with_name(Path(out_csv).stem + "_keep.csv")))
    print(f"==> 合并表（全量 doc）{merged.height} 行 → {out_csv}")
    print(f"==> 保留表（状态∈{sorted(keep)}）{kept.height} 行 → "
          f"{Path(out_csv).with_name(Path(out_csv).stem + '_keep.csv')}")


if __name__ == "__main__":
    main()
