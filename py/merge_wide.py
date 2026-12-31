"""三轮探活合并宽表：台账 × 全量IP轮 × 跳转跟随轮 × 域名SNI轮 → 一张宽表。

用法: uv run python merge_wide.py
产出: pentest_console_master_wide_refresh.csv（台账原列 + 三轮 fresh_* 列 + alive/keep 标记）
"""
from __future__ import annotations

import sys
from pathlib import Path

import polars as pl

sys.path.insert(0, str(Path(__file__).resolve().parent / "src"))
from pxtool import remote  # noqa: E402

WIDE = "../data/assets/pentest_console_master_wide.csv"
OUT = "../data/assets/pentest_console_master_wide_refresh.csv"
IP_JOB = "scan:scan:0:10-10"           # ① 全量 5367 裸 IP
FOLLOW_JOB = "scan:scan:0:11-11-rerun-1798653205083"  # ② 跳转跟随
DOMAIN_JOB = "scan:scan:0:12-12-rerun-1798653569005"  # ③ 域名 SNI


def rows_of(job: str) -> pl.DataFrame:
    v = remote.results(job=job, offset=0)
    rows = v.get("rows", [])
    if not rows:
        sys.exit(f"job 无记录: {job}")
    return pl.DataFrame(rows).with_columns(pl.col("rt_ms").cast(pl.Float64, strict=False))


def main() -> None:
    old = pl.read_csv(WIDE)
    old = old.with_columns(
        # 裸 IP 轮键
        (pl.when(pl.col("service_name").str.contains("ssl"))
          .then(pl.lit("https://")).otherwise(pl.lit("http://"))
          + pl.col("ip") + pl.lit(":") + pl.col("port").cast(pl.Utf8)).alias("_ip_url"),
        # 域名轮键（hostname 非空才有）
        pl.when(pl.col("hostname").is_not_null() & (pl.col("hostname").str.strip_chars() != ""))
          .then(
              pl.when(pl.col("service_name").str.contains("ssl"))
                .then(pl.lit("https://")).otherwise(pl.lit("http://"))
                + pl.col("hostname").str.strip_chars() + pl.lit(":")
                + pl.col("port").cast(pl.Utf8))
          .otherwise(pl.lit(None))
          .alias("_dom_url"),
    )

    # 判例：join 前源列显式改名——撞名后 polars 自动加 _right 后缀，
    # 事后 rename 会打到原台账列上（fresh_ip_title 装旧标题的数据事故）
    ip = (rows_of(IP_JOB)
          .select(
              pl.col("url").alias("_ip_url"),
              pl.col("status").alias("fresh_ip_status"),
              pl.col("title").alias("fresh_ip_title"),
              pl.col("techs").alias("fresh_ip_techs"),
              pl.col("rt_ms").alias("fresh_ip_rt_ms")))
    fl = (rows_of(FOLLOW_JOB)
          .select(
              pl.col("url").alias("_ip_url"),
              pl.col("status").alias("fresh_follow_status"),
              pl.col("title").alias("fresh_follow_title"),
              pl.col("rt_ms").alias("fresh_follow_rt_ms")))
    dm = (rows_of(DOMAIN_JOB)
          .select(
              pl.col("url").alias("_dom_url"),
              pl.col("status").alias("fresh_domain_status"),
              pl.col("title").alias("fresh_domain_title"),
              pl.col("rt_ms").alias("fresh_domain_rt_ms")))

    merged = (
        old
        .join(ip, on="_ip_url", how="left")
        .join(fl, on="_ip_url", how="left")
        .join(dm, on="_dom_url", how="left")
        .with_columns(
            pl.col("fresh_ip_status").is_not_null().alias("alive"),
            # 终态口径：跳转轮优先（跟随到终点），否则裸 IP 轮；域名轮单列对拍
            pl.coalesce("fresh_follow_status", "fresh_ip_status").alias("fresh_status"),
        )
        .with_columns(
            # 确认目标判定（owner 裁定 2026-12-31：存活只是门槛，重点是
            # 标题内容还是不是我们的品牌——IP/域名易主后可能活着但已非我方）：
            # fresh 标题（跟随终点优先）含该行台账 brand（大小写不敏感）
            # 或控制台族签名兜底
            (
                pl.col("alive")
                & (
                    pl.col("brand").is_not_null() & (pl.col("brand").str.strip_chars() != "")
                    & pl.coalesce("fresh_follow_title", "fresh_ip_title", "fresh_domain_title")
                        .str.to_lowercase()
                        .str.contains(pl.col("brand").str.to_lowercase())
                )
            ).fill_null(False).alias("确认目标"),
        )
    )

    # ---- 总览 ----
    total = merged.height
    alive = merged["alive"].sum()
    brand_ok = merged["确认目标"].sum()
    print(f"== 台账 {total} doc ==")
    print(f"存活(有应答): {alive}（{100 * alive / total:.1f}%）")
    print(f"确认目标(标题仍是自家品牌): {brand_ok} / 存活但非我方内容: {alive - brand_ok}")
    print(f"\n[裸IP轮状态码]")
    print(merged.filter(pl.col("alive")).group_by("fresh_ip_status").len()
          .sort("len", descending=True).head(10))
    print(f"\n[域名轮状态码（SNI 对拍，{merged['fresh_domain_status'].is_not_null().sum()} doc 有域名）]")
    print(merged.filter(pl.col("fresh_domain_status").is_not_null())
          .group_by("fresh_domain_status").len().sort("len", descending=True).head(10))
    print(f"\n[裸IP vs 域名 状态分歧]（SNI 错配信号=虚拟主机/CDN 分流）")
    disagree = merged.filter(
        pl.col("fresh_domain_status").is_not_null()
        & (pl.col("fresh_ip_status") != pl.col("fresh_domain_status")))
    print(disagree.group_by(["fresh_ip_status", "fresh_domain_status"]).len()
          .sort("len", descending=True).head(10))
    print(f"\n[确认目标按 brand 分布]")
    print(merged.filter(pl.col("确认目标")).group_by("brand").len()
          .sort("len", descending=True).head(8))

    merged = merged.rename({"alive": "存活"})
    merged.drop("_ip_url", "_dom_url", strict=False).write_csv(OUT)
    print(f"\n==> 合并宽表 {merged.height} doc × {merged.width} 列 → {OUT}")
    print("   新列: fresh_ip_* / fresh_follow_* / fresh_domain_* / fresh_status / 存活 / 确认目标")


if __name__ == "__main__":
    main()
