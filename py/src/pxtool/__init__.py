"""dbos-app 本机数据面 CLI：扫描任务投递 / R2 取数 / Polars 分析。

架构位（.research/dbos-open-control-plane 终案）：R2 是唯一对外数据面，
本机（Mac）经 R2 直连订阅与取数；任务投递走 pi-server 的 nisshi 总线。
"""

__version__ = "0.1.0"
