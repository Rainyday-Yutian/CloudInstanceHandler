# tests/integration/test_eip.py
"""
华为云 GEIP 带宽采集 + Prometheus 指标构建 集成测试
（迁移自 script/eip_test.py，明文 AKSK 已改经 .env 注入）。

⚠️ 行为变更：原脚本会真实 push_to_gateway 到生产 pushgateway（http://your.pushgateway:9091）。
迁移后默认只构建指标并按 Prometheus 文本格式打印（generate_latest），推送行已注释——
测试不应静默写入生产监控。确需真实推送时手动放开最后一行。

生产版打点脚本在 script/data_doting/push_geip_bandwidth.py（未迁移，保持不动）。

运行：pytest -m integration tests/integration/test_eip.py
未配置 HWYUN_ACCESS_KEY / HWYUN_SECRET_KEY、TEST_HWYUN_GEIP_NAME_LIKE
或缺 prometheus_client 时自动 skip。
"""
import os

import pandas as pd
import pytest

from cloudinstancehandler.hwyun.VPC import GEIP
from cloudinstancehandler.common.funcs import get_time_range

pytest.importorskip("prometheus_client", reason="需要 prometheus_client 构建/展示指标")
from prometheus_client import CollectorRegistry, Gauge, push_to_gateway, generate_latest

pytestmark = pytest.mark.integration


def test_geip_bandwidth_metrics(credentials):
    """GEIP 拉取 → 出入带宽指标 → 统一 schema → Prometheus 指标构建

    查询目标经 TEST_HWYUN_GEIP_NAME_LIKE 注入（GEIP 名称模糊匹配串）：
    真实业务名不入仓库，未配置时自动 skip。
    """
    ak, sk = credentials("hwyun")
    name_like = os.getenv("TEST_HWYUN_GEIP_NAME_LIKE")
    if not name_like:
        pytest.skip("TEST_HWYUN_GEIP_NAME_LIKE not configured (GEIP 名称模糊匹配串, see .env.example)")

    geip_obj = GEIP(ak, sk)
    geip_obj.fetch_instance_info(name_like=name_like)
    assert not geip_obj.instance_info.empty, f"未找到 name_like={name_like!r} 的 GEIP 实例"
    # isp 字段值替换：CT -> tel, CU -> cnc, CM -> mob
    isp_mapping = {"CT": "tel", "CU": "cnc", "CM": "mob"}
    geip_obj.instance_info["isp"] = geip_obj.instance_info["isp"].replace(isp_mapping)

    # 展平绑定信息并查询被绑定实例（target_instance_id / target_instance_name）
    geip_obj.extract_associate_instance_info()
    geip_obj.query_binded_info()

    time_range = get_time_range(start_offset_minutes=5, end_offset_minutes=0)
    instance_ids = geip_obj.instance_info["id"].tolist()

    # 出方向带宽（下行 downstream_bandwidth）
    df_out = geip_obj.fetch_metric_data(
        region_id="cn-north-4", instance_ids=instance_ids,
        metric_name="downstream_bandwidth", time_range=time_range, period="60",
        native_filter="max", field_name="max", statistics_approach=["last"],
        rename_field_name="bandwidth_out",
    )
    # 入方向带宽（上行 upstream_bandwidth）
    df_in = geip_obj.fetch_metric_data(
        region_id="cn-north-4", instance_ids=instance_ids,
        metric_name="upstream_bandwidth", time_range=time_range, period="60",
        native_filter="max", field_name="max", statistics_approach=["last"],
        rename_field_name="bandwidth_in",
    )

    # 合并出/入带宽，并将监控维度列重命名为 id
    df_metric = pd.merge(df_out, df_in, on="geip_global_eip_id") \
        .rename(columns={"geip_global_eip_id": "id"})

    # 合并实例元信息与带宽数据
    geip_obj.instance_data = pd.merge(geip_obj.instance_info, df_metric, on="id")

    # 统一字段命名，便于后续接入火山云 EIP 带宽
    geip_obj.instance_data = geip_obj.instance_data.rename(columns={
        "id": "eip_id",
        "ip_address": "eip_address",
        "name": "eip_name",
        "associate_instance_type": "instance_type",
    })
    # csp 为云厂商常量，region 取被绑定实例所在地域
    geip_obj.instance_data["csp"] = geip_obj.csp_name
    geip_obj.instance_data["region"] = geip_obj.instance_data["associate_region"]

    # 统一字段（多云通用 schema）
    unified_columns = [
        "eip_id",
        "eip_address",
        "eip_name",
        "target_instance_id",
        "target_instance_name",
        "instance_type",
        "isp",
        "region",
        "csp",
        "bandwidth_out_last",
        "bandwidth_in_last",
    ]
    geip_obj.instance_data = geip_obj.instance_data[unified_columns]

    # 上报 Prometheus（出、入带宽各一条，使用 direction 标签区分）
    registry = CollectorRegistry()
    label_names = [
        "eip_id", "eip_address", "eip_name",
        "target_instance_id", "target_instance_name", "instance_type",
        "isp", "region", "csp", "direction",
    ]
    gauge_bandwidth = Gauge("eip_bandwidth", "EIP Bandwidth", label_names, registry=registry)
    for _, row in geip_obj.instance_data.iterrows():
        common_labels = {label: row[label] for label in label_names if label != "direction"}
        gauge_bandwidth.labels(**common_labels, direction="out").set(row["bandwidth_out_last"])
        gauge_bandwidth.labels(**common_labels, direction="in").set(row["bandwidth_in_last"])

    # 按 Prometheus 文本格式打印 registry 中的所有指标（替代原脚本的真实推送）
    print(generate_latest(registry).decode("utf-8"))
    # print(geip_obj.instance_data)

    # ⚠️ 真实推送到生产 pushgateway——测试默认不执行，需要时手动放开：
    # push_to_gateway('http://your.pushgateway:9091', job='demo_biz', registry=registry)
