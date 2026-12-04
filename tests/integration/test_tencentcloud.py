# tests/integration/test_tencentcloud.py
"""
腾讯云真实 API 集成测试（迁移自 script/tencent_test.py，明文 AKSK 已改经 .env 注入）。

运行：pytest -m integration tests/integration/test_tencentcloud.py
未配置 TENCENTCLOUD_SECRET_ID / TENCENTCLOUD_SECRET_KEY、TEST_TENCENTCLOUD_BWP_ID 时自动 skip。

注：原脚本无 main guard、模块顶层直接执行，迁移时已包进测试函数；
原 `from ...TencentCloudInstance import *` 星号导入（实为取 get_time_range）已改为显式导入。
"""
import os
import asyncio
from pprint import pprint

import pandas as pd
import pytest

from cloudinstancehandler.tencentcloud.VPC import BWP
from cloudinstancehandler.tencentcloud.Resource import Resource
from cloudinstancehandler.tencentcloud.Monitor import Monitor
from cloudinstancehandler.common.funcs import get_time_range

pytestmark = pytest.mark.integration


def test_bwp_fetch_metric_data(credentials):
    """BWP 出方向流量指标查询（原脚本当前启用的用例；已迁移至统一签名 fetch_metric_data）

    注：统一契约后 statistics_approach 缺省为 None（返回原始数据），
    此处显式传 ["max"] 以保留原脚本的默认统计输出语义。

    查询目标经 TEST_TENCENTCLOUD_BWP_ID 注入：真实资源 ID 不入仓库，未配置时自动 skip。
    """
    ak, sk = credentials("tencentcloud")
    bwp_id = os.getenv("TEST_TENCENTCLOUD_BWP_ID")
    if not bwp_id:
        pytest.skip("TEST_TENCENTCLOUD_BWP_ID not configured (共享带宽包 ID, see .env.example)")
    time_range = get_time_range(start_offset_minutes=10, end_offset_minutes=5)

    test = BWP(ak, sk)
    pprint(test.fetch_metric_data(region_id="ap-nanjing", metric_name="OutTraffic", instance_ids=[bwp_id], time_range=time_range, period=60, statistics_approach=["max"]))

    print(test.metric_data)


def test_resource_center_search(credentials):
    """资源中心（cloudrc）：计数（客户端聚合，内部自动拉明细）+ 首页明细抽样（max_pages=1 不拉全量）"""
    ak, sk = credentials("tencentcloud")
    resource = Resource(ak, sk)

    df_counts = asyncio.run(resource.fetch_resource_counts("ResourceType"))
    print("\n===== Resource.fetch_resource_counts('ResourceType') =====")
    print(df_counts.head(20).to_string())
    assert set(df_counts.columns) >= {"count", "group_name"}

    records = asyncio.run(resource.fetch_instance_info(page_size=20, max_pages=1, sleep_time=0))
    print(f"[test] 首页资源明细: {len(records)} 条，instance_info: {resource.instance_info.shape}")
    if records:
        assert "ResourceId" in records[0], f"字段命名异常: {list(records[0].keys())}"


def test_monitor_alarm_policies(credentials):
    """云监控告警策略：策略一次拉全 + 逐策略展开绑定对象（规范列 alarm_id/resource_id/scope）"""
    ak, sk = credentials("tencentcloud")
    monitor = Monitor(ak, sk)

    rules = asyncio.run(monitor.fetch_alarm_rules())
    print(f"[test] 告警策略数: {len(rules)}")
    if rules:
        df = monitor.fetch_alarms_associated_resources(sleep_time=0.2)
        print("\n===== Monitor.fetch_alarms_associated_resources() =====")
        print(df.head(20).to_string())
        if not df.empty:
            assert set(df.columns) >= {"alarm_id", "resource_id", "scope"}


# ==================== 以下为原脚本中注释保留的试验片段 ====================

# 创建测试用的 dimensions_df
# dimensions_df = pd.DataFrame({
#     "instanceid": ["ins-abc123", "ins-def456", "ins-ghi789"],
#     "vpc_id":     ["vpc-111xxx", "vpc-111xxx", "vpc-222yyy"],
#     "device":     ["disk0", "disk1", "disk0"],
#     "region":     ["ap-guangzhou", "ap-guangzhou", "ap-beijing"]
# })

# print(dimensions_df)
