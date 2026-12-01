# tests/integration/test_tencentcloud.py
"""
腾讯云真实 API 集成测试（迁移自 script/tencent_test.py，明文 AKSK 已改经 .env 注入）。

运行：pytest -m integration tests/integration/test_tencentcloud.py
未配置 TENCENTCLOUD_SECRET_ID / TENCENTCLOUD_SECRET_KEY、TEST_TENCENTCLOUD_BWP_ID 时自动 skip。

注：原脚本无 main guard、模块顶层直接执行，迁移时已包进测试函数；
原 `from ...TencentCloudInstance import *` 星号导入（实为取 get_time_range）已改为显式导入。
"""
import os
from pprint import pprint

import pandas as pd
import pytest

from cloudinstancehandler.tencentcloud.VPC import BWP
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


# ==================== 以下为原脚本中注释保留的试验片段 ====================

# 创建测试用的 dimensions_df
# dimensions_df = pd.DataFrame({
#     "instanceid": ["ins-abc123", "ins-def456", "ins-ghi789"],
#     "vpc_id":     ["vpc-111xxx", "vpc-111xxx", "vpc-222yyy"],
#     "device":     ["disk0", "disk1", "disk0"],
#     "region":     ["ap-guangzhou", "ap-guangzhou", "ap-beijing"]
# })

# print(dimensions_df)
