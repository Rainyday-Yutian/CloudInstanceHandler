# tests/integration/test_volcengine.py
"""
火山云真实 API 集成测试（迁移自 script/volc_test.py，明文 AKSK 已改经 .env 注入）。

运行：pytest -m integration tests/integration/test_volcengine.py
未配置 VOLCENGINE_ACCESS_KEY / VOLCENGINE_SECRET_KEY 时自动 skip。
"""
import asyncio
from pprint import pprint

import pandas as pd
import pytest

from cloudinstancehandler.volcengine.IAM import IAM
from cloudinstancehandler.volcengine.ECS import ECS
from cloudinstancehandler.volcengine.VPC import BandwidthPackage
from cloudinstancehandler.volcengine.Resource import Resource
from cloudinstancehandler.common.funcs import get_time_range

pytestmark = pytest.mark.integration


def test_ecs_fetch_regions(credentials):
    """地域列表查询（对齐 aliyun fetch_regions_async 范式：结果同时存入 self.regions）"""
    ak, sk = credentials("volcengine")
    ecs = ECS(ak, sk)
    df_regions = asyncio.run(ecs.fetch_regions())
    print("\n===== ECS.fetch_regions() =====")
    print(df_regions.to_string())
    print(f"[test] self.regions 累积: {len(ecs.regions)} 行")
    assert not df_regions.empty, "fetch_regions 返回为空"
    # raw_data=True 时返回原始 List[Dict]
    # pprint(asyncio.run(ecs.fetch_regions(raw_data=True)))


def test_resource_center_search(credentials):
    """ResourceCenter 资源清单（官方 SDK 版）：资源计数 + 首页明细抽样（max_pages=1 不拉全量）"""
    ak, sk = credentials("volcengine")
    resource = Resource(ak, sk)

    df_counts = asyncio.run(resource.fetch_resource_counts(group_by_key="ResourceType"))
    print("\n===== Resource.fetch_resource_counts() =====")
    print(df_counts.head(20).to_string())
    assert not df_counts.empty, "资源计数为空"
    assert set(df_counts.columns) >= {"count", "group_name"}

    records = asyncio.run(resource.fetch_instance_info(page_size=20, max_pages=1, sleep_time=0))
    print(f"[test] 首页资源明细: {len(records)} 条，instance_info: {resource.instance_info.shape}")
    assert len(resource.instance_info) == len(records)
    if records:
        # SDK 版返回 snake_case 字段（签名版 *_signed 为 PascalCase）
        assert 'resource_id' in records[0], f"字段命名异常: {list(records[0].keys())}"


# ==================== 以下为原脚本中注释保留的试验片段（按需取用，ak/sk 经 credentials("volcengine") 获取） ====================

    # iam = IAM(ak,sk)
    # pprint(iam.fetch_users_batch(user_names=["user001","user002","user003"]))

    # ===== 带宽包 EIP 带宽排名测试（上海地域，共享带宽包 bwp-xxxxxxxxxxxxxxxxxxxxxxxx）=====
    # pd.set_option('display.max_columns', None)
    # pd.set_option('display.width', 300)

    # bwp = BandwidthPackage(ak, sk)
    # records = asyncio.run(bwp.fetch_instance_info(
    #     region_id="cn-shanghai",
    #     instance_ids=["bwp-yyyyyyyyyyyyyyyyyyyyyyyy"]
    # ))
    # if records:
    #     print(f"[test] 带宽包数量: {len(records)}，包内 EIP 数量: {len(records[0].get('eip_addresses') or [])}")

    # # 最近10分钟 ~ 最近5分钟（避开未出齐的监控点）
    # time_range = get_time_range(start_offset_minutes=10, end_offset_minutes=5)

    # # 出方向带宽排名（含昨日同比 + 绑定实例信息 target_instance_id/target_instance_name）
    # df_rank = asyncio.run(bwp.get_eip_bandwidth_rank(time_range, direction="out"))
    # print("\n===== get_eip_bandwidth_rank(direction='out') =====")
    # print(df_rank.to_string())
    # df_rank.to_excel("带宽排名.xlsx", index=False)

    # # 入方向带宽排名，仅取前3条
    # df_rank_in = asyncio.run(bwp.get_eip_bandwidth_rank(time_range, direction="in", display_size=3))
    # print("\n===== get_eip_bandwidth_rank(direction='in', display_size=3) =====")
    # print(df_rank_in.to_string())
