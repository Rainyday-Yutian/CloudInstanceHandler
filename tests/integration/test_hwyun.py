# tests/integration/test_hwyun.py
"""
华为云真实 API 集成测试（迁移自 script/hwyun_test.py，明文 AKSK 已改经 .env 注入）。

运行：pytest -m integration tests/integration/test_hwyun.py
未配置 HWYUN_ACCESS_KEY / HWYUN_SECRET_KEY 时自动 skip。

注：原脚本末尾 print 引用了未定义的 duration（NameError，原脚本残留 bug），迁移时已修正；
原脚本顶部对 aliyun.VPC 的无用导入已移除。
"""
import time
from pprint import pprint

import pandas as pd
import pytest

from cloudinstancehandler.hwyun.IAM import IAM
from cloudinstancehandler.hwyun.VPC import GEIP, GBWP
from cloudinstancehandler.hwyun.RMS import RMS
from cloudinstancehandler.hwyun.CES import CES
from cloudinstancehandler.common.funcs import get_time_range

pytestmark = pytest.mark.integration


def test_gbwp_fetch_instance_info(credentials):
    """GBWP（全球带宽包）全量拉取（原脚本当前启用的用例）"""
    ak, sk = credentials("hwyun")
    start_time = time.time()

    hw_bwp = GBWP(ak, sk)
    hw_bwp.fetch_instance_info()
    print(hw_bwp.instance_info.columns)
    assert not hw_bwp.instance_info.empty, "GBWP instance_info 为空"

    print(f"\n[Info] 总耗时: {time.time() - start_time:.2f} 秒")


def test_rms_resources_inventory(credentials):
    """RMS 账号资源清单：资源概览 + 单类型明细（只拉 ecs.cloudservers，避免全量扫账号）"""
    ak, sk = credentials("hwyun")

    rms = RMS(ak, sk)
    df_summary = rms.fetch_resources_summary()
    print("\n===== RMS.fetch_resources_summary() =====")
    print(df_summary.head(20).to_string())
    assert not df_summary.empty, "RMS 资源概览为空"
    assert 'provider_type' in df_summary.columns

    records = rms.fetch_instance_info(provider_types=["ecs.cloudservers"])
    print(f"[test] ecs.cloudservers 资源数: {len(records)}，instance_info 累积: {len(rms.instance_info)} 行")
    assert len(rms.instance_info) == len(records)


def test_ces_alarm_rules(credentials):
    """CES 告警规则：cn-north-4 规则列表 + 规则×资源关联合并"""
    ak, sk = credentials("hwyun")

    ces = CES(ak, sk)
    rules = ces.fetch_alarm_rules(region_id="cn-north-4")
    print(f"\n[test] cn-north-4 告警规则数: {len(rules)}，instance_info 累积: {len(ces.instance_info)} 行")
    assert len(ces.instance_info) == len(rules)
    if rules:
        df_merged = ces.fetch_alarms_associated_resources(sleep_time=0.2)
        print("===== CES.fetch_alarms_associated_resources() =====")
        print(df_merged.head(20).to_string())


# ==================== 以下为原脚本中注释保留的试验片段（按需取用，ak/sk 经 credentials("hwyun") 获取） ====================

    # hw_test = GEIP(ak, sk)
    # hw_test.fetch_instance_info(bandwidth_id_list=["f86425d3-e025-49ee-b908-b14f9736bcce"])

    # print(hw_test.instance_info)
    # test = hw_test.get_eip_bandwidth_rank(time_range=get_time_range(start_offset_minutes=5),display_size=20)
    # print(test)
    # test.to_excel("test.xlsx")

    # test = IAM(ak,sk)
    # # pprint(test.get_domain_id())
    # pprint(test.fetch_users_batch(user_names=["user001"]))
