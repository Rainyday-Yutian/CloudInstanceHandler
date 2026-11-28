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
