# tests/integration/test_aliyun.py
"""
阿里云真实 API 集成测试（迁移自 script/aliyun_test.py，明文 AKSK 已改经 .env 注入）。

运行：pytest -m integration tests/integration/test_aliyun.py
未配置 ALIYUN_ACCESS_KEY / ALIYUN_SECRET_KEY 时自动 skip。

注：原脚本顶部 `from cloudinstancehandler.aliyuninsdatahandler import CBWP/EIP`（老单体模块）
已随 v1.1.0 归档移除，对应的新旧对比片段仅保留在下方注释中，不可再直接启用。
"""
import asyncio
import time
from pprint import pprint

import pandas as pd
import pytest

from cloudinstancehandler.aliyun.VPC import CBWP, EIP, IPv6
from cloudinstancehandler.aliyun.RAM import RAM
from cloudinstancehandler.aliyun.ECS import ECS, Disks, AutoSnapshotPolicy
from cloudinstancehandler.aliyun.NGW import NGW
from cloudinstancehandler.aliyun.SLB import SLB
from cloudinstancehandler.aliyun.AntiDDoS import AntiDDoS
from cloudinstancehandler.aliyun.Resource import Resource
from cloudinstancehandler.aliyun.CMS import CMS
from cloudinstancehandler.common.funcs import get_time_range

pytestmark = pytest.mark.integration


def test_ecs_fetch_instance_info_and_metric(credentials):
    """ECS 实例拉取 + 统一签名 fetch_metric_data（当前测试账号：北京 1 台 ECS）

    覆盖接口统一化后的核心链路：
    - fetch_instance_info(region_id=...) → instance_info 累积
    - fetch_metric_data(statistics_approach=["max"]) → 按维度列分组统计
    - fetch_metric_data 缺省 statistics_approach → 返回原始监控点（fetch 名实相符契约）
    """
    ak, sk = credentials("aliyun")
    start_time = time.time()

    ecs = ECS(ak, sk)
    records = asyncio.run(ecs.fetch_instance_info(region_id="cn-beijing"))
    assert records, "cn-beijing 未拉到 ECS 实例（检查账号资源与 RAM 授权）"
    assert not ecs.instance_info.empty, "instance_info 未累积"
    print(f"[1] fetch_instance_info: {len(records)} 台, 列数 {ecs.instance_info.shape[1]}")

    instance_id = ecs.instance_info.iloc[0]["InstanceId"]
    time_range = get_time_range(start_offset_minutes=30, end_offset_minutes=5, print_time_range=False)

    # 带统计：缺省 group_by=维度列 instanceId
    df_stats = ecs.fetch_metric_data(
        region_id="cn-beijing", instance_ids=[instance_id],
        metric_name="CPUUtilization", time_range=time_range, period="300",
        statistics_approach=["max"],
    )
    print(f"[2] fetch_metric_data 统计输出:\n{df_stats.to_string(index=False)}")
    assert "CPUUtilization_max" in df_stats.columns, "统计列缺失"
    assert not ecs.metric_data.empty, "metric_data 原始点缓存为空"

    # 缺省统计：返回原始监控点
    df_raw = ecs.fetch_metric_data(
        region_id="cn-beijing", instance_ids=[instance_id],
        metric_name="CPUUtilization", time_range=time_range, period="300",
    )
    assert {"timestamp", "instanceId"} <= set(df_raw.columns), f"原始点列异常: {df_raw.columns.tolist()}"
    print(f"[3] 缺省 statistics_approach → 原始点 {df_raw.shape[0]} 行")

    print(f"\n总耗时: {time.time() - start_time:.2f} 秒")


def test_resource_center(credentials):
    """资源中心（ResourceCenter）冒烟：服务状态 → 资源计数 → 资源清单抽样拉取

    账号级中心化 API；未开通资源中心时自动 skip（开通属写操作，测试中不代做）。
    """
    ak, sk = credentials("aliyun")
    res = Resource(ak, sk)

    status = asyncio.run(res.fetch_service_status())
    print(f"[1] fetch_service_status: {status}")
    if status.get("ServiceStatus") != "Enabled":
        pytest.skip("ResourceCenter 未开通")

    df_counts = asyncio.run(res.fetch_resource_counts("ResourceType"))
    print(f"[2] fetch_resource_counts:\n{df_counts.to_string(index=False)}")
    assert {"count", "group_name"} <= set(df_counts.columns), f"输出列异常: {df_counts.columns.tolist()}"

    records = asyncio.run(res.fetch_instance_info(page_size=20, max_pages=1, sleep_time=0))
    print(f"[3] fetch_instance_info: 本次抽样 {len(records)} 条, instance_info 共 {len(res.instance_info)} 行")


def test_cms_alarm_rules(credentials):
    """云监控告警规则冒烟：规则拉取 + 本地展开规则×资源明细"""
    ak, sk = credentials("aliyun")
    cms = CMS(ak, sk)

    rules = asyncio.run(cms.fetch_alarm_rules())
    print(f"[1] fetch_alarm_rules: {len(rules)} 条规则")
    if rules:
        print(f"    规则字段示例: {sorted(rules[0].keys())}")

    df = cms.fetch_alarms_associated_resources()
    if not df.empty:
        print(f"[2] fetch_alarms_associated_resources:\n{df.head().to_string(index=False)}")
        assert {"alarm_id", "resource_id", "scope"} <= set(df.columns), f"统一列缺失: {df.columns.tolist()}"
    else:
        print("[2] fetch_alarms_associated_resources: 无规则或规则未展开出资源（空表）")


# ==================== 以下为原脚本中注释保留的试验片段（按需取用，ak/sk 经 credentials("aliyun") 获取） ====================

    # 老 CBWP 用例（旧账号资源，现测试账号无 CBWP，留档）：
    # test = CBWP(ak, sk)
    # asyncio.run(test.fetch_instance_info(region_id="cn-shanghai", instance_ids=["cbwp-xxxxxxxxxxxxxxxxxxxxx"]))
    # assert not test.instance_info.empty
    # eips = test.extract_eip_from_ins_info()

    # st = CBWP(ak,sk)
    # asyncio.run(st.getInsInfo(region_id="cn-shanghai"，page_size=1))
    # pprint(asyncio.run(st.fetch_instance_info(region_id="cn-shanghai", instance_ids=["cbwp-xxxxxxxxxxxxxxxxxxxxx"])))

    # eip_test = EIP(ak,sk)
    # pprint(asyncio.run(eip_test._fetch_eip_by_filter_async("cn-shenzhen",page_size=50, status="InUse",isp="BGP")))
    # pprint(asyncio.run(eip_test._fetch_eip_specific_async("cn-shenzhen",page_size=50,allocation_ids=["eip-xxxxxxxxxxxxxxxxxxxxx",])))

    # asyncio.run(st.fetch_instance_info(region_id="cn-shenzhen"))
    # df_eip = st.extract_eip_from_ins_info()
    # print(df_eip)
    # asyncio.run(eip_test.fetch_instance_info(region_id="cn-shenzhen",page_size=50, instance_ids=df_eip['AllocationId'].tolist()))
    # duration = time.time() - start_time
    # print(f"[Debug] 新版本耗时 {duration:.4f} 秒") # 1.0872

    # 老版本对比（aliyuninsdatahandler 已归档移除，以下片段不可再运行，仅留档）：
    # start_time = time.time()
    # old_CBWP = old_CBWP(ak,sk)
    # old_CBWP.getCBWPInfo(region_id="cn-shenzhen", page_size=50)
    # df_eip = old_CBWP.extractEIPFromInsInfo()
    # print(df_eip)
    # old_EIP = old_EIP(ak,sk)
    # old_EIP.getEIPInfo(region_id="cn-shenzhen",page_size=50, instance_ids=df_eip['AllocationId'].tolist())
    # duration = time.time() - start_time
    # print(f"[Debug] 旧版本耗时 {duration:.4f} 秒") # 1.1360s

    # st = ECS(ak,sk)
    # pprint(asyncio.run(st.fetch_instance_info(region_id="cn-shenzhen", page_size=100)))
    # print(st.instance_info)

    # st = Disks(ak,sk)
    # pprint(asyncio.run(st.fetch_instance_info(region_id="cn-shenzhen", page_size=100)))

    # st = AutoSnapshotPolicy(ak,sk)
    # pprint(asyncio.run(st.fetch_instance_info(region_id="cn-shenzhen", page_size=100)))
    # print(st.instance_info)

    # # 测试 fetch_disk_policies: 取前 3 个策略测试批量查询
    # if not st.instance_info.empty:
    #     test_policy_ids = st.instance_info['AutoSnapshotPolicyId'].head(3).tolist()
    #     print(f"\n\n[Debug] 测试并发批量查询策略关联的磁盘，策略ID: {test_policy_ids}")

    #     df = asyncio.run(
    #         st.fetch_disk_policies(
    #             region_id="cn-shenzhen",
    #             policy_ids=test_policy_ids,
    #             auto_accumulate=True
    #         )
    #     )
    #     print(f"\n[Debug] 批量查询结果:")
    #     print(df)
    #     print(f"\n[Debug] instance_data 累积的数据:")
    #     print(st.instance_data)

    # ==================== 需求：查询没有做快照的 ECS ====================
    # 1. 全量获取 ECS 实例
    # ecs = ECS(ak, sk)
    # print("[Step 1] 获取所有 ECS 实例...")
    # asyncio.run(ecs.fetch_instance_info(region_id="cn-shenzhen", page_size=100))
    # print(f"共获取 {len(ecs.instance_info)} 个 ECS 实例")
    # # 只保留需要的字段，避免后续 merge 时字段冲突
    # ecs_info = ecs.instance_info[['InstanceId', 'InstanceName', 'RegionId', 'Status']].copy()

    # # 2. 全量获取云硬盘（Disks）
    # disks = Disks(ak, sk)
    # print("[Step 2] 获取所有云硬盘...")
    # asyncio.run(disks.fetch_instance_info(region_id="cn-shenzhen", page_size=100))
    # print(f"共获取 {len(disks.instance_info)} 个云硬盘")

    # # 3. 获取所有云硬盘关联的自动快照策略
    # policy = AutoSnapshotPolicy(ak, sk)
    # disk_ids = disks.instance_info['DiskId'].tolist()
    # print(f"\n[Step 3] 查询 {len(disk_ids)} 个云硬盘关联的快照策略...")
    # asyncio.run(
    #     policy.fetch_disk_policies(
    #         region_id="cn-shenzhen",
    #         disk_ids=disk_ids,
    #         auto_accumulate=True
    #     )
    # )
    # print(f"共找到 {len(policy.instance_data)} 条关联关系")

    # # 4. 关联数据：将 Disks 和 策略关联结果 merge
    # print("\n[Step 4] 关联云硬盘和快照策略数据...")
    # df_result = pd.merge(
    #     disks.instance_info,
    #     policy.instance_data,
    #     on='DiskId',
    #     how='left'
    # )
    # print(f"关联后共 {len(df_result)} 条记录")

    # # 5. 再次关联：将 ECS 实例信息通过 InstanceId 关联进去
    # print("\n[Step 5] 关联 ECS 实例信息...")
    # df_result = pd.merge(
    #     df_result,
    #     ecs_info,
    #     on='InstanceId',
    #     how='left'
    # )
    # print(f"最终关联后共 {len(df_result)} 条记录")

    # # 6. 导出到 Excel
    # print("\n[Step 6] 导出数据到 Excel...")
    # output_file = f'no_snapshot_disks_{time.strftime("%Y%m%d_%H%M%S")}.xlsx'
    # with pd.ExcelWriter(output_file) as writer:
    #     df_result.to_excel(writer, sheet_name='All_Data', index=False)
    # print(f"数据已导出到: {output_file}")

    # ==================== 增强版：遍历所有地域 ====================
    # print("增强版：遍历所有地域，只处理有 ECS 的地域\n")

    # # 1. 获取所有地域信息
    # ecs_client = ECS(ak, sk)
    # print("[Step 1] 获取所有地域信息...")
    # regions_df = asyncio.run(ecs_client.fetch_regions_async())
    # region_ids = regions_df['RegionId'].tolist()
    # print(f"共获取 {len(region_ids)} 个地域: {region_ids}")

    # all_results_full = []
    # all_results_simple = []

    # # 2. 遍历所有地域，只处理有 ECS 实例的地域
    # for region_id in region_ids:
    #     print(f"\n[Step 2] 处理地域: {region_id}")

    #     # 2.1. 获取该地域的 ECS 实例
    #     ecs = ECS(ak, sk)
    #     asyncio.run(ecs.fetch_instance_info(region_id=region_id, page_size=100))

    #     if len(ecs.instance_info) == 0:
    #         print(f"  跳过 {region_id}: 该地域无 ECS 实例")
    #         continue

    #     print(f"  获取到 {len(ecs.instance_info)} 个 ECS 实例")

    #     # 2.2. 获取该地域的云硬盘
    #     disks = Disks(ak, sk)
    #     asyncio.run(disks.fetch_instance_info(region_id=region_id, page_size=100))
    #     print(f"  获取到 {len(disks.instance_info)} 个云硬盘")

    #     # 2.3. 关联数据：将 Disks 和 ECS 通过 InstanceId merge
    #     df_result_full = pd.merge(
    #         disks.instance_info,
    #         ecs.instance_info,
    #         on='InstanceId',
    #         how='left',
    #         suffixes=('_disk', '_ecs')
    #     )
    #     print(f"  完整关联后共 {len(df_result_full)} 条记录")

    #     # 2.4. 精简版数据（只保留关键字段）
    #     ecs_info = ecs.instance_info[['InstanceId', 'InstanceName', 'RegionId', 'Status']].copy()
    #     df_result_simple = pd.merge(
    #         disks.instance_info,
    #         ecs_info,
    #         on='InstanceId',
    #         how='left'
    #     )
    #     print(f"  精简关联后共 {len(df_result_simple)} 条记录")

    #     all_results_full.append(df_result_full)
    #     all_results_simple.append(df_result_simple)

    # # 3. 合并所有地域的数据
    # if all_results_full:
    #     final_df_full = pd.concat(all_results_full, ignore_index=True)
    #     final_df_simple = pd.concat(all_results_simple, ignore_index=True)
    #     print(f"\n[Step 3] 合并所有地域数据，共 {len(final_df_full)} 条记录")

    #     # 4. 过滤数据：排除 K8s 实例和特定名称的实例
    #     print("[Step 4] 过滤数据...")

    #     def is_k8s_instance(row):
    #         """判断是否为 K8s 实例（使用文本包含匹配）"""
    #         # 检查 Tags_ecs 字段是否包含 ack.aliyun.com
    #         tags = row.get('Tags_ecs', '')
    #         if pd.notna(tags):
    #             tags_str = str(tags)
    #             if 'ack.aliyun.com' in tags_str or 'k8s.aliyun.com' in tags_str:
    #                 return True
    #         return False

    #     def should_exclude(row):
    #         """判断是否应该排除该实例"""
    #         # 1. 检查是否为 K8s 实例
    #         if is_k8s_instance(row):
    #             return True

    #         # 2. 检查 InstanceName 是否包含排除关键字
    #         instance_name = row.get('InstanceName', '')
    #         if pd.notna(instance_name):
    #             exclude_keywords = ['httpdown', '采集']
    #             if any(keyword in str(instance_name) for keyword in exclude_keywords):
    #                 return True

    #         return False

    #     # 过滤完整数据
    #     mask = final_df_full.apply(should_exclude, axis=1)
    #     final_df_filtered = final_df_full[~mask].copy()
    #     print(f"过滤后剩余 {len(final_df_filtered)} 条记录（排除了 {len(final_df_full) - len(final_df_filtered)} 条 K8s 和特定名称的实例）")

    #     # 过滤精简数据（使用相同的索引）
    #     final_df_simple_filtered = final_df_simple.loc[final_df_filtered.index].copy()

    #     # 5. 导出到 Excel（三个 sheet）
    #     print("[Step 5] 导出数据到 Excel...")
    #     output_file = f'disk_snapshot_check_{time.strftime("%Y%m%d_%H%M%S")}.xlsx'
    #     with pd.ExcelWriter(output_file) as writer:
    #         final_df_full.to_excel(writer, sheet_name='Full_Data', index=False)
    #         final_df_filtered.to_excel(writer, sheet_name='Filtered_Data', index=False)
    #         final_df_simple_filtered.to_excel(writer, sheet_name='Simple_Data', index=False)
    #     print(f"数据已导出到: {output_file}")
    #     print("\n提示：")
    #     print("- 'Full_Data' sheet: 完整版数据，包含所有字段（未过滤）")
    #     print("- 'Filtered_Data' sheet: 过滤后的完整数据（排除 K8s 和特定名称实例）")
    #     print("- 'Simple_Data' sheet: 过滤后的精简数据（只保留关键字段）")
    #     print("在 Excel 中可以通过筛选 AutoSnapshotPolicyId 列是否为空来查看哪些磁盘没有快照策略")
    # else:
    #     print("没有找到任何有 ECS 实例的地域")

    # test = EIP(ak, sk)
    # asyncio.run(test.fetch_instance_info(region_id="cn-shanghai",instance_ids=eips['AllocationId'].to_list()))
    # rank = asyncio.run(test.get_eip_bandwidth_rank(time_range=get_time_range(start_offset_minutes=5),direction='out',display_size=1000))
    # print(rank[rank['InstanceName'].isna()]['AllocationId'])

    # test = ECS(ak,sk)
    # print(asyncio.run(test.fetch_regions_async()))

    # test = RAM(ak,sk)
    # pprint(asyncio.run(test.fetch_users_batch_async(user_names=['user001'])))

    # test = AntiDDoS(ak,sk)
    # pprint(asyncio.run(test.fetch_eip_location_batch_async(ip_addresses=["192.0.2.11","192.0.2.12","2001:db8::1","192.0.2.13"])))
    # print(test.instance_info)

    # ipv4 = EIP(ak,sk)
    # pprint(asyncio.run(ipv4.fetch_instance_info(region_id="cn-qingdao",instance_ids=["eip-yyyyyyyyyyyyyyyyyyyyy"])))

    # ipv6 = IPv6(ak,sk)
    # pprint(asyncio.run(ipv6.fetch_instance_info(region_id="cn-shanghai")))
    # ipv6.extract_bandwidth_info()
    # ipv6.instance_info.to_excel("ipv6_bandwidth_info.xlsx")
