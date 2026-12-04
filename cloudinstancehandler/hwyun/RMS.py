# coding: utf-8
"""
华为云 RMS（资源管理服务）模块 — 账号级云资源清单

重构来源（原 hwyuninsdatahandler.py 单体老文件的 Resources 类）：
- get_all_resources_summary → fetch_resources_summary（结果存 self.resources_summary，不再占用 instance_info）
- get_resources_by_type     → fetch_resources_by_type（明细累积进 instance_info，老版累积进 InsData）
- get_resources_data        → fetch_instance_info（老 is_ignore_list 布尔旗标拆为
                              provider_types / exclude_provider_types 两个显式互斥参数）
- 老 get_all_resources（ListAllResources，未写完的打印桩）未迁移，见项目 TODO

注意：
- RMS 为全局服务：GlobalCredentials + 固定接入地域（默认 cn-north-4），资源记录自带 region 字段
- 参数级错误（HTTP 400）立即上抛；其余错误（权限/网络等）打印 [Error] 容错返回已收集部分
  （对齐 2.0.1+ 吞异常策略；老实现出错时会丢弃已分页收集的数据，现改为保留）
"""
import time
from typing import Any, Dict, List, Optional

import pandas as pd

from cloudinstancehandler.hwyun.HwyunInstance import HwyunInstance

from huaweicloudsdkcore.auth.credentials import GlobalCredentials
from huaweicloudsdkcore.exceptions import exceptions
from huaweicloudsdkrms.v1.region.rms_region import RmsRegion
import huaweicloudsdkrms.v1 as RmsV1


class RMS(HwyunInstance):
    """
    华为云账号级资源清单（RMS 资源管理服务）

    典型用法（对应告警规则扫描类场景）：
        rms = RMS(ak, sk)
        rms.fetch_resources_summary()                                  # 资源概览（类型×地域计数）
        rms.fetch_instance_info(exclude_provider_types=["vpc.vpcs"])   # 按类型拉取资源明细
        rms.save_instance_info()
    """

    def __init__(self, access_key, secret_key) -> None:
        super().__init__(access_key, secret_key)
        self.resources_summary = pd.DataFrame()

    def _create_client(self, region_id: str = "cn-north-4"):
        """RMS 为全局服务，使用 GlobalCredentials（区别于基类的 BasicCredentials）"""
        credentials = GlobalCredentials(self.access_key, self.secret_key)
        return RmsV1.RmsClient.new_builder() \
            .with_credentials(credentials) \
            .with_region(RmsRegion.value_of(region_id)) \
            .build()

    def fetch_resources_summary(self, region_id: str = "cn-north-4") -> pd.DataFrame:
        """
        统计账号内资源数量分布（CollectAllResourcesSummary）

        响应为 provider → types → regions 三层嵌套，此处展开为平表：
        API 返回的计数字段 + provider / type / provider_type 三列。
        结果覆盖存入 self.resources_summary（不进 instance_info），
        作为 fetch_instance_info 的资源类型筛选依据。

        Args:
            region_id: RMS 接入地域（全局服务，任意有效地域均可，默认 cn-north-4）

        Returns:
            pd.DataFrame: 资源概览表（请求失败时为空表）
        """
        client = self._create_client(region_id)
        rows: List[Dict[str, Any]] = []
        try:
            request = RmsV1.CollectAllResourcesSummaryRequest()
            response_json = client.collect_all_resources_summary(request).to_json_object()
            for provider in response_json:
                provider_name = provider.get('provider')
                for type_item in provider.get('types', []):
                    type_name = type_item.get('type')
                    for region_count in type_item.get('regions', []):
                        row = dict(region_count)
                        row['provider'] = provider_name
                        row['type'] = type_name
                        row['provider_type'] = f"{provider_name}.{type_name}"
                        rows.append(row)
        except exceptions.ClientRequestException as e:
            if e.status_code == 400:
                raise
            print(f"[Error] Failed to collect RMS resources summary: Request id: {e.request_id}\n"
                  f"Status code: {e.status_code}, error code: {e.error_code}\n"
                  f"Error message: {e.error_msg}")
        self.resources_summary = pd.DataFrame(rows)
        return self.resources_summary

    def fetch_resources_by_type(
        self,
        provider: str,
        resource_type: str,
        limit: int = 200,
        region_id: str = "cn-north-4",
        auto_accumulate: bool = True
    ) -> List[Dict[str, Any]]:
        """
        拉取单一资源类型的全部资源（ListResources，marker 分页）

        Args:
            provider: 云服务提供商（如 'ecs'、'vpc'、'obs'）
            resource_type: 资源类型（如 'cloudservers'、'vpcs'、'buckets'），对应 SDK 请求字段 type
            limit: 单页数量（API 上限 200，超出自动收敛）
            region_id: RMS 接入地域（默认 cn-north-4）
            auto_accumulate: 是否自动累积到 self.instance_info

        Returns:
            List[Dict[str, Any]]: 原始资源记录列表（id/name/region/provider/type/tags 等字段）；
            分页中途出错时返回已收集部分
        """
        limit = max(1, min(int(limit), 200))
        client = self._create_client(region_id)
        raw_records: List[Dict[str, Any]] = []
        try:
            request = RmsV1.ListResourcesRequest()
            request.provider = provider
            request.type = resource_type
            request.limit = limit
            response_json = client.list_resources(request).to_json_object()
            raw_records.extend(response_json.get('resources') or [])
            next_marker = (response_json.get('page_info') or {}).get('next_marker')
            while next_marker:
                request.marker = next_marker
                response_json = client.list_resources(request).to_json_object()
                raw_records.extend(response_json.get('resources') or [])
                next_marker = (response_json.get('page_info') or {}).get('next_marker')
        except exceptions.ClientRequestException as e:
            if e.status_code == 400:
                raise
            print(f"[Error] Failed to list RMS resources ({provider}.{resource_type}): Request id: {e.request_id}\n"
                  f"Status code: {e.status_code}, error code: {e.error_code}\n"
                  f"Error message: {e.error_msg}")
        if auto_accumulate and raw_records:
            self._accumulate_instance_info(raw_records)
        return raw_records

    def fetch_instance_info(
        self,
        provider_types: Optional[List[str]] = None,
        exclude_provider_types: Optional[List[str]] = None,
        limit: int = 200,
        region_id: str = "cn-north-4",
        sleep_time: float = 0,
        auto_accumulate: bool = True
    ) -> List[Dict[str, Any]]:
        """
        按资源类型批量拉取账号资源明细（替代老 get_resources_data）

        以 self.resources_summary 为清单确定待拉取的类型，逐类型调用 fetch_resources_by_type；
        summary 为空时自动先执行 fetch_resources_summary（对齐 IAM 自动 fetch_projects 范式）。

        Args:
            provider_types: 仅拉取这些资源类型（'provider.type' 格式，如 ['ecs.cloudservers']）；
                None → 不做包含过滤
            exclude_provider_types: 排除这些资源类型（与 provider_types 互斥，同传抛 ValueError）；
                None → 不做排除。两者皆 None → 拉取全部类型
            limit: 单类型请求的单页数量（上限 200）
            region_id: RMS 接入地域（默认 cn-north-4）
            sleep_time: 类型间请求间隔秒数（减轻接口压力，默认 0 不休眠）
            auto_accumulate: 是否自动累积到 self.instance_info

        Returns:
            List[Dict[str, Any]]: 本次拉取的全部资源原始记录列表
        """
        if provider_types is not None and exclude_provider_types is not None:
            raise ValueError("provider_types 与 exclude_provider_types 互斥，只能传其一")

        if self.resources_summary.empty:
            self.fetch_resources_summary(region_id=region_id)
        if self.resources_summary.empty:
            print("[Info] resources summary is empty, no resources to fetch.")
            return []

        df_target = self.resources_summary
        if exclude_provider_types:
            df_target = df_target[~df_target['provider_type'].isin(exclude_provider_types)]
        elif provider_types:
            df_target = df_target[df_target['provider_type'].isin(provider_types)]

        type_pairs = (
            df_target.drop_duplicates(subset=['provider', 'type'])[['provider', 'type']]
            .to_dict(orient='records')
        )
        raw_records: List[Dict[str, Any]] = []
        for pair in type_pairs:
            records = self.fetch_resources_by_type(
                provider=pair['provider'],
                resource_type=pair['type'],
                limit=limit,
                region_id=region_id,
                auto_accumulate=False
            )
            print(f"[Info] {pair['provider']}.{pair['type']}: {len(records)} resources")
            raw_records.extend(records)
            if sleep_time:
                time.sleep(sleep_time)

        if auto_accumulate and raw_records:
            self._accumulate_instance_info(raw_records)
        return raw_records
