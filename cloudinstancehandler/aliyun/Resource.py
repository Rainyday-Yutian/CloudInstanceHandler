# coding: utf-8
"""
阿里云资源中心（ResourceCenter，API 版本 2022-12-01）账号级资源清单模块

重构来源/对标模块：volcengine/Resource.py（火山云资源中心，输出列与快照语义对齐）、
hwyun/RMS.py（华为云资源概览），属四云资源清单与告警规则统一契约的一部分。

实现说明：
- 走 Tea 新版异步 SDK（alibabacloud_resourcecenter20221201），方法全 async
- ResourceCenter 为中心化服务，Config 显式指定统一 endpoint resourcecenter.aliyuncs.com，
  不做 regional 解析
- 记录字段为 API 原始 PascalCase（ResourceId/ResourceName/ResourceType/RegionId 等）
- 参数级错误（MissingParameter/InvalidParameter）立即上抛；其余错误（权限/网络/限流）
  打印 [Error] 后终止分页循环、返回已收集部分（守卫范式照抄 aliyun/AntiDDoS.py）
"""

import asyncio
from typing import Any, Dict, List, Optional

import pandas as pd

from cloudinstancehandler.aliyun.AliyunInstance import AliyunInstance

# --- 新版 Tea SDK 导入 ---
from alibabacloud_tea_openapi import models as open_api_models
from alibabacloud_resourcecenter20221201.client import Client as ResourceCenterClient
from alibabacloud_resourcecenter20221201 import models as rc_models


class Resource(AliyunInstance):
    """
    阿里云资源中心（ResourceCenter）：搜索账号下所有云资源，无需逐产品调用

    已知陷阱（调用前务必了解）：
    1. 需先开通资源中心服务：未开通时所有查询接口报错。可先用 fetch_service_status 查状态，
       未开通则经 enable_service 开通，并轮询至 InitialStatus == 'Finished' 再查清单；
    2. SearchResources 只返回调用者有权限的资源：子用户缺少某产品只读权限时，该产品资源
       在清单中天然缺失，空结果 ≠ 账号无资源，跨账号/权限核对时注意。

    典型用法：
        res = Resource(ak, sk)
        status = await res.fetch_service_status()            # 先确认已开通
        df_counts = await res.fetch_resource_counts('Region') # 资源分布概览
        records = await res.fetch_instance_info()             # 全量清单 → instance_info（快照覆盖）
    """

    # filter 条目的 PascalCase / snake_case 键 → SDK Filter 模型属性名映射
    # （SDK 模型属性为 value（List[str]），兼容 API 文档的 Value/Values 两种写法）
    _FILTER_KEY_MAP = {
        "Key": "key",
        "MatchType": "match_type",
        "Value": "value",
        "Values": "value",
        "values": "value",
    }

    # fetch_resource_counts 对外契约值 → API GroupByKey 实际值映射
    _GROUP_BY_KEY_MAP = {
        "ResourceType": "ResourceType",
        "Region": "RegionId",          # 统一契约值，对齐火山云
        "ResourceGroupId": "ResourceGroupId",
    }

    def __init__(self, access_key: str, secret_key: str) -> None:
        super().__init__(access_key, secret_key)

    def _create_client(self) -> ResourceCenterClient:
        """创建资源中心客户端（中心化服务，显式指定统一 endpoint）"""
        config = open_api_models.Config(
            access_key_id=self.access_key,
            access_key_secret=self.secret_key,
            endpoint="resourcecenter.aliyuncs.com",
        )
        return ResourceCenterClient(config)

    @staticmethod
    def _is_param_error(e: Exception) -> bool:
        """参数级错误判定（守卫清单对齐 AntiDDoS.py）"""
        text = str(e)
        return "MissingParameter" in text or "InvalidParameter" in text

    @classmethod
    def _build_sdk_filter(cls, filter_items, model_cls):
        """
        filter 参数 → SDK Filter 模型列表

        条目为 dict 时，键兼容 PascalCase（Key/MatchType/Value 或 Values）与
        snake_case（key/match_type/value）两种写法；value 传单个字符串时自动包装为列表。
        条目已是 SDK Filter 模型实例时原样透传。
        """
        if not filter_items:
            return None
        converted = []
        for item in filter_items:
            if isinstance(item, dict):
                normalized = {}
                for k, v in item.items():
                    key = cls._FILTER_KEY_MAP.get(k, k)
                    if key == "value" and isinstance(v, str):
                        v = [v]
                    normalized[key] = v
                converted.append(model_cls(**normalized))
            else:
                converted.append(item)
        return converted

    async def fetch_service_status(self) -> Dict[str, Any]:
        """
        查询资源中心服务开通状态（GetResourceCenterServiceStatus，无请求参数）

        Returns:
            Dict[str, Any]: 响应 to_map()，关键字段：
                - ServiceStatus: 'Enabled' / 'Disabled'（服务是否已开通）
                - InitialStatus: 'Pending' / 'Finished'（存量资源快照是否构建完成）
                查询失败（非参数级错误）打印 [Error] 并返回空 dict
        """
        client = self._create_client()
        try:
            resp = await client.get_resource_center_service_status_with_options_async(self.runtime)
            return resp.body.to_map() if resp.body else {}
        except Exception as e:
            if self._is_param_error(e):
                raise
            print(f"[Error] Failed to get ResourceCenter service status: {e}")
            return {}

    async def enable_service(self) -> Dict[str, Any]:
        """
        开通资源中心服务（EnableResourceCenter，无请求参数）

        说明：
        - 开通动作本身免费；
        - 权限要求：需主账号操作，或为子用户额外授权。资源中心 ReadOnly 系统策略
          不包含 EnableResourceCenter 与 ram:CreateServiceLinkedRole，子用户需
          AliyunResourceCenterFullAccess 或等价自定义策略；
        - 开通成功后账号级资源快照在后台构建，建议轮询 fetch_service_status
          直至 InitialStatus == 'Finished' 再查询清单，否则可能查到不完整快照。

        Returns:
            Dict[str, Any]: 响应 to_map()（含 RequestId）；失败打印 [Error] 返回空 dict
        """
        client = self._create_client()
        try:
            resp = await client.enable_resource_center_with_options_async(self.runtime)
            return resp.body.to_map() if resp.body else {}
        except Exception as e:
            if self._is_param_error(e):
                raise
            print(f"[Error] Failed to enable ResourceCenter: {e}")
            return {}

    async def fetch_resource_counts(
        self,
        group_by_key: str = "ResourceType",
        filter: Optional[List[Dict[str, Any]]] = None,
    ) -> pd.DataFrame:
        """
        统计当前账号现存资源数量分布（GetResourceCounts）

        Args:
            group_by_key: 分组维度（统一契约，对齐火山云）：'ResourceType' 或 'Region'
                （'Region' 内部映射为 API 的 'RegionId'）；额外允许 'ResourceGroupId' 透传；
                非法值抛 ValueError
            filter: 过滤条件列表，条目为 dict（键兼容 Key/MatchType/Value 与
                key/match_type/value 两种写法）或已构造好的 SDK Filter 模型（可选）

        Returns:
            pd.DataFrame: 归一化为列 count / group_name 的计数表（对齐火山云输出列）；
                查询失败（非参数级错误）打印 [Error] 返回带列名的空表
        """
        if group_by_key not in self._GROUP_BY_KEY_MAP:
            raise ValueError(
                f"group_by_key must be one of {list(self._GROUP_BY_KEY_MAP.keys())}"
            )

        client = self._create_client()
        req = rc_models.GetResourceCountsRequest(
            group_by_key=self._GROUP_BY_KEY_MAP[group_by_key],
            filter=self._build_sdk_filter(filter, rc_models.GetResourceCountsRequestFilter),
        )
        try:
            resp = await client.get_resource_counts_with_options_async(req, self.runtime)
        except Exception as e:
            if self._is_param_error(e):
                raise
            print(f"[Error] GetResourceCounts failed: {e}")
            return pd.DataFrame(columns=["count", "group_name"])

        counts = resp.body.resource_counts or []
        # 响应字段 PascalCase（Count/GroupName），归一化为小写列名对齐火山云
        rows = [{"count": item.count, "group_name": item.group_name} for item in counts]
        return pd.DataFrame(rows, columns=["count", "group_name"])

    async def fetch_instance_info(
        self,
        page_size: int = 100,
        filter: Optional[List[Dict[str, Any]]] = None,
        sort_by: Optional[str] = None,
        sort_order: Optional[str] = None,
        sleep_time: float = 2,
        max_pages: Optional[int] = None,
        auto_accumulate: bool = True,
    ) -> List[Dict[str, Any]]:
        """
        搜索当前账号下的全部资源（SearchResources，NextToken 分页，异步）

        已知陷阱（同类 docstring）：
        1. 资源中心需先开通，否则接口报错；
        2. 只返回调用者有权限的资源：子用户缺产品只读权限时清单天然缺失，
           空结果 ≠ 账号无资源。

        Args:
            page_size: 每页返回数量（API 上限 500，超出自动收敛，最小 1）
            filter: 过滤条件列表，条目为 dict（键兼容 PascalCase 的 Key/MatchType/Value 或
                Values 与 snake_case 的 key/match_type/value；value 传单个字符串时自动包装为
                列表）或已构造好的 SDK Filter 模型（可选）
            sort_by: 排序字段，SDK/API 当前仅支持 'CreateTime'（大小写不敏感），非法值抛 ValueError
            sort_order: 排序方式 'ASC'/'DESC'（大小写不敏感，内部转大写）；仅在 sort_by 提供时生效
            sleep_time: 分页间隔休眠秒数（避免接口限流，默认 2 秒）
            max_pages: 最多拉取页数（None → 拉全量；冒烟测试/抽样场景使用）
            auto_accumulate: 是否自动写入 instance_info。快照语义：整体覆盖
                （对齐火山云 volcengine/Resource.py，不用 _accumulate_instance_info 追加）；
                本次一条未取到（如首页即报错）时保留旧数据不清空

        Returns:
            List[Dict[str, Any]]: 资源记录列表（API 原始 PascalCase 字段：
                ResourceId/ResourceName/ResourceType（形如 ACS::ECS::Instance）/RegionId/
                Tags/CreateTime/IpAddresses/ZoneId/ResourceGroupId 等）
        """
        page_size = max(1, min(int(page_size), 500))

        sort_criterion = None
        if sort_by is not None:
            if sort_by.lower() != "createtime":
                raise ValueError("sort_by 当前仅支持 'CreateTime'（SDK/API 约束）")
            order = "ASC"
            if sort_order is not None:
                order = str(sort_order).upper()
                if order not in ("ASC", "DESC"):
                    raise ValueError("sort_order must be 'ASC' or 'DESC'")
            sort_criterion = rc_models.SearchResourcesRequestSortCriterion(
                key="CreateTime", order=order
            )

        client = self._create_client()
        req = rc_models.SearchResourcesRequest(
            max_results=page_size,
            filter=self._build_sdk_filter(filter, rc_models.SearchResourcesRequestFilter),
            sort_criterion=sort_criterion,
        )

        raw_records: List[Dict[str, Any]] = []
        pages_fetched = 0
        while True:
            try:
                resp = await client.search_resources_with_options_async(req, self.runtime)
            except Exception as e:
                # 参数级错误立即上抛；其余错误打印后终止循环、返回已收集部分
                if self._is_param_error(e):
                    raise
                print(f"[Error] SearchResources failed (page {pages_fetched + 1}): {e}")
                break
            body = resp.body
            items = body.resources or []
            raw_records.extend([item.to_map() for item in items])
            pages_fetched += 1
            next_token = body.next_token
            if not next_token:
                break
            if max_pages is not None and pages_fetched >= max_pages:
                break
            req.next_token = next_token
            await asyncio.sleep(sleep_time)

        if auto_accumulate and raw_records:
            # 全量快照语义：覆盖而非追加（对齐 volcengine/Resource.py）
            self.instance_info = pd.DataFrame(raw_records)

        return raw_records

    async def fetch_resource_types(
        self,
        accept_language: str = "zh-CN",
    ) -> pd.DataFrame:
        """
        查询资源中心支持的资源类型字典（ListResourceTypes）

        Args:
            accept_language: 返回文案语言，'zh-CN' 或 'en-US'（默认 'zh-CN'）

        Returns:
            pd.DataFrame: 资源类型字典（列：ResourceType/ProductName/ResourceTypeName/
                FilterKeys/RelatedResourceTypes/CodeMapping，API 原始 PascalCase）；
                查询失败（非参数级错误）打印 [Error] 返回带列名的空表
        """
        client = self._create_client()
        req = rc_models.ListResourceTypesRequest(accept_language=accept_language)
        try:
            resp = await client.list_resource_types_with_options_async(req, self.runtime)
        except Exception as e:
            if self._is_param_error(e):
                raise
            print(f"[Error] ListResourceTypes failed: {e}")
            return pd.DataFrame(columns=["ResourceType", "ProductName", "ResourceTypeName"])

        items = resp.body.resource_types or []
        return pd.DataFrame([item.to_map() for item in items])
