# coding: utf-8

import asyncio
from typing import Any, Dict, List, Optional

import pandas as pd

from cloudinstancehandler.volcengine.VolcInstance import VolcInstance
from cloudinstancehandler.volcengine.common_request import (
    VCMSearchResourcesRequest,
    VCMGetResourceCountsRequest,
)

import volcenginesdkcore
import volcenginesdkresourcecenter
from volcenginesdkcore.rest import ApiException


class Resource(VolcInstance):
    """
    火山云资源中心（ResourceCenter）

    搜索账号下所有云资源，无需指定具体产品。

    实现切换（2026-12）：fetch_instance_info / fetch_resource_counts 改用官方 SDK
    （volcenginesdkresourcecenter，已装 volcengine-python-sdk 5.0.38 即内置，无需升级依赖）；
    老的手写签名实现（common_request.py HMAC-SHA256 直连公共 API）原样保留，改名为
    fetch_instance_info_signed / fetch_resource_counts_signed，SDK 异常时可作降级备份。

    ⚠️ 两套实现的返回字段命名不同（调用方适配时注意）：
    - SDK 版：模型 to_dict() 输出 snake_case（resource_id / resource_name / service /
      resource_type / region / tags / create_time ...）
    - 签名版：API 原始 JSON 的 PascalCase（ResourceID / ResourceName / Service /
      ResourceType / Region / Tags / CreateTime ...）

    重构要点（原 volcinsdatahandler.Resource）：
    - getInsInfo → fetch_instance_info（异步；SDK 调用经 asyncio.to_thread 包装）
    - fetch_resource_counts 包装 GetResourceCounts 接口
    - 修复老实现跳过 super().__init__() 导致无 instance_info 等 DataFrame 属性的隐患
    - 基类由 BasicDataFrame 改为 VolcInstance（复用 _create_configuration；构造签名不变）
    """

    # 老签名请求体风格的 PascalCase 键 → SDK Filter 模型属性名映射（snake_case 键原样透传）
    _FILTER_KEY_MAP = {"Key": "key", "MatchType": "match_type", "Values": "values"}

    def __init__(self, access_key: str, secret_key: str) -> None:
        super().__init__(access_key, secret_key)

    def _create_api_instance(self, region_id: str) -> volcenginesdkresourcecenter.RESOURCECENTERApi:
        """创建 ResourceCenter API 客户端（每请求独立 ApiClient，避免并发下 set_default 全局状态竞争）"""
        configuration = self._create_configuration(region_id)
        return volcenginesdkresourcecenter.RESOURCECENTERApi(volcenginesdkcore.ApiClient(configuration))

    @classmethod
    def _build_sdk_filter(cls, filter_items, model_cls):
        """
        filter 参数 → SDK Filter 模型列表

        条目可为 dict（键兼容 PascalCase 的 Key/MatchType/Values 与 snake_case 两种写法）
        或已构造好的 SDK Filter 模型实例（原样透传）。
        """
        if not filter_items:
            return None
        converted = []
        for item in filter_items:
            if isinstance(item, dict):
                normalized = {cls._FILTER_KEY_MAP.get(k, k): v for k, v in item.items()}
                converted.append(model_cls(**normalized))
            else:
                converted.append(item)
        return converted

    async def fetch_instance_info(
        self,
        page_size: int = 100,
        filter: Optional[List[Dict[str, Any]]] = None,
        sort_by: Optional[str] = None,
        sort_order: Optional[str] = None,
        region_id: str = "cn-north-1",
        sleep_time: float = 2,
        max_pages: Optional[int] = None,
        auto_accumulate: bool = True
    ) -> List[Dict[str, Any]]:
        """
        搜索账号下所有云资源（官方 SDK 版，异步，NextToken 分页）

        Args:
            page_size: 每页返回数量（最大100）
            filter: 过滤条件列表，条目为 dict（key/match_type/values，兼容老 PascalCase
                写法 Key/MatchType/Values）或 FilterForSearchResourcesInput 实例
            sort_by: 排序字段（SDK 有枚举校验，当前仅 'CreateTime'；签名版为任意透传）
            sort_order: 排序方式（SDK 有枚举校验：'Asc'/'Desc'，大小写敏感）
            region_id: 请求接入地域（ResourceCenter 为中心化服务，与老签名实现一致默认 cn-north-1）
            sleep_time: 分页间隔休眠秒数（避免接口限流，默认2秒）
            max_pages: 最多拉取页数（None → 拉全量；冒烟测试/抽样场景使用）
            auto_accumulate: 是否自动存入 instance_info（全量快照语义：覆盖而非追加，与签名版一致）

        Returns:
            List[Dict[str, Any]]: 资源记录列表（snake_case 字段，与签名版的差异见类 docstring）
        """
        api_instance = self._create_api_instance(region_id)
        search_request = volcenginesdkresourcecenter.SearchResourcesRequest(
            max_results=page_size,
            filter=self._build_sdk_filter(
                filter, volcenginesdkresourcecenter.FilterForSearchResourcesInput
            ),
            sort_by=sort_by,
            sort_order=sort_order,
        )

        raw_records: List[Dict[str, Any]] = []
        pages_fetched = 0

        while True:
            try:
                response = await asyncio.to_thread(api_instance.search_resources, search_request)
            except ApiException as e:
                if getattr(e, "status", None) == 400:
                    raise  # 参数级错误立即上抛（对齐 2.0.1+ 吞异常策略）
                print(f"[Error] SearchResources failed: {e}")
                break
            response_dict = response.to_dict()
            raw_records.extend(response_dict.get("resources") or [])
            pages_fetched += 1
            next_token = response_dict.get("next_token")
            if not next_token:
                break
            if max_pages is not None and pages_fetched >= max_pages:
                break
            search_request.next_token = next_token
            await asyncio.sleep(sleep_time)

        if auto_accumulate and raw_records:
            # 与签名版保持一致：全量快照语义，覆盖而非追加
            self.instance_info = pd.DataFrame(raw_records)

        return raw_records

    async def fetch_resource_counts(
        self,
        group_by_key: str = "ResourceType",
        filter: Optional[List[Dict[str, Any]]] = None,
        region_id: str = "cn-north-1"
    ) -> pd.DataFrame:
        """
        统计现存资源数量分布（官方 SDK 版，异步）

        Args:
            group_by_key: 分组维度，'ResourceType' 或 'Region'（校验与签名版一致）
            filter: 过滤条件列表（格式同 fetch_instance_info）
            region_id: 请求接入地域（默认 cn-north-1）

        Returns:
            pd.DataFrame: 资源计数表（SDK 版列为 count / group_name；
            签名版为 API 原始 PascalCase 列）
        """
        if group_by_key not in ["ResourceType", "Region"]:
            raise ValueError("group_by_key must be one of ['ResourceType','Region']")

        api_instance = self._create_api_instance(region_id)
        counts_request = volcenginesdkresourcecenter.GetResourceCountsRequest(
            filter=self._build_sdk_filter(
                filter, volcenginesdkresourcecenter.FilterForGetResourceCountsInput
            ),
            group_by_key=group_by_key,
        )

        try:
            response = await asyncio.to_thread(api_instance.get_resource_counts, counts_request)
        except ApiException as e:
            if getattr(e, "status", None) == 400:
                raise
            print(f"[Error] GetResourceCounts failed: {e}")
            return pd.DataFrame()

        counts = response.to_dict().get("resource_counts") or []
        return pd.DataFrame(counts)

    # ==================== 老手写签名实现（保留作降级备份） ==================== #
    # 经 common_request.py 的 HMAC-SHA256 签名直连 open.volcengineapi.com，
    # 返回 API 原始 PascalCase 字段。功能与 SDK 版等价，不发 DeprecationWarning
    # （定位是降级备份而非废弃接口）；新调用方请优先使用上面的 SDK 版方法。

    async def fetch_instance_info_signed(
        self,
        page_size: int = 100,
        filter: Optional[List[Dict[str, Any]]] = None,
        sort_by: Optional[str] = None,
        sort_order: Optional[str] = None,
        sleep_time: float = 2,
        auto_accumulate: bool = True
    ) -> List[Dict[str, Any]]:
        """
        [手写签名老实现] 搜索账号下所有云资源（异步，NextToken 分页）

        与 SDK 版 fetch_instance_info 的差异：
        - 走 common_request.py 手写 HMAC 签名，sort_by/sort_order 无枚举校验（任意透传）
        - 返回/累积的记录为 API 原始 PascalCase 字段（ResourceID/ResourceName/...）
        - 无 region_id / max_pages 参数（接入地域在签名类内固定 cn-north-1，恒拉全量分页）

        Args:
            page_size: 每页返回数量（最大100）
            filter: 过滤条件列表（参考 SearchResources API 文档，PascalCase 键）
            sort_by: 排序字段
            sort_order: 排序方式（asc/desc）
            sleep_time: 分页间隔休眠秒数（避免接口限流，默认2秒）
            auto_accumulate: 是否自动累积到 instance_info（覆盖式，与老实现一致）

        Returns:
            List[Dict[str, Any]]: 原始资源记录列表
        """
        search_request = VCMSearchResourcesRequest(
            access_key=self.access_key,
            secret_key=self.secret_key,
            max_results=page_size,
            filter=filter,
            sort_by=sort_by,
            sort_order=sort_order
        )

        raw_records: List[Dict[str, Any]] = []

        while True:
            # 签名 HTTP 调用为同步 requests 实现，放入线程池避免阻塞事件循环
            response_json = await asyncio.to_thread(search_request.do_request)
            if not response_json:
                print("[Error] SearchResources returned empty result.")
                break
            resources = response_json.get("Resources") or []
            raw_records.extend(resources)
            next_token = response_json.get("NextToken")
            if not next_token:
                break
            search_request.next_token = next_token
            await asyncio.sleep(sleep_time)

        if auto_accumulate and raw_records:
            # 与老实现保持一致：全量覆盖而非追加
            self.instance_info = pd.DataFrame(raw_records)

        return raw_records

    async def fetch_resource_counts_signed(
        self,
        group_by_key: str = "ResourceType",
        filter: Optional[List[Dict[str, Any]]] = None
    ) -> pd.DataFrame:
        """
        [手写签名老实现] 统计现存资源数量分布（异步）

        与 SDK 版 fetch_resource_counts 的差异：返回 API 原始 PascalCase 列。

        Args:
            group_by_key: 分组维度，'ResourceType' 或 'Region'
            filter: 过滤条件列表（可选，PascalCase 键）

        Returns:
            pd.DataFrame: 资源计数表
        """
        counts_request = VCMGetResourceCountsRequest(
            access_key=self.access_key,
            secret_key=self.secret_key,
            filter=filter,
            group_by_key=group_by_key
        )
        response_json = await asyncio.to_thread(counts_request.do_request)
        if not response_json:
            print("[Error] GetResourceCounts returned empty result.")
            return pd.DataFrame()
        # 响应结构：{"GroupByKey": ..., "ResourceCounts": [...]} 或直接为计数列表
        counts = response_json.get("ResourceCounts", response_json)
        df_data = pd.DataFrame(counts) if not isinstance(counts, dict) else pd.DataFrame([counts])
        return df_data
