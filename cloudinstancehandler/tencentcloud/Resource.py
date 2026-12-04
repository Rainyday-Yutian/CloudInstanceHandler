# coding: utf-8
"""
腾讯云资源中心（cloudrc，版本 2024-06-06）：账号级跨产品资源清单

对标模块：volcengine/Resource.py（火山云 ResourceCenter），属四云资源清单统一契约的一部分；
fetch_resource_counts 输出列 count / group_name 对齐 volcengine/Resource.py 与 aliyun/Resource.py。

说明：
- 中心化服务：endpoint 为 cloudrc.tencentcloudapi.com，公共参数 Region 不需要，
  客户端 region 传空字符串（写法同 CAM.py）
- 异步实现：使用官方伴生包 cloudrc_client_async（与 CAM.py 的 cam_client_async 同款机制）
- cloudrc 为准实时采集：新建资源可能短暂不可见；覆盖的产品范围以官方文档为准
- fetch_resource_counts 无服务端计数 API，为客户端聚合（基于 instance_info 快照 groupby 计数）

参考：https://cloud.tencent.com/document/product/1753
"""

import json
import asyncio
from typing import Any, Dict, List, Optional

import pandas as pd

from cloudinstancehandler.tencentcloud.TencentCloudInstance import TencentCloudInstance

from tencentcloud.common import credential
from tencentcloud.common.profile.client_profile import ClientProfile
from tencentcloud.common.profile.http_profile import HttpProfile
from tencentcloud.common.exception.tencent_cloud_sdk_exception import TencentCloudSDKException
from tencentcloud.cloudrc.v20240606 import cloudrc_client_async as cloudrc_client, models


class Resource(TencentCloudInstance):
    """
    腾讯云资源中心（账号级资源清单）

    典型用法：
        resource = Resource(ak, sk)
        records = await resource.fetch_instance_info()        # 全量快照 → instance_info
        counts = await resource.fetch_resource_counts("ResourceType")  # 客户端聚合计数
    """

    # snake_case 键 → SDK ExtendedFilter 模型的 PascalCase 属性名（PascalCase 键原样透传）
    _FILTER_KEY_MAP = {"key": "Key", "match_type": "MatchType", "values": "Values"}

    def __init__(self, access_key: str, secret_key: str) -> None:
        super().__init__(access_key=access_key, secret_key=secret_key)

    def _create_client(self) -> cloudrc_client.CloudrcClient:
        cred = credential.Credential(self.access_key, self.secret_key)
        httpProfile = HttpProfile()
        httpProfile.endpoint = "cloudrc.tencentcloudapi.com"

        clientProfile = ClientProfile()
        clientProfile.httpProfile = httpProfile
        # 中心化服务，异步客户端 region 传空字符串（同 CAM.py）
        client = cloudrc_client.CloudrcClient(cred, "", clientProfile)
        return client

    @classmethod
    def _build_sdk_filter(cls, filter_items: Optional[List[Any]]) -> Optional[List[models.ExtendedFilter]]:
        """
        filter 参数 → SDK ExtendedFilter 模型列表

        条目为 dict（键兼容 PascalCase 的 Key/Values/MatchType 与 snake_case 的
        key/values/match_type 两种写法）或已构造好的 ExtendedFilter 实例（原样透传）。
        """
        if not filter_items:
            return None
        converted: List[models.ExtendedFilter] = []
        for item in filter_items:
            if isinstance(item, models.ExtendedFilter):
                converted.append(item)
                continue
            if not isinstance(item, dict):
                raise ValueError(f"filter 条目必须为 dict 或 ExtendedFilter 实例: {item!r}")
            f = models.ExtendedFilter()
            for k, v in item.items():
                setattr(f, cls._FILTER_KEY_MAP.get(k, k), v)
            converted.append(f)
        return converted

    async def fetch_instance_info(
        self,
        page_size: int = 100,
        filter: Optional[List[Dict[str, Any]]] = None,
        sort_by: Optional[str] = None,
        sort_order: Optional[str] = None,
        sleep_time: float = 2,
        max_pages: Optional[int] = None,
        auto_accumulate: bool = True
    ) -> List[Dict[str, Any]]:
        """
        搜索账号下全部云资源（SearchResources，NextToken 分页）

        快照语义：auto_accumulate 时 self.instance_info 整体覆盖（非追加），与
        volcengine/Resource.py 一致；无新数据时保留原有快照。

        Args:
            page_size: 每页返回数量（SearchResources 上限 100，默认 100）
            filter: 过滤条件列表，条目为 dict 或 ExtendedFilter 实例（见 _build_sdk_filter）。
                Key 合法值：ResourceType / ResourceId / ResourceAlias / PayMode / RegionCode /
                ZoneCode / PublicIpAddress / PrivateIpAddress / VpcId / SubnetId / Tag；
                MatchType 合法值：Equals / NotEquals / Contains / NotContains / Exists / NotExists
                （仅列出参考，不做本地硬校验，非法值由服务端报错）
            sort_by: 排序字段（SDK 枚举：CreateTime / ExpireTime / IpAddress）
            sort_order: 排序顺序（SDK 枚举：Asc / Desc，默认 Asc）
            sleep_time: 分页间隔休眠秒数（避免接口限流，默认 2 秒）
            max_pages: 最多拉取页数（None → 拉全量；冒烟测试/抽样场景使用）
            auto_accumulate: 是否自动以全量快照覆盖 instance_info

        Returns:
            List[Dict[str, Any]]: 资源记录列表（PascalCase 字段：ResourceId / ResourceAlias /
                ResourceType（形如 qcs::vpc::vpc）/ RegionCode / ZoneCode / PayMode / CreateTime /
                ExpireTime / PrivateIpAddress / PublicIpAddress / Tags）

        注意：cloudrc 为准实时采集，新建资源可能短暂不可见；覆盖产品范围以官方文档为准。
        """
        page_size = max(1, min(int(page_size), 100))
        client = self._create_client()
        raw_records: List[Dict[str, Any]] = []
        next_token: Optional[str] = None
        pages_fetched = 0

        while True:
            req = models.SearchResourcesRequest()
            req.MaxResults = page_size
            sdk_filters = self._build_sdk_filter(filter)
            if sdk_filters is not None:
                req.Filters = sdk_filters
            if sort_by:
                req.SortBy = sort_by
            if sort_order:
                req.SortOrder = sort_order
            if next_token:
                req.NextToken = next_token

            try:
                resp = await client.SearchResources(req)
                resp_dict = json.loads(resp.to_json_string())
            except TencentCloudSDKException as e:
                if self._is_param_error(e):
                    raise
                print(f"[Error] SearchResources failed (page {pages_fetched + 1}): "
                      f"code: {e.code}, message: {e.message}, requestId: {e.requestId}")
                break

            raw_records.extend(resp_dict.get("Resources") or [])
            pages_fetched += 1
            next_token = resp_dict.get("NextToken")
            if not next_token:
                break
            if max_pages is not None and pages_fetched >= max_pages:
                break
            await asyncio.sleep(sleep_time)

        if auto_accumulate and raw_records:
            # 全量快照语义：整体覆盖而非追加（对齐 volcengine/Resource.py）
            self.instance_info = pd.DataFrame(raw_records)

        return raw_records

    async def fetch_resource_counts(
        self,
        group_by_key: str = "ResourceType"
    ) -> pd.DataFrame:
        """
        统计现存资源数量分布（客户端聚合）

        cloudrc 无服务端计数 API：instance_info 为空时先 await fetch_instance_info() 拉全量
        快照，再按 ResourceType 或 RegionCode 列 groupby 计数。

        Args:
            group_by_key: 分组维度，'ResourceType' 或 'Region'（'Region' 聚合 RegionCode 列）

        Returns:
            pd.DataFrame: 资源计数表，统一列 count / group_name（对齐火山/阿里输出列）
        """
        if group_by_key not in ("ResourceType", "Region"):
            raise ValueError("group_by_key must be one of ['ResourceType','Region']")

        if self.instance_info.empty:
            await self.fetch_instance_info()

        if self.instance_info.empty:
            return pd.DataFrame(columns=["count", "group_name"])

        column = "ResourceType" if group_by_key == "ResourceType" else "RegionCode"
        if column not in self.instance_info.columns:
            raise ValueError(f"instance_info 缺少 {column} 列，无法按 {group_by_key} 聚合")

        counts = (
            self.instance_info.groupby(column, dropna=False)
            .size()
            .reset_index(name="count")
            .rename(columns={column: "group_name"})
            [["count", "group_name"]]
            .sort_values("count", ascending=False, ignore_index=True)
        )
        return counts

    @staticmethod
    def _is_param_error(e: TencentCloudSDKException) -> bool:
        """参数级错误判定：e.code 以 MissingParameter / InvalidParameter 开头立即上抛"""
        code = getattr(e, "code", "") or ""
        return code.startswith("MissingParameter") or code.startswith("InvalidParameter")
