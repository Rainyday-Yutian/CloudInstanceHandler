# coding: utf-8
"""
华为云 CES（云监控服务）告警规则模块 — v2 API

重构来源（原 hwyuninsdatahandler.py 单体老文件的 CES 类）：
- get_alarm_rules                 → fetch_alarm_rules（规则累积进 instance_info，保持原始字段，
                                    累积时附加 alarm_region_id 列标记规则来源地域）
- list_alarms_rule_resources      → fetch_alarm_rule_resources（返回单规则关联资源原始记录并注入
                                    alarm_id；不再在该层改名 type_name/id，改名统一放合并层）
- get_alarms_associated_resources → fetch_alarms_associated_resources（规则×资源合并结果存 instance_data）
- 老 get_resources_alarms_old / scan_all_resources_alarms（已弃用变体/未写完桩）不迁移

注意：
- 告警规则用 CES v2；基类 fetch_metric_data 的指标查询用 CES v1，两者并存互不影响
- 老实现的列改名约定移至 fetch_alarms_associated_resources 合并层：
  规则侧 name→alarm_name、type→alarm_app_type；资源侧 name→type_name、value→resource_id
  （resource_id 为四云统一规范列，跨云 join 键）
- 参数级错误（HTTP 400）立即上抛；其余错误（权限/网络等）打印 [Error] 容错返回已收集部分
  （对齐 2.0.1+ 吞异常策略）
"""
import time
from typing import Any, Dict, List

import pandas as pd

from cloudinstancehandler.hwyun.HwyunInstance import HwyunInstance

from huaweicloudsdkcore.auth.credentials import BasicCredentials
from huaweicloudsdkcore.exceptions import exceptions
from huaweicloudsdkces.v2.region.ces_region import CesRegion
import huaweicloudsdkces.v2 as CesV2


class CES(HwyunInstance):
    """
    华为云告警规则（CES v2）；继承 HwyunInstance，同时具备指标查询能力（fetch_metric_data）

    典型用法（对应告警规则扫描类场景）：
        ces = CES(ak, sk)
        for region in region_list:                       # 告警规则按地域管理
            ces.fetch_alarm_rules(region_id=region)      # 规则累积进 instance_info
        ces.fetch_alarms_associated_resources()          # 规则×资源合并 → instance_data
    """

    def __init__(self, access_key, secret_key) -> None:
        super().__init__(access_key, secret_key)

    def _create_client(self, region_id: str):
        credentials = BasicCredentials(self.access_key, self.secret_key)
        return CesV2.CesClient.new_builder() \
            .with_credentials(credentials) \
            .with_region(CesRegion.value_of(region_id)) \
            .build()

    def fetch_alarm_rules(
        self,
        region_id: str,
        limit: int = 100,
        auto_accumulate: bool = True
    ) -> List[Dict[str, Any]]:
        """
        获取指定地域的全部告警规则（ListAlarmRules，offset 分页）

        Args:
            region_id: 地域 ID（告警规则按地域管理，需逐地域调用累积）
            limit: 单页数量（API 上限 100，超出自动收敛）
            auto_accumulate: 是否自动累积到 self.instance_info
                （累积时附加 alarm_region_id 列，标记规则来源地域）

        Returns:
            List[Dict[str, Any]]: 原始告警规则记录列表（alarm_id/name/enabled/namespace 等字段）
        """
        limit = max(1, min(int(limit), 100))
        client = self._create_client(region_id)
        raw_records: List[Dict[str, Any]] = []
        try:
            request = CesV2.ListAlarmRulesRequest()
            request.limit = limit
            response_json = client.list_alarm_rules(request).to_json_object()
            total_count = response_json.get('count', 0)
            raw_records.extend(response_json.get('alarms') or [])
            for offset in range(limit, total_count, limit):
                request.offset = offset
                response_json = client.list_alarm_rules(request).to_json_object()
                raw_records.extend(response_json.get('alarms') or [])
        except exceptions.ClientRequestException as e:
            if e.status_code == 400:
                raise
            print(f"[Error] Failed to list CES alarm rules ({region_id}): Request id: {e.request_id}\n"
                  f"Status code: {e.status_code}, error code: {e.error_code}\n"
                  f"Error message: {e.error_msg}")
        if auto_accumulate and raw_records:
            self._accumulate_instance_info(raw_records, custom_field={"alarm_region_id": region_id})
        return raw_records

    def fetch_alarm_rule_resources(
        self,
        region_id: str,
        alarm_id: str,
        limit: int = 100
    ) -> List[Dict[str, Any]]:
        """
        查询单条告警规则关联的资源列表（ListAlarmRuleResources，offset 分页）

        接口可能返回嵌套列表（按资源维度分组），本层做扁平化处理，并为每条记录注入
        alarm_id 字段。结果不累积进 instance_info（避免与规则记录混 schema），
        汇总合并由 fetch_alarms_associated_resources 完成。

        Args:
            region_id: 规则所在地域
            alarm_id: 告警规则 ID
            limit: 单页数量（API 上限 100，超出自动收敛）

        Returns:
            List[Dict[str, Any]]: 关联资源原始记录列表（name/value/dimension 等字段 + alarm_id）
        """
        limit = max(1, min(int(limit), 100))
        client = self._create_client(region_id)
        raw_data: List[Any] = []
        try:
            request = CesV2.ListAlarmRuleResourcesRequest()
            request.alarm_id = alarm_id
            request.limit = limit
            response_json = client.list_alarm_rule_resources(request).to_json_object()
            total_count = response_json.get('count', 0)
            raw_data.extend(response_json.get('resources') or [])
            for offset in range(limit, total_count, limit):
                request.offset = offset
                response_json = client.list_alarm_rule_resources(request).to_json_object()
                raw_data.extend(response_json.get('resources') or [])
        except exceptions.ClientRequestException as e:
            if e.status_code == 400:
                raise
            print(f"[Error] Failed to list CES alarm rule resources ({region_id}/{alarm_id}): "
                  f"Request id: {e.request_id}\n"
                  f"Status code: {e.status_code}, error code: {e.error_code}\n"
                  f"Error message: {e.error_msg}")
        # 嵌套列表结构（老实现无脑 flatten，平铺结构会报错；此处先判断再展开）
        if raw_data and all(isinstance(item, list) for item in raw_data):
            raw_data = [item for sublist in raw_data for item in sublist]
        for record in raw_data:
            record['alarm_id'] = alarm_id
        return raw_data

    def fetch_alarms_associated_resources(
        self,
        limit: int = 100,
        sleep_time: float = 0
    ) -> pd.DataFrame:
        """
        对 instance_info 中已累积的规则逐条展开关联资源，合并为分析表（存入 self.instance_data）

        遍历 instance_info 的 (alarm_region_id, alarm_id) 组合逐规则调用
        fetch_alarm_rule_resources，资源记录与规则记录按 alarm_id 左连接
        （每行一个"规则-资源"对；无关联资源的规则不出现在结果中，与老实现一致）。
        合并前列改名（沿用老实现约定）：
        - 资源侧：name→type_name、value→resource_id（resource_id 即实例 ID，
          四云统一规范列，可与 RMS 资源清单的 id 列关联）
        - 规则侧：name→alarm_name、type→alarm_app_type

        Args:
            limit: 单规则资源查询的单页数量（上限 100）
            sleep_time: 逐规则请求间隔秒数（规则量大时减轻接口压力，默认 0 不休眠）

        Returns:
            pd.DataFrame: 规则×资源合并表（self.instance_data）
        """
        if self.instance_info.empty:
            print("[Info] instance_info is empty. Please call fetch_alarm_rules first.")
            return pd.DataFrame()
        for column in ('alarm_region_id', 'alarm_id'):
            if column not in self.instance_info.columns:
                raise ValueError(
                    f"instance_info 缺少 {column} 列，请先经 fetch_alarm_rules 累积告警规则"
                )

        df_rules = self.instance_info
        resource_records: List[Dict[str, Any]] = []
        for region_id in df_rules['alarm_region_id'].unique():
            alarm_ids = df_rules[df_rules['alarm_region_id'] == region_id]['alarm_id'].unique()
            for alarm_id in alarm_ids:
                resource_records.extend(
                    self.fetch_alarm_rule_resources(region_id, alarm_id, limit=limit)
                )
                if sleep_time:
                    time.sleep(sleep_time)

        if not resource_records:
            print("[Info] No associated resources found for the alarm rules.")
            self.instance_data = pd.DataFrame()
            return self.instance_data

        df_resources = pd.DataFrame(resource_records)
        df_resources.rename(columns={'name': 'type_name', 'value': 'resource_id'}, inplace=True)
        df_rules_renamed = df_rules.rename(columns={'name': 'alarm_name', 'type': 'alarm_app_type'})
        merged = pd.merge(df_resources, df_rules_renamed, how='left', on='alarm_id')
        # 统一规范列前置（对齐 aliyun/CMS.py 的列序约定；华为云规则无 ALL 绑定形态，无 scope 列）
        unified_cols = ["alarm_id", "resource_id"]
        self.instance_data = merged[unified_cols + [c for c in merged.columns if c not in unified_cols]]
        return self.instance_data
