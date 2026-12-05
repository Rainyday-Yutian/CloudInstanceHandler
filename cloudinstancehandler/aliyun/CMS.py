# coding: utf-8
"""
阿里云云监控 CMS（API 版本 2019-01-01）告警规则模块

重构来源/对标模块：hwyun/CES.py（华为云告警规则，fetch_alarm_rules /
fetch_alarms_associated_resources 同名同契约）、volcengine/VolcObserve.py，
属四云资源清单与告警规则统一契约的一部分。

实现说明：
- 走 Tea 新版 SDK（alibabacloud_cms20190101），不用老 aliyun-python-sdk-cms；
  fetch_alarm_rules 为 async，fetch_alarms_associated_resources 为纯 pandas 本地处理（同步）
- endpoint 为 metrics.{region_id}.aliyuncs.com（CMS 按地域接入）
- 参数级错误（MissingParameter/InvalidParameter）立即上抛；其余错误（权限/网络/限流）
  打印 [Error] 后终止分页循环、返回已收集部分（守卫范式照抄 aliyun/AntiDDoS.py）
"""

import asyncio
import json
from typing import Any, Dict, List, Optional

import pandas as pd

from cloudinstancehandler.aliyun.AliyunInstance import AliyunInstance

# --- 新版 Tea SDK 导入 ---
from alibabacloud_tea_openapi import models as open_api_models
from alibabacloud_cms20190101.client import Client as CmsClient
from alibabacloud_cms20190101 import models as cms_models


class CMS(AliyunInstance):
    """
    阿里云云监控告警规则（CMS 2019-01-01，Tea 新 SDK）

    典型用法（对应告警规则扫描类场景）：
        cms = CMS(ak, sk)
        await cms.fetch_alarm_rules()                # 规则累积进 instance_info（可多次调用累积）
        df = cms.fetch_alarms_associated_resources() # 规则×资源展开 → instance_data

    注意：DescribeMetricRuleList 为账号级视图（请求无 RegionId、规则记录无地域字段），
    与华为云 CES 按地域管理不同，一次调用即可拿全账号规则。
    """

    def __init__(self, access_key: str, secret_key: str) -> None:
        super().__init__(access_key, secret_key)

    def _create_client(self, region_id: str = "cn-hangzhou") -> CmsClient:
        """创建云监控客户端（endpoint 按接入地域拼装）"""
        config = open_api_models.Config(
            access_key_id=self.access_key,
            access_key_secret=self.secret_key,
            endpoint=f"metrics.{region_id}.aliyuncs.com",
        )
        return CmsClient(config)

    @staticmethod
    def _is_param_error(e: Exception) -> bool:
        """参数级错误判定（守卫清单对齐 AntiDDoS.py）"""
        text = str(e)
        return "MissingParameter" in text or "InvalidParameter" in text

    async def fetch_alarm_rules(
        self,
        namespace: Optional[str] = None,
        metric_name: Optional[str] = None,
        rule_name: Optional[str] = None,
        alert_state: Optional[str] = None,
        enable_state: Optional[bool] = None,
        page_size: int = 100,
        region_id: str = "cn-hangzhou",
        sleep_time: float = 0,
        auto_accumulate: bool = True,
    ) -> List[Dict[str, Any]]:
        """
        获取云监控告警规则列表（DescribeMetricRuleList，Page/PageSize 分页，异步）

        分页说明：该 API 分页参数为 Page（从 1 起）+ PageSize，响应外层字段为 Total
        （不是常见的 PageNumber/TotalCount）；循环取满 Total 或空页为止。

        账号级说明：该 API 是账号级视图（请求不带 RegionId、规则记录里也没有地域字段），
        region_id 参数仅决定接入 endpoint（metrics.{region_id}.aliyuncs.com），不影响
        返回规则的归属地域；规则实际作用的地域需由 fetch_alarms_associated_resources
        展开出的 resource_id join 资源清单（Resource.fetch_instance_info）得到。

        Args:
            namespace: 按指标命名空间过滤，如 'acs_ecs_dashboard'（可选）
            metric_name: 按指标名过滤，如 'cpu_total'（可选）
            rule_name: 按规则名过滤（可选）
            alert_state: 按报警状态过滤：'OK' / 'ALARM' / 'INSUFFICIENT_DATA'（可选）
            enable_state: 按启用状态过滤（True/False；也接受 'true'/'false' 字符串）（可选）
            page_size: 每页数量（默认 100）
            region_id: 接入 endpoint 的地域 ID，默认 'cn-hangzhou'
            sleep_time: 分页间隔休眠秒数（默认 0 不休眠）
            auto_accumulate: 是否经 _accumulate_instance_info 累积到 instance_info
                （规则可多次调用累积，如不同 namespace 过滤条件分别拉取）

        Returns:
            List[Dict[str, Any]]: 规则原始记录列表（API PascalCase 字段：RuleId/RuleName/
                Namespace/MetricName/Dimensions/Resources/EnableState/AlertState/
                Escalations/ContactGroups 等）；分页中途出错不清空，返回已收集部分
        """
        if isinstance(enable_state, str):
            low = enable_state.strip().lower()
            if low in ("true", "1"):
                enable_state = True
            elif low in ("false", "0"):
                enable_state = False
            else:
                raise ValueError("enable_state must be True/False or 'true'/'false'")
        elif enable_state is not None and not isinstance(enable_state, bool):
            raise ValueError("enable_state must be True/False or 'true'/'false'")

        client = self._create_client(region_id)
        req = cms_models.DescribeMetricRuleListRequest(
            page=1,
            page_size=max(1, int(page_size)),
            namespace=namespace,
            metric_name=metric_name,
            rule_name=rule_name,
            alert_state=alert_state,
            enable_state=enable_state,
        )

        raw_records: List[Dict[str, Any]] = []
        page = 1
        while True:
            try:
                resp = await client.describe_metric_rule_list_with_options_async(req, self.runtime)
            except Exception as e:
                # 参数级错误立即上抛；其余错误打印后终止循环、返回已收集部分
                if self._is_param_error(e):
                    raise
                print(f"[Error] DescribeMetricRuleList failed (page {page}): {e}")
                break
            body = resp.body
            # Code 经 Tea from_map 反序列化后可能为字符串 '200'（模型注解为 int 但不转型），统一按字符串比较
            if body.success is False or (body.code is not None and str(body.code) != "200"):
                print(f"[Error] DescribeMetricRuleList failed (page {page}): "
                      f"code: {body.code}, message: {body.message}, requestId: {body.request_id}")
                break
            alarms = (body.alarms.alarm if body.alarms else None) or []
            raw_records.extend([item.to_map() for item in alarms])
            if not alarms:
                break
            total = int(body.total or 0)
            if total and len(raw_records) >= total:
                break
            page += 1
            req.page = page
            if sleep_time:
                await asyncio.sleep(sleep_time)

        if auto_accumulate and raw_records:
            self._accumulate_instance_info(raw_records)

        return raw_records

    # ==================== 本地展开（纯 pandas，无 API 调用） ==================== #

    @staticmethod
    def _extract_resource_ids(entries: List[Any]) -> List[Optional[str]]:
        """
        从 Resources/Dimensions 解析出的列表中提取资源 ID

        元素为 dict 时：只有 userId 键的条目视为账号级，跳过；资源 ID 优先取 'instanceId'
        键的值，无该键则取第一个非 userId 的值。元素为字符串时直接作为资源 ID（兼容
        裸 ID 数组写法）。其余类型跳过。
        """
        resource_ids: List[Optional[str]] = []
        for entry in entries:
            if isinstance(entry, dict):
                if set(entry.keys()) == {"userId"}:
                    continue  # 仅账号维度，视为账号级生效范围
                if "instanceId" in entry:
                    resource_ids.append(entry.get("instanceId"))
                else:
                    others = [v for k, v in entry.items() if k != "userId"]
                    if others:
                        resource_ids.append(others[0])
            elif isinstance(entry, str):
                resource_ids.append(entry)
        return resource_ids

    def fetch_alarms_associated_resources(self) -> pd.DataFrame:
        """
        将 instance_info 中的告警规则逐条展开为"规则×资源"明细表（纯 pandas 本地处理，
        无 API 调用，同步方法），结果存入 self.instance_data 并返回

        逐规则解析 Resources 与 Dimensions 两个 JSON 数组字符串字段（优先 Resources，
        为空再用 Dimensions），每资源输出一行。

        输出统一规范列（四云告警契约对齐）：
        - alarm_id: 规则 ID（= RuleId）
        - resource_id: 资源 ID；scope='ALL' 时为 None
        - scope: 'INSTANCE'（展开出具体资源）/ 'ALL'（Resources/Dimensions 均空，
          视为对全部资源生效）/ 'PARSE_ERROR'（JSON 解析失败）
        并保留规则原始字段列（RuleName/Namespace/MetricName/EnableState 等原样带上）。

        待真实数据验证点：Resources/Dimensions 均为空即"对全部资源生效"的语义，
        官方文档未逐字写明，属经验推断，待真实账号数据核实。

        Returns:
            pd.DataFrame: 规则×资源明细表（self.instance_data）；instance_info 为空时
                打印 [Info] 返回空表；instance_info 缺 RuleId 列时抛 ValueError
        """
        if self.instance_info.empty:
            print("[Info] instance_info is empty. Please call fetch_alarm_rules first.")
            return pd.DataFrame()
        if "RuleId" not in self.instance_info.columns:
            raise ValueError(
                "instance_info 缺少 RuleId 列，请先经 fetch_alarm_rules 累积云监控告警规则"
            )

        rows: List[Dict[str, Any]] = []
        for _, rule in self.instance_info.iterrows():
            rule_dict = rule.to_dict()
            rule_id = rule_dict.get("RuleId")

            entries = None          # 解析成功的资源条目列表
            parse_failed = False    # 出现过 JSON 解析失败
            for field in ("Resources", "Dimensions"):
                raw = rule_dict.get(field)
                if raw is None or (isinstance(raw, str) and raw.strip() in ("", "[]")):
                    continue
                if isinstance(raw, (list, tuple)):
                    if not raw:
                        continue  # SDK 已给出空列表结构，等价于空值
                    entries = list(raw)
                    break
                if not isinstance(raw, str):
                    continue  # 其余类型（如 NaN）按空处理
                try:
                    parsed = json.loads(raw)
                except (ValueError, TypeError):
                    parse_failed = True
                    print(f"[Warn] Failed to parse {field} of rule {rule_id}: {raw[:100]}")
                    continue
                if parsed:
                    entries = parsed
                    break

            if entries:
                resource_ids = self._extract_resource_ids(entries)
                if resource_ids:
                    for rid in resource_ids:
                        rows.append({**rule_dict, "alarm_id": rule_id,
                                     "resource_id": rid, "scope": "INSTANCE"})
                else:
                    # 条目全部为 userId-only 账号级，等价于对全部资源生效
                    rows.append({**rule_dict, "alarm_id": rule_id,
                                 "resource_id": None, "scope": "ALL"})
            elif parse_failed:
                rows.append({**rule_dict, "alarm_id": rule_id,
                             "resource_id": None, "scope": "PARSE_ERROR"})
            else:
                # Resources/Dimensions 均空 → 视为对全部资源生效（语义待真实数据验证）
                rows.append({**rule_dict, "alarm_id": rule_id,
                             "resource_id": None, "scope": "ALL"})

        result = pd.DataFrame(rows)
        if not result.empty:
            unified_cols = ["alarm_id", "resource_id", "scope"]
            result = result[unified_cols + [c for c in result.columns if c not in unified_cols]]
        self.instance_data = result
        return result
