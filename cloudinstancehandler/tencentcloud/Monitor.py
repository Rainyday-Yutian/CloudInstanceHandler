# coding: utf-8
"""
腾讯云云监控（monitor，版本 2018-07-24）告警策略模块

对标模块：hwyun/CES.py（告警策略列表 + 规则×资源合并分析表），属四云告警规则统一契约的一部分；
fetch_alarms_associated_resources 输出规范列 alarm_id / resource_id / scope。

说明：
- 中心化服务：endpoint 为 monitor.tencentcloudapi.com，公共参数 Region 不需要，
  客户端 region 传空字符串（写法同 CAM.py）
- 策略为账号级，一次拉全（策略记录的 Region 字段是策略覆盖的地域数组），与华为云逐地域管理不同
- fetch_alarm_rules 为异步（官方伴生包 monitor_client_async，同 CAM.py 的 cam_client_async 机制）；
  fetch_alarms_associated_resources 为同步方法（逐策略 N+1 同步循环，对齐 hwyun/CES.py 同名方法）
- 错误处理：参数级错误（e.code 以 MissingParameter / InvalidParameter 开头）立即上抛；
  其余错误打印 [Error] 后终止该分页循环，返回已收集部分（对齐 hwyun/CES.py 吞异常策略）

参考：https://cloud.tencent.com/document/product/248/50397
"""

import json
import time
import asyncio
from typing import Any, Dict, List, Optional

import pandas as pd

from cloudinstancehandler.tencentcloud.TencentCloudInstance import TencentCloudInstance

from tencentcloud.common import credential
from tencentcloud.common.profile.client_profile import ClientProfile
from tencentcloud.common.profile.http_profile import HttpProfile
from tencentcloud.common.exception.tencent_cloud_sdk_exception import TencentCloudSDKException
from tencentcloud.monitor.v20180724 import monitor_client, monitor_client_async, models


# 策略 Namespace → 绑定对象 Dimensions 中实例 ID 的维度键映射。
# 只收录已确认项（宁缺毋滥）；映射缺失时回退"取 Dimensions dict 第一个非空值"
NAMESPACE_DIMENSION_KEY = {
    "QCE.CVM": "unInstanceId",
    "QCE.CVMDEV": "unInstanceId",
}


class Monitor(TencentCloudInstance):
    """
    腾讯云监控告警策略（monitor v20180724）

    典型用法（对应告警策略扫描类场景）：
        monitor = Monitor(ak, sk)
        await monitor.fetch_alarm_rules()                  # 策略累积进 instance_info（账号级一次拉全）
        monitor.fetch_alarms_associated_resources()        # 策略×绑定对象展开 → instance_data
    """

    def __init__(self, access_key: str, secret_key: str) -> None:
        super().__init__(access_key=access_key, secret_key=secret_key)

    def _create_client(self, use_async: bool = True):
        cred = credential.Credential(self.access_key, self.secret_key)
        httpProfile = HttpProfile()
        httpProfile.endpoint = "monitor.tencentcloudapi.com"

        clientProfile = ClientProfile()
        clientProfile.httpProfile = httpProfile
        # 中心化服务，region 传空字符串（同 CAM.py）
        client_cls = monitor_client_async.MonitorClient if use_async else monitor_client.MonitorClient
        return client_cls(cred, "", clientProfile)

    @staticmethod
    def _is_param_error(e: TencentCloudSDKException) -> bool:
        """参数级错误判定：e.code 以 MissingParameter / InvalidParameter 开头立即上抛"""
        code = getattr(e, "code", "") or ""
        return code.startswith("MissingParameter") or code.startswith("InvalidParameter")

    @staticmethod
    def _flag(value: Any) -> bool:
        """
        字段真值判定（NaN 安全）：instance_info 中缺失的 int 字段经 pandas 会转为 NaN
        而 NaN 为真值，直接 if 判断会误分类，此处统一把 None / NaN / 0 / 空容器判为假
        """
        if value is None or (not isinstance(value, str) and value != value):
            return False
        return bool(value)

    async def fetch_alarm_rules(
        self,
        namespaces: Optional[List[str]] = None,
        monitor_types: Optional[List[str]] = None,
        enable: Optional[Any] = None,
        page_size: int = 100,
        sleep_time: float = 0,
        auto_accumulate: bool = True
    ) -> List[Dict[str, Any]]:
        """
        获取账号下全部告警策略（DescribeAlarmPolicies，PageNumber 从 1 分页到 TotalCount）

        策略为账号级一次拉全：记录的 Region 字段是策略覆盖的地域数组，
        与华为云 CES 逐地域调用不同，无需循环地域。

        Args:
            namespaces: Namespace 过滤列表（如 ['QCE.CVM']），None/空 不过滤
            monitor_types: 监控类型过滤列表（如 ['MT_QCE']），None/空 不过滤
            enable: 启停过滤：1 启用 / 0 停用 / [0, 1] 全部（SDK 要求列表，单个 int 自动包装）
            page_size: 每页数量（API 取值 1~100，超出自动收敛）
            sleep_time: 分页间隔休眠秒数（默认 0 不休眠）
            auto_accumulate: 是否自动累积到 self.instance_info（追加累积，同 hwyun/CES.py）

        Returns:
            List[Dict[str, Any]]: 告警策略原始记录列表（PascalCase 字段：PolicyId / PolicyName /
                Namespace / MonitorType / Enable / Region（数组）/ UseSum / IsBindAll /
                InstanceGroupId / InstanceGroupName / TagInstances / UpdateTime 等）
        """
        page_size = max(1, min(int(page_size), 100))
        client = self._create_client(use_async=True)

        raw_records: List[Dict[str, Any]] = []
        page_number = 1
        total_count: Optional[int] = None

        while True:
            req = models.DescribeAlarmPoliciesRequest()
            req.Module = "monitor"  # 固定值，必传
            req.PageNumber = page_number
            req.PageSize = page_size
            if namespaces:
                req.Namespaces = [namespaces] if isinstance(namespaces, str) else list(namespaces)
            if monitor_types:
                req.MonitorTypes = ([monitor_types] if isinstance(monitor_types, str)
                                    else list(monitor_types))
            if enable is not None:
                req.Enable = enable if isinstance(enable, (list, tuple)) else [enable]

            try:
                resp = await client.DescribeAlarmPolicies(req)
                resp_dict = json.loads(resp.to_json_string())
            except TencentCloudSDKException as e:
                if self._is_param_error(e):
                    raise
                print(f"[Error] DescribeAlarmPolicies failed (page {page_number}): "
                      f"code: {e.code}, message: {e.message}, requestId: {e.requestId}")
                break

            policies = resp_dict.get("Policies") or []
            raw_records.extend(policies)
            if total_count is None:
                total_count = resp_dict.get("TotalCount") or 0
            if not policies or len(raw_records) >= total_count:
                break
            page_number += 1
            if sleep_time > 0:
                await asyncio.sleep(sleep_time)

        if auto_accumulate and raw_records:
            self._accumulate_instance_info(raw_records)
        return raw_records

    def fetch_alarms_associated_resources(
        self,
        limit: int = 100,
        sleep_time: float = 0
    ) -> pd.DataFrame:
        """
        对 instance_info 中已累积的策略逐条展开绑定对象，合并为分析表（存入 self.instance_data）

        同步方法（N+1 同步循环，对齐 hwyun/CES.py 同名方法）。逐策略按绑定形态分流，
        输出规范列 alarm_id / resource_id / scope，并带上策略原始字段列（PolicyName /
        Namespace / Enable / IsBindAll 等）：
        - IsBindAll 为真 → 一行 scope='ALL'、resource_id=None。绑定全部对象的策略无法枚举
          实例，该 Namespace + Region 下的资源全视为已覆盖
        - TagInstances 非空 → 每个标签条目一行 scope='TAG'、resource_id=None，附 tag_key /
          tag_value 列。标签绑定需反查标签服务展开，本方法不做，由调用方按 tag_key /
          tag_value 自行反查
        - InstanceGroupId 非空 → 一行 scope='GROUP'、resource_id=None，附 instance_group_id 列
        - 其余（直接绑实例）→ DescribeBindingPolicyObjectList 逐绑定对象一行
          scope='INSTANCE'、resource_id=<实例ID>、region=条目 Region；Dimensions 为 JSON 字符串，
          实例 ID 优先查 NAMESPACE_DIMENSION_KEY 映射，缺失时回退取 dict 第一个非空值；
          解析失败 → 打印 [Warn] 并输出 scope='PARSE_ERROR' 行

        Args:
            limit: 单策略绑定对象查询的每页数量（API 取值 1~100，超出自动收敛）
            sleep_time: 策略间休眠秒数（策略量大时减轻接口压力，默认 0 不休眠）

        Returns:
            pd.DataFrame: 策略×绑定对象合并表（self.instance_data）
        """
        if self.instance_info.empty:
            print("[Info] instance_info is empty. Please call fetch_alarm_rules first.")
            return pd.DataFrame()
        if "PolicyId" not in self.instance_info.columns:
            raise ValueError("instance_info 缺少 PolicyId 列，请先经 fetch_alarm_rules 累积告警策略")

        limit = max(1, min(int(limit), 100))
        client = self._create_client(use_async=False)

        rows: List[Dict[str, Any]] = []
        for policy in self.instance_info.to_dict(orient="records"):
            if not self._flag(policy.get("PolicyId")):
                print(f"[Warn] 跳过缺少 PolicyId 的策略记录: {policy.get('PolicyName')!r}")
                continue
            rows.extend(self._expand_policy_objects(client, policy, limit))
            if sleep_time > 0:
                time.sleep(sleep_time)

        if not rows:
            print("[Info] No associated resources found for the alarm policies.")
            self.instance_data = pd.DataFrame()
            return self.instance_data

        result = pd.DataFrame(rows)
        # 统一规范列前置（对齐 aliyun/CMS.py 的列序约定）
        unified_cols = ["alarm_id", "resource_id", "scope"]
        result = result[unified_cols + [c for c in result.columns if c not in unified_cols]]
        self.instance_data = result
        return self.instance_data

    def _expand_policy_objects(
        self,
        client,
        policy: Dict[str, Any],
        limit: int
    ) -> List[Dict[str, Any]]:
        """单策略绑定对象展开（分流规则见 fetch_alarms_associated_resources docstring）"""
        alarm_id = policy.get("PolicyId")

        def base_row(scope: str, **extra) -> Dict[str, Any]:
            row = dict(policy)
            row.update({"alarm_id": alarm_id, "resource_id": None, "scope": scope, "region": None})
            row.update(extra)
            return row

        # 形态一：绑定全部对象，无法枚举实例
        if self._flag(policy.get("IsBindAll")):
            return [base_row("ALL")]

        # 形态二：标签绑定（标签 → 实例的展开交由调用方反查）
        tag_instances = policy.get("TagInstances")
        if isinstance(tag_instances, (list, tuple)) and tag_instances:
            return [
                base_row("TAG",
                         tag_key=(tag or {}).get("Key"),
                         tag_value=(tag or {}).get("Value"))
                for tag in tag_instances
            ]

        # 形态三：实例分组绑定
        if self._flag(policy.get("InstanceGroupId")):
            return [base_row("GROUP", instance_group_id=policy.get("InstanceGroupId"))]

        # 形态四：直接绑定实例，DescribeBindingPolicyObjectList（Offset/Limit 分页到 Total）
        rows: List[Dict[str, Any]] = []
        offset = 0
        total: Optional[int] = None
        while True:
            req = models.DescribeBindingPolicyObjectListRequest()
            req.Module = "monitor"  # 固定值，必传
            req.PolicyId = str(alarm_id)
            req.Offset = offset
            req.Limit = limit
            try:
                resp = client.DescribeBindingPolicyObjectList(req)
                resp_dict = json.loads(resp.to_json_string())
            except TencentCloudSDKException as e:
                if self._is_param_error(e):
                    raise
                print(f"[Error] DescribeBindingPolicyObjectList failed "
                      f"(policy {alarm_id}, offset {offset}): "
                      f"code: {e.code}, message: {e.message}, requestId: {e.requestId}")
                break

            objects = resp_dict.get("List") or []
            if total is None:
                total = resp_dict.get("Total") or 0
            rows.extend(self._parse_binding_object(policy, obj) for obj in objects)
            if not objects or offset + limit >= total:
                break
            offset += limit
        return rows

    def _parse_binding_object(self, policy: Dict[str, Any], obj: Dict[str, Any]) -> Dict[str, Any]:
        """单个绑定对象 → 规范行（Dimensions JSON 字符串解析出实例 ID，失败标 PARSE_ERROR）"""
        alarm_id = policy.get("PolicyId")
        region = obj.get("Region")

        def error_row(reason: str) -> Dict[str, Any]:
            print(f"[Warn] 告警策略 {alarm_id} 绑定对象 Dimensions 解析失败: "
                  f"{obj.get('Dimensions')!r} ({reason})")
            return {**dict(policy), "alarm_id": alarm_id, "resource_id": None,
                    "scope": "PARSE_ERROR", "region": region}

        dimensions = obj.get("Dimensions")
        try:
            dim_dict = json.loads(dimensions) if dimensions else None
            if not isinstance(dim_dict, dict) or not dim_dict:
                raise ValueError("Dimensions 为空或不是 JSON 对象")
        except (TypeError, ValueError) as e:
            return error_row(str(e))

        mapped_key = NAMESPACE_DIMENSION_KEY.get(policy.get("Namespace"))
        resource_id = dim_dict.get(mapped_key) if mapped_key else None
        if not resource_id:
            # 映射缺失或未命中时，回退取维度 dict 的第一个非空值
            resource_id = next((v for v in dim_dict.values() if v not in (None, "", [])), None)
        if not resource_id:
            return error_row("维度中未找到非空实例 ID")

        return {**dict(policy), "alarm_id": alarm_id, "resource_id": resource_id,
                "scope": "INSTANCE", "region": region}
