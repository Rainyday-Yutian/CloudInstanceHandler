import json,time

from cloudinstancehandler.common.funcs import *
from cloudinstancehandler.common.BasicDataFrame import *
from cloudinstancehandler.common.deprecated import deprecated_alias, remap_legacy_kwargs

from huaweicloudsdkcore.exceptions import exceptions
from huaweicloudsdkcore.auth.credentials import BasicCredentials
from huaweicloudsdkces.v1.region.ces_region import CesRegion
import huaweicloudsdkces.v1 as CesV1

class HwyunInstance(BasicDataFrame):
    def __init__(self,access_key,secret_key)-> None:
        super().__init__()
        self.instance_type = self.__class__.__name__
        self.credentials = BasicCredentials(access_key, secret_key)
        self.access_key = access_key
        self.secret_key = secret_key
        self.namespace:str = None
        self.dimension_name:str = "id"
        self.csp_name = "HuaweiCloud"

    def fetch_metric_data(
        self,
        instance_ids: list,
        metric_name: str,
        time_range: dict,
        period: str = "300",
        region_id: str = None,
        dimensions_df: pd.DataFrame = None,
        page_size: int = 500,
        field_name: str = "max",
        statistics_approach: list = None,
        group_by = None,
        rename_field_name: str = None,
        sleep_time: float = 0.5,
        native_filter: str = None,
    ) -> pd.DataFrame:
        """
        获取华为云监控指标数据（BatchListMetricData），并可选进行二次聚合统计。
        多云统一的主指标查询方法（四云同名同签名；火山云为 async）。

        Args:
            instance_ids: 实例ID列表（与 dimensions_df 二选一）
            metric_name: 指标名称（参考华为云官方文档）
            time_range: 时间范围字典（使用 get_time_range 生成）
            period: 统计周期（秒字符串），默认300（5分钟），华为云支持60/300/900等
            region_id: 地域ID（华为云 CES 必填，无默认值）
            dimensions_df: 自定义维度数据表（DataFrame，每行一个维度组合，列名=维度名），
                多维度铆钉实例场景使用；缺省时按 instance_ids + self.dimension_name 构造单维度
            page_size: 单次批量请求携带的指标数量（华为云上限500，超出自动分块请求），默认500
            field_name: 原始数据中用于二次统计的数值列名（默认"max"）
                - 若该列不存在，会自动从 ['max', 'min', 'average', 'sum', 'variance'] 中匹配第一个存在的列
                - 若为None或空字符串，跳过二次统计，返回原始数据
            statistics_approach: 二次统计方法列表。统一契约（四云一致）：
                - None（默认）或 []（空列表）→ 不做统计，返回原始数据（fetch 名实相符）
                - 支持方法: ['last', 'max', 'min', 'avg', 'max_95', 'sum'] 或 ['all']
                    （合法集合唯一权威在 BasicDataFrame.statistic_metric_data，非法值抛 ValueError）
            group_by: 分组字段（如 'id'、'timestamp' 等）
                - 仅在 statistics_approach 非空时生效
                - 缺省 → 按维度列（self.dimension_name）分组
                - 'auto' → 除统计列/时间戳列外全列推断（原华为云基类的默认行为，现为显式取值）
            rename_field_name: 重命名统计结果列的名称（可选）
                - 若为 None，使用 metric_name 作为默认值
            sleep_time: 批次间休眠时间（秒），用于避免 API 限流（默认0.5，华为云限流实况）
            native_filter: 华为云 API 原生统计方式（max/min/average/sum/variance），默认 None → "max"
                - average：聚合周期内指标数据的平均值
                - max：聚合周期内指标数据的最大值
                - min：聚合周期内指标数据的最小值
                - sum：聚合周期内指标数据的求和值
                - variance：聚合周期内指标数据的方差

        Returns:
            pd.DataFrame:
                - 若 statistics_approach 为 []/None → 返回原始监控点（包含 timestamp, id, max/min 等列）
                - 若执行统计 → 返回聚合后结果，列包含 group_by 字段 + 统计结果列

        华为云官方文档：https://support.huaweicloud.com/usermanual-ces/zh-cn_topic_0202622212.html

        注意：
        native_filter 参数是华为云 API 定义的，用于指定原始数据的聚合方式
        statistics_approach 是本框架定义的，用于对 API 返回的数据进行二次统计
        """
        # 合法性检查
        if not region_id:
            raise ValueError("region_id is required for HuaweiCloud CES (无默认地域).")
        allowed_filters = ['max', 'min', 'average', 'sum', 'variance']
        native_filter = native_filter or "max"
        if native_filter not in allowed_filters:
            raise ValueError(f"Invalid native_filter value '{native_filter}'. Allowed values are: {', '.join(allowed_filters)}")

        if rename_field_name is None:
            rename_field_name = metric_name

        # 构造维度数据：优先 dimensions_df（多维度），否则按 instance_ids 单维度
        if dimensions_df is not None and not dimensions_df.empty:
            metrics = [
                {
                    "namespace": self.namespace,
                    "metric_name": metric_name,
                    "dimensions": [
                        {"name": str(name), "value": str(value)}
                        for name, value in record.items()
                    ],
                }
                for record in dimensions_df.to_dict(orient='records')
            ]
        elif instance_ids is not None:
            metrics = [
                {
                    "namespace": self.namespace,
                    "metric_name": metric_name,
                    "dimensions": [
                        {
                            "name": self.dimension_name,
                            "value": instance_id
                        }
                    ],
                } for instance_id in instance_ids
            ]
        else:
            raise ValueError("Either dimensions_df or instance_ids must be provided.")

        credentials = BasicCredentials(self.access_key, self.secret_key)
        client = CesV1.CesClient.new_builder() \
            .with_credentials(credentials) \
            .with_region(CesRegion.value_of(region_id)) \
            .build()

        # 华为云单次请求限制：指标数量 ≤ 500，且 指标数量 * (to - from) / 监控周期 ≤ 3000
        # (to - from) ≤ 3000 * 监控周期 / 指标数量
        # 超出 500 个指标时按 page_size 自动分块请求（老实现直接 raise，现改为分块）
        page_size = max(1, min(int(page_size), 500))

        # 使用原生数据结构收集所有原始数据点
        raw_data_points: List[Dict[str, Any]] = []

        for chunk_start in range(0, len(metrics), page_size):
            chunk_metrics = metrics[chunk_start:chunk_start + page_size]
            max_query = int(3000 * int(period) / len(chunk_metrics))
            current_start_timestamp = time_range['start_timestamp']
            current_query_times = 1

            while current_start_timestamp < time_range['end_timestamp']:
                if current_query_times % 5 == 0:
                    print(f"Wait {sleep_time} seconds ...")
                    time.sleep(sleep_time)

                current_end_timestamp = min(current_start_timestamp + max_query, time_range['end_timestamp'])

                try:
                    request = CesV1.BatchListMetricDataRequest()
                    request.body = CesV1.BatchListMetricDataRequestBody(
                        metrics=chunk_metrics,
                        period=period,
                        _from=current_start_timestamp * 1000,
                        to=current_end_timestamp * 1000,
                        filter=native_filter
                    )
                    response = client.batch_list_metric_data(request)
                    response_json = response.to_json_object()
                    # pprint(response_json)

                    # 遍历每个指标的数据点
                    for metric_data in response_json.get("metrics", []):
                        # 提取维度信息
                        dimensions_dict = {}
                        for dimension in metric_data.get('dimensions', []):
                            dimensions_dict[dimension.get("name")] = dimension.get("value")

                        # 提取数据点并补充维度信息
                        for datapoint in metric_data.get("datapoints", []):
                            data_point_with_dims = datapoint.copy()
                            data_point_with_dims.update(dimensions_dict)
                            raw_data_points.append(data_point_with_dims)

                except exceptions.ClientRequestException as e:
                    print(f"[Error] Request id: {e.request_id}\n"
                          f"Status code: {e.status_code}, error code: {e.error_code}\n"
                          f"Error message: {e.error_msg}")
                    # 时间窗推进后再 continue，避免原实现中出错窗口被跳过后 start 不更新的问题
                    current_start_timestamp = current_end_timestamp
                    current_query_times += 1
                    continue

                current_start_timestamp = current_end_timestamp
                current_query_times += 1

        # 一次性转换为 DataFrame
        if raw_data_points:
            df_data = pd.DataFrame(raw_data_points)
            self.metric_data = df_data
        else:
            print("[Info] No data found for the specified instances and metric.")
            return pd.DataFrame()

        # 根据 statistics_approach 决定是否进行二次统计（None/[] → 返回原始数据）
        if statistics_approach and field_name and not df_data.empty:
            # 自动匹配字段名
            Allowed_Field_Name = ['max', 'min', 'average', 'sum', 'variance']
            df_data_columns_set = set(df_data.columns)

            if field_name not in df_data_columns_set:
                for stat in Allowed_Field_Name:
                    if stat in df_data_columns_set:
                        field_name = stat
                        break

            # 确保按时间排序（用于 last 统计）
            if 'timestamp' in df_data.columns:
                df_data.sort_values(by='timestamp', inplace=True)

            # 缺省按维度列分组；'auto' 全列推断由 statistic_metric_data 实现
            if group_by is None:
                group_by = self.dimension_name

            # 调用统一的统计方法
            df_data = self.statistic_metric_data(
                field_name=field_name,
                df_data=df_data,
                statistics_approach=statistics_approach,
                group_by=group_by,
                rename_field_name=rename_field_name
            )
        return df_data

    # ==================== 已废弃的兼容别名 ==================== #
    # 老方法名 + 老参数名（TimeDict / instance_list / filter / Dimensions）通过以下别名
    # 仍可正常工作，但会触发 DeprecationWarning。别名桩内联完成老参数名映射，
    # 并保留老签名的默认行为，请迁移至 fetch_metric_data 及新参数名，别名将在未来版本中移除。

    @deprecated_alias("fetch_metric_data")
    def get_metric_data(self, *args, **kwargs):  # noqa: N802
        """[已废弃别名] 请改用 fetch_metric_data（此处保留老签名默认行为：group_by 全列自动推断）"""
        if "Dimensions" in kwargs:
            # 老 list 型自定义维度（[[{"name":..,"value":..}, ..], ..]）→ 新 dimensions_df（DataFrame）
            if "dimensions_df" in kwargs:
                raise ValueError("参数 Dimensions 与 dimensions_df 不能同时传入（Dimensions 是已废弃的老参数名）")
            kwargs["dimensions_df"] = pd.DataFrame([
                {dim["name"]: dim["value"] for dim in dim_list}
                for dim_list in kwargs.pop("Dimensions")
            ])
        kwargs = remap_legacy_kwargs(
            kwargs,
            {"TimeDict": "time_range", "instance_list": "instance_ids", "filter": "native_filter"},
            defaults={"group_by": "auto"},  # 老签名缺省为全列自动推断分组
        )
        return self.fetch_metric_data(*args, **kwargs)

    @deprecated_alias("get_metric_data")
    def getMetricData(self, *args, **kwargs):  # noqa: N802
        """[已废弃别名] 请改用 fetch_metric_data"""
        return self.get_metric_data(*args, **kwargs)
