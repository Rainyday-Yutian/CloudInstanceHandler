# 变更日志
## [2.0.2] - 2026-11-29

### Fixed

- AntiDDoS：`fetch_eip_location_batch_async` docstring 参数名笔误（`ips` → 实际参数 `ip_addresses`，易误导调用方传错参）
- AntiDDoS：吞异常策略与 2.0.1 对齐——单查与批量路径中参数级错误（`MissingParameter`/`InvalidParameter`）立即上抛，不再静默返回 None/空结果（权限、网络类错误仍保持容错）

### Notes

- 排查记录：下游反馈 `fetch_eip_location_batch_async` 对账号内真实 IP"拿不到数据"，经真实 API 验证 CID 侧解析与返回均正常（`DescribeIpLocationService` 正确返回实例信息）。此类"静默空结果"最常见原因为**调用方所用凭证缺少 `DescribeIpLocationService` 授权**（异常被容错逻辑吞掉后表现为空），请调用方检查所用 RAM 子用户权限及运行环境中的 CID 版本（≥2.0.2 时参数错误会显式抛出）

## [2.0.1] - 2026-11-29

### Fixed

- 阿里云 CBWP（共享带宽包）功能整体不可用：`DescribeCommonBandwidthPackages` 两处请求构造漏传 `region_id`（Tea SDK 不会从 client config 注入 API 参数，必须显式设置），API 返回 `MissingParameter` 且被异常容忍逻辑吞掉，下游表现为"恒为空/假 404"。**历史遗留缺陷（1.1.0 即存在），非 2.0.0 接口统一化引入**，由下游调用方（intetool-backend）真实冒烟发现
- 阿里云 NGW（NAT 网关）同款缺陷一并修复：`DescribeNatGateways` 两处请求构造补 `region_id`；全量排查确认阿里侧其余 Request 构造均已显式传参（AntiDDoS/RAM 为中心化 API，模型无 region 字段，不涉及）
- 吞异常策略调整：CBWP/NGW 拉取路径中参数级错误（`MissingParameter`/`InvalidParameter`）不再被静默容忍，立即上抛调用方（资源不存在/网络/授权类错误仍保持容错返回空）；单查路径日志级别 `[Warn]`→`[Error]`

## [2.0.0] - 2026-11-29

> 本大版本包含接口统一化中**无兼容层的破坏性变更**（子类层 `fetch_instance_info` 系列与 `get_eip_bandwidth_rank` 的参数改名，见下文 ⚠️ 标注）：调用方传旧参数名会收到 TypeError，需按 README「命名规范说明」对照迁移；四云基类指标方法的老方法名/老参数名仍有兼容别名桩过渡（至少存活至下一个 MINOR 周期后移除）。

### Changed

- **多云基类指标接口统一（第一步：基类层）**：四云基类统一主指标查询方法为 `fetch_metric_data`（火山云 async，其余三云 sync），核心签名完全一致：`instance_ids / metric_name / time_range / period / region_id / dimensions_df / page_size / field_name / statistics_approach / group_by / rename_field_name`（云特有参数排核心之后：sleep_time、华为云 native_filter）
  - 参数改名：`TimeDict`/`time_dict`→`time_range`；`instance_list`/`instance_id_list`→`instance_ids`；`groupby`→`group_by`；`display_metric_name`→`rename_field_name`；华为云 `filter`→`native_filter`；华为云 `Dimensions`(list)→`dimensions_df`(DataFrame，并启用多维度构造支持)
  - `statistics_approach` 统一契约：`Optional[List[str]]=None` 哨兵默认（消灭三处可变默认参数）；None/[] → 不做统计返回原始数据（统计需显式请求，fetch 名实相符）；合法集合唯一权威在 `statistic_metric_data`（last/max/min/avg/max_95/sum/all，非法值 ValueError）；火山云老取值 `'raw'` 仅在入口层翻译为跳过统计并发 DeprecationWarning（一个版本后移除）
  - `group_by` 统一语义：缺省 → 按维度列（`self.dimension_name`）分组；华为云老"自动全列推断"默认行为保留为显式 `group_by='auto'`（实现于 statistic_metric_data，四云通用）
  - `period` 统一为秒字符串（'300'）；火山云基类自动转换为 '5m' 风格（带单位写法原样透传，老调用不破坏）
  - 维度属性统一为 `self.dimension_name`（原 Dimensions / DimensionsName / dimension_name / dimensions 四种拼法）；阿里云 `ProductCategory`→`product_category`
  - 阿里云原生聚合查询 `get_metric_data`（DescribeMetricData，无二次统计）更名 `fetch_metric_data_native`，消除与其他三云主查询方法的同名不同义
  - 火山云内联统计块删除，统一改调 `BasicDataFrame.statistic_metric_data`（对齐阿里云设计）：补 `field_name='value'` 默认、统计前按 timestamp 排序、不分组输出对齐单行 DataFrame、无数据时不再覆盖 `self.metric_data`
  - 华为云指标查询支持超过 500 个指标时按 `page_size`（上限 500）自动分块请求（老实现直接 raise）；`region_id` 仍必填（CES 无默认地域），位次统一进核心签名
  - 三云 `get_eip_bandwidth_rank` 内部调用已迁移至新签名（rank 公开签名本次未动，列入后续任务）
  - `tests/integration`、顶层 `script/Get_and_Push_IPv6_Data.py`、`examples/push_hwyun_bwp_bandwidth_to_prometheus.py` 已更新至新签名
- **接口统一化第二步（子类层与全项目调用方）**：
  - 三云 `get_eip_bandwidth_rank` 公开签名对齐：`time_dict`→`time_range`；`statistics_approach: str='max'`→`Optional[List[str]]=None`（内部缺省 `['max']`，分析型方法必做统计），排名与派生列取首个方法 `statistics_approach[0]`（后期可适配全统计列）
  - 子类层 `fetch_instance_info` 等方法的实例 ID 列表参数统一为 `instance_ids`（原 `instance_list`/`instance_id_list`/`id_list`，覆盖 lib、tests、examples、script 全部调用点，含子目录脚本；CAM/IAM 的 `user_names` 为用户语义不改）
  - ⚠️ 子类层参数改名**无兼容层**（方法名未变、别名桩无法挂靠），外部老调用传旧参数名会收到 TypeError，需直接改名
  - 生产打点脚本 `script/data_doting/push_geip_bandwidth.py` 调用已迁移新签名（`fetch_metric_data` + 新参数名；密钥未触碰，迁移 `.env` 仍为独立待办）
  - `common/funcs.py::get_time_range` 内部局部变量 `TimeDict`→`time_range`（纯命名一致性）
  - README 更新：统一约定表、典型工作流示例、命名对照表（新增参数名映射表）、「异步策略」过时表述修正（华为云 IAM、VPC/GBWP 已有 async 方法）；CLAUDE.md「易踩的坑」第一条改写为统一后的接口规范
- setup.py：四云官方 SDK 直接声明进 `install_requires`（原仅 pandas/openpyxl/requests）：腾讯云 `tencentcloud-sdk-python` 单体完整包；华为云 `huaweicloudsdkall`、火山云 `volcengine-python-sdk` 官方全量元包；阿里云无官方完整包，按实际 import 列出产品包（老一代 core/cms + 新一代 Tea 系）。`pip install -e .` 即全量就绪

### Deprecated

- 老方法名保留为兼容别名桩（转发 + DeprecationWarning），桩内联完成老参数名映射并保留老签名默认行为（阿里/腾讯/火山注入 `statistics_approach=['max']`，华为注入 `group_by='auto'`）：阿里云 `get_metric_list`、`get_metric_data`(→native)，华为云/腾讯云/火山云 `get_metric_data`，及对应 camelCase 别名。生产老调用（含 script 子目录未迁移脚本）无需改动即可运行，别名将在未来版本移除
  - ⚠️ 别名桩仅保证**关键字传参**的老调用兼容：新签名首个位置参数为 `instance_ids`，历史上按位置传 `region_id` 的调用（如老 examples）会静默错位，必须改为关键字传参
- 新增 `common/deprecated.py::remap_legacy_kwargs`（普通函数，仅供别名桩内做老参数名映射，非装饰器）

### Fixed

- setup.py：`python_requires` 修正为 `>=3.9`（代码使用 `asyncio.to_thread`）；version 随本次发版升至 2.0.0（原 1.0.0，与 CHANGELOG 长期失同步）
- 阿里云 `get_metric_last_next_token` NextToken 分页死循环（原实现循环体内未重新发起请求、NextToken 永不更新，非空时死循环并重复 extend 相同数据）
- 华为云指标查询请求异常时时间窗永不推进的问题（原实现 continue 跳过窗口推进，持续出错的时间窗会无限重试）
- `statistic_metric_data` 不分组全表统计分支历史失效（`DataFrame.agg` 不支持命名聚合元组语法，仅 `groupby.agg` 支持；改用常量分组列复用同一聚合机制，输出单行）
- 火山云 'last' 统计缺少 timestamp 排序、结果可能非最新值的隐患
- 华为云 `get_metric_data` docstring 与实现矛盾（statistics_approach 默认行为）；阿里云 docstring 老名 `statisticMetricData` 引用
- `script/Get_and_Push_IPv6_Data.py`：修复引用 1.1.0 已移除归档模块（`aliyuninsdatahandler`）导致的不可运行；明文 AKSK 改环境变量注入

## [1.1.0] - 2026-10-20

### Changed

- **多云模块化迁移**：将单体 `*insdatahandler.py` 全量解耦为 `cloudinstancehandler/<云厂商>/<产品>.py` 模块结构（45 个文件，约 +8400/-3600 行）
  - 阿里云：新增 ECS（ECS/ENI/Disks/快照）、VPC（VPC/CBWP/EIP/IPv6）、SLB、NGW、AntiDDoS、DDosDip 模块，RAM 更新（异步实现）
  - 华为云：新增 ECS、ELB、IAM、VPC（GEIP/GBWP/PORT）模块
  - 腾讯云：基类重构为 `TencentCloudInstance`，新增 VPC（BWP/EIP/ENI）、CAM 模块（CVM 待迁移）
  - 火山云：新增 ECS、RDS、Redis、CLB、NAT、VPC（EIP/BandwidthPackage）、IAM、VolcObserve、Resource、common_request 模块（全异步实现）
- 命名统一 snake_case，老 camelCase 名称保留为带 `DeprecationWarning` 的兼容别名（`common/deprecated.py`）

### Removed

- 老的 `*insdatahandler.py` 单体文件与 `common/common.py` 从代码库移除归档；examples 适配新模块结构

> 迁移细节与技术要点见 [docs/MIGRATION_SUMMARY.md](docs/MIGRATION_SUMMARY.md)

## [1.0.0] - 2025-10-24

### Changed

- 重构，通过采用包布局和抽象基类的方式对代码库进行重新组织和调整

### Fixed

- 修复华为共享带宽GEIP带宽排名中，因GEIP中有IPV6-ECS数据未适配而报错的问题
