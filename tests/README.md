# 测试体系说明
## 三层策略（投入产出比递减，按序推进）

| 层 | 位置 | 内容 | 依赖 |
|---|---|---|---|
| 1. 纯逻辑层 | `tests/common/` | 基类契约：`statistic_metric_data` / `get_time_range` / `_save_dataframe` / deprecated 别名 | 零 mock、零网络、无凭证 |
| 2. mock SDK 层 | `tests/<云厂商>/` | mock SDK 响应，测解析 / 分页 / 累积 / 批次切分（如华为云 ≤3000 数据点的窗口切分） | fixture 提供录制响应 |
| 3. 集成层 | `tests/integration/` | 真实 API 调用，`@pytest.mark.integration` 标记 | `.env` 凭证，缺失自动 skip |

## 约定

- 布局镜像包结构：`tests/<云厂商>/test_<产品>.py`，如 `tests/aliyun/test_ecs.py`
- **严禁在测试代码中明文写入 AK/SK**：集成测试经 `conftest.py::credentials` fixture 从根目录 `.env` 取用（模板 `../.env.example`）；mock 层一律用假凭证
- 公共 fixture（假凭证、录制的 API 响应 JSON 等）放 `conftest.py`，响应样本可建 `tests/fixtures/` 存放

## 运行

```bash
pip install -e ".[dev]"        # 安装 pytest / pytest-asyncio / python-dotenv
pytest                         # 全部（集成层无凭证时自动 skip）
pytest -m "not integration"    # 仅纯逻辑 + mock 层
pytest -m integration          # 仅集成层（需 .env 凭证）
```