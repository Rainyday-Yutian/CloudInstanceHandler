# tests/conftest.py
"""
pytest 全局配置与公共 fixtures。

凭证策略（替代 script/ 中明文 AKSK 的做法）：
    真实凭证统一存放在项目根 .env（已 gitignore，模板见 .env.example），
    由本文件自动注入为环境变量，测试通过 credentials fixture 按云取用；
    未配置对应云的凭证时自动 skip，不影响纯逻辑层与 mock 层测试运行。

    环境变量命名约定：
        ALIYUN_ACCESS_KEY       / ALIYUN_SECRET_KEY
        HWYUN_ACCESS_KEY        / HWYUN_SECRET_KEY
        TENCENTCLOUD_SECRET_ID  / TENCENTCLOUD_SECRET_KEY   # 沿用腾讯云官方叫法
        VOLCENGINE_ACCESS_KEY   / VOLCENGINE_SECRET_KEY

    CI 场景无需 .env：直接注入同名环境变量即可（load_dotenv 不覆盖已存在的变量）。
"""
import os
from pathlib import Path

import pytest

# 显式定位项目根 .env（不依赖运行时 cwd）；未安装 python-dotenv 时静默跳过
try:
    from dotenv import load_dotenv

    load_dotenv(Path(__file__).resolve().parent.parent / ".env")
except ImportError:
    pass

CSP_ENV_KEYS = {
    "aliyun": ("ALIYUN_ACCESS_KEY", "ALIYUN_SECRET_KEY"),
    "hwyun": ("HWYUN_ACCESS_KEY", "HWYUN_SECRET_KEY"),
    "tencentcloud": ("TENCENTCLOUD_SECRET_ID", "TENCENTCLOUD_SECRET_KEY"),
    "volcengine": ("VOLCENGINE_ACCESS_KEY", "VOLCENGINE_SECRET_KEY"),
}


@pytest.fixture
def credentials():
    """
    按云获取真实凭证，仅供 integration 层使用。

    用法：
        def test_xxx(credentials):
            ak, sk = credentials("aliyun")   # 缺失时自动 pytest.skip
            client = ECS(ak, sk)
    """
    def _get(csp: str):
        if csp not in CSP_ENV_KEYS:
            raise ValueError(f"Unknown csp '{csp}', allowed: {', '.join(CSP_ENV_KEYS)}")
        ak_env, sk_env = CSP_ENV_KEYS[csp]
        ak, sk = os.environ.get(ak_env), os.environ.get(sk_env)
        if not ak or not sk:
            pytest.skip(f"{csp} credentials not configured ({ak_env}/{sk_env} missing, see .env.example)")
        return ak, sk
    return _get
