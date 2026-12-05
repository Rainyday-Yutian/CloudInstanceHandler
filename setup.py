# setup.py（放在项目根目录）
from setuptools import setup, find_packages

setup(
    name="crazy-cloud-instance-handler",
    version="2.1.0",
    description="A unified multi-cloud instance monitoring & metrics collection toolkit (Aliyun / Huawei Cloud / Tencent Cloud / Volc Engine)",
    author="RainDream",
    author_email="2725522581@qq.com",
    license="Apache-2.0",
    packages=find_packages(),                # 自动发现：cloudinstancehandler, sender 等
    package_data={
        'cloudinstancehandler': ['py.typed'],  # 如果是库，可选
    },
    include_package_data=False,
    python_requires=">=3.9",                 # 代码使用 asyncio.to_thread（3.9+）
    install_requires=[
        "pandas",
        "openpyxl",
        "requests",
        # 四云官方 SDK（2026-11-18 调研后写死）：
        # 腾讯云 = 单体完整包（约 19MB wheel）；火山云/华为云 = 官方全量元包
        #（分别拉全部 per-service 子包，安装体积较大，属官方唯一"完整安装"方式）
        "tencentcloud-sdk-python",
        "volcengine-python-sdk",
        "huaweicloudsdkall",
        # 阿里云官方只提供按产品分发（无完整包），按 CIH 实际 import 列出：
        "aliyun-python-sdk-core",          # 老一代 SDK 核心（AcsClient）
        "aliyun-python-sdk-cms",           # 老一代云监控（CMS 指标查询）
        "alibabacloud_credentials",        # 新一代 Tea SDK 公共依赖（CIH 直接 import）
        "alibabacloud_tea_openapi",
        "alibabacloud_tea_util",
        "alibabacloud_ecs20140526",
        "alibabacloud_vpc20160428",
        "alibabacloud_slb20140515",
        "alibabacloud_ram20150501",
        "alibabacloud_antiddos_public20170518",
        "alibabacloud_resourcecenter20221201",  # 资源中心（账号级资源清单，SearchResources/GetResourceCounts）
        "alibabacloud_cms20190101",             # 新一代 Tea 云监控（告警规则 DescribeMetricRuleList；老 aliyun-python-sdk-cms 待基类迁移后移除）
    ],
    extras_require={
        "dev": ["pytest", "pytest-asyncio", "python-dotenv"],
    },
    # entry_points={
        # 可选：命令行工具
        # 'console_scripts': [
        #     'cloud-data-cli=cloudinstancedatahandler.cli:main',
        # ],
    # },
)

# 请 cd 到项目根目录，然后运行以下命令：
# pip install -e .