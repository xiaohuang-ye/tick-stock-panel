"""Compatibility import for the provider contracts now owned by Tivelo Data."""

import sys

from tivelo_data.legacy import base as _implementation


class UpstreamThrottledError(RuntimeError):
    """上游数据源限流/持续空返回, 本轮拉取中止 (fork 补丁)。

    由具体 provider 在具备熔断条件的拉取路径上抛出(如连续多批完全空结果),
    调用方据此跳过该阶段并可见化, 而不是空转到超时后与「无新增」混淆。
    """


# 契约实现已迁移到 tivelo_data, 但本地 provider/同步链路仍按
# app.data_providers.base.UpstreamThrottledError 引用, 故挂到被委托模块上,
# 保持 `from app.data_providers.base import UpstreamThrottledError` 可用。
_implementation.UpstreamThrottledError = UpstreamThrottledError

# Preserve class identity and existing plugin imports, including monkeypatching.
sys.modules[__name__] = _implementation
