"""服务配置，全部通过环境变量注入。"""

from __future__ import annotations

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    #: 凑齐多少名成员才开一轮
    world_size: int
    #: 租约有效期（秒）
    lease_ttl: float
    #: 后台扫描过期租约的间隔（秒）
    reap_interval: float
    #: 等组长轮询允许的最大超时（秒）
    max_wait: float
    #: 等组请求默认超时（秒）
    default_wait: float


def _get_float(name: str, default: float) -> float:
    raw = os.getenv(name)
    if raw is None or raw == "":
        return default
    value = float(raw)
    if value <= 0:
        raise ValueError(f"{name} 必须为正数，收到: {raw}")
    return value


def load_settings() -> Settings:
    world_size = int(os.getenv("RENDEZVOUS_WORLD_SIZE", "2"))
    if world_size < 1:
        raise ValueError(f"RENDEZVOUS_WORLD_SIZE 必须 >= 1，收到: {world_size}")
    return Settings(
        world_size=world_size,
        lease_ttl=_get_float("RENDEZVOUS_LEASE_TTL", 30.0),
        reap_interval=_get_float("RENDEZVOUS_REAP_INTERVAL", 1.0),
        max_wait=_get_float("RENDEZVOUS_MAX_WAIT", 300.0),
        default_wait=_get_float("RENDEZVOUS_DEFAULT_WAIT", 30.0),
    )
