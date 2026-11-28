"""pytest 夹具：用可控时钟驱动 store，测试不依赖真实睡眠。"""

from __future__ import annotations

import pytest

from app.config import Settings
from app.store import RendezvousStore


class FakeClock:
    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock()


@pytest.fixture
def make_store(clock: FakeClock):
    def _make(
        world_size: int = 2,
        lease_ttl: float = 30.0,
        reap_interval: float = 1.0,
        default_wait: float = 5.0,
        max_wait: float = 300.0,
    ) -> RendezvousStore:
        settings = Settings(
            world_size=world_size,
            lease_ttl=lease_ttl,
            reap_interval=reap_interval,
            max_wait=max_wait,
            default_wait=default_wait,
        )
        return RendezvousStore(settings, time_func=clock)

    return _make
