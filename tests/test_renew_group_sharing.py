"""续租接口优化：每轮只构造/编码一份 group，并发共享，准备期间不阻塞其它操作。"""

from __future__ import annotations

import asyncio
import json

import pytest

import app.store as store_module
from app.store import (
    GroupPreparationFailed,
    LeaseExpired,
)


@pytest.mark.asyncio
async def test_concurrent_member_renews_build_group_once(make_store, monkeypatch):
    store = make_store(world_size=4, lease_ttl=30.0)
    members = []
    for i in range(4):
        members.append(await store.checkin(f"w{i}", f"10.0.0.{i}:7000"))
    assert store.active_round.round_id == 1

    calls = {"count": 0}
    original = store_module._prepare_group_sync

    async def slow_prepare(round_id, entries):
        calls["count"] += 1
        await asyncio.sleep(0.05)  # 模拟大名单的构造/编码开销
        return original(round_id, entries)

    monkeypatch.setattr(store_module, "_prepare_group", slow_prepare)

    results = await asyncio.gather(*(store.renew(m["lease_id"]) for m in members))

    assert calls["count"] == 1  # 整轮只构造/编码一次
    assert store.active_round.prepared is not None
    expected_ranks = {f"w{i}": i for i in range(4)}
    for member, result in zip(members, results):
        assert result["event"] == "renewed"
        assert result["lease_id"] == member["lease_id"]  # 各自的租约信息
        assert result["group"]["round_id"] == 1
        assert result["group"]["rank_by_instance"] == expected_ranks
        # 预编码正文与结构化 payload 完全一致
        assert json.loads(result.body) == dict(result)

    # 后续续租直接复用缓存，不再生成
    again = await store.renew(members[0]["lease_id"])
    assert calls["count"] == 1
    assert again["group"]["rank_by_instance"] == expected_ranks


@pytest.mark.asyncio
async def test_new_round_needs_its_own_single_prepare(make_store, monkeypatch):
    store = make_store(world_size=2, lease_ttl=30.0)
    await store.checkin("a", "a:1")
    b = await store.checkin("b", "b:1")
    c = await store.checkin("c", "c:1")  # 候补
    assert c["state"] == "standby"

    calls = {"rounds": []}
    original = store_module._prepare_group_sync

    async def counting(round_id, entries):
        calls["rounds"].append(round_id)
        return original(round_id, entries)

    monkeypatch.setattr(store_module, "_prepare_group", counting)

    await store.renew(b["lease_id"])
    assert calls["rounds"] == [1]

    # 让 a 过期、b 与 c 保活，拆掉轮次 1
    store._instances["b"].expires_at = store._time() + 30
    store._instances["c"].expires_at = store._time() + 30
    store._instances["a"].expires_at = store._time() - 1
    await store.reap_once()
    assert store.active_round is None

    left = await store.leave(b["lease_id"])  # b 与候补 c 组成轮次 2
    assert left["group"]["round_id"] == 2

    r2 = await store.renew(b["lease_id"])
    assert calls["rounds"] == [1, 2]  # 新轮重新准备一次，而非沿用旧轮
    assert r2["group"]["round_id"] == 2
    assert r2["group"]["rank_by_instance"] == {"b": 0, "c": 1}


@pytest.mark.asyncio
async def test_prepare_does_not_block_checkin_renew_or_reaping(
    make_store, monkeypatch
):
    store = make_store(world_size=3, lease_ttl=30.0)
    await store.checkin("a", "a:1")
    await store.checkin("b", "b:1")
    c = await store.checkin("c", "c:1")  # 本轮组成，c 为组员
    assert store.active_round.round_id == 1
    d = await store.checkin("d", "d:1")  # 候补
    assert d["state"] == "standby"

    started = asyncio.Event()
    release = asyncio.Event()

    async def blocked_prepare(round_id, entries):
        started.set()
        await release.wait()
        return store_module._prepare_group_sync(round_id, entries)

    monkeypatch.setattr(store_module, "_prepare_group", blocked_prepare)

    renew_task = asyncio.create_task(store.renew(c["lease_id"]))
    await asyncio.wait_for(started.wait(), timeout=1.0)

    # 名单准备期间：
    # 1) 新的候补报到照常完成
    e = await store.checkin("e", "e:1")
    assert e["state"] == "standby"
    # 2) 候补续租（无组可回）照常完成
    standby_renew = await store.renew(d["lease_id"])
    assert standby_renew["event"] == "renewed"
    assert "group" not in standby_renew
    # 3) 过期租约可被回收（此处无过期，验证 reap 不被阻塞）
    assert await store.reap_once() == []
    assert not renew_task.done()  # 组员的续租仍在等待名单

    release.set()
    result = await asyncio.wait_for(renew_task, timeout=2.0)
    assert result["group"]["rank_by_instance"] == {"a": 0, "b": 1, "c": 2}


@pytest.mark.asyncio
async def test_round_invalidated_during_prepare_is_not_returned(
    make_store, monkeypatch
):
    store = make_store(world_size=2, lease_ttl=30.0)
    await store.checkin("a", "a:1")
    b = await store.checkin("b", "b:1")
    assert store.active_round.round_id == 1
    now = store._time()

    started = asyncio.Event()
    release = asyncio.Event()

    async def blocked_prepare(round_id, entries):
        started.set()
        await release.wait()
        return store_module._prepare_group_sync(round_id, entries)

    monkeypatch.setattr(store_module, "_prepare_group", blocked_prepare)

    renew_task = asyncio.create_task(store.renew(b["lease_id"]))
    await asyncio.wait_for(started.wait(), timeout=1.0)

    # 准备期间 a 的租约过期并被回收 -> 轮次 1 失效，b 转 pending_exit；
    # 让 b 的租约保持有效，以验证失效轮次本身不会作为有效组返回。
    store._instances["b"].expires_at = now + 60
    store._instances["a"].expires_at = now - 1
    await store.reap_once()
    assert store.active_round is None

    release.set()
    result = await asyncio.wait_for(renew_task, timeout=2.0)
    # 已失效的轮次不得作为有效组返回；按当前状态给出退出通知
    assert "group" not in result
    assert result["event"] == "reset"
    assert result["must_exit"] is True
    assert result["state"] == "pending_exit"


@pytest.mark.asyncio
async def test_lease_expired_during_prepare_returns_410(make_store, clock, monkeypatch):
    store = make_store(world_size=2, lease_ttl=30.0)
    await store.checkin("a", "a:1")
    b = await store.checkin("b", "b:1")

    started = asyncio.Event()
    release = asyncio.Event()

    async def blocked_prepare(round_id, entries):
        started.set()
        await release.wait()
        return store_module._prepare_group_sync(round_id, entries)

    monkeypatch.setattr(store_module, "_prepare_group", blocked_prepare)

    renew_task = asyncio.create_task(store.renew(b["lease_id"]))
    await asyncio.wait_for(started.wait(), timeout=1.0)

    # 准备期间 b 的租约过期（尚未被 reaper 扫描）
    clock.advance(31)
    release.set()

    with pytest.raises(LeaseExpired):
        await asyncio.wait_for(renew_task, timeout=2.0)


@pytest.mark.asyncio
async def test_prepare_failure_is_retryable_and_does_not_extend_lease(
    make_store, clock, monkeypatch
):
    store = make_store(world_size=2, lease_ttl=30.0)
    await store.checkin("a", "a:1")
    b = await store.checkin("b", "b:1")

    clock.advance(5)
    before = store._instances["b"].expires_at

    async def boom(round_id, entries):
        raise RuntimeError("名单生成失败")

    monkeypatch.setattr(store_module, "_prepare_group", boom)

    with pytest.raises(GroupPreparationFailed) as excinfo:
        await store.renew(b["lease_id"])
    assert excinfo.value.status_code == 503
    assert excinfo.value.code == "group_prepare_failed"
    # 本次请求不延长租约
    assert store._instances["b"].expires_at == before

    # 允许重试：恢复生成后同一轮可正常续租并拿到完整名单
    async def restored(round_id, entries):
        return store_module._prepare_group_sync(round_id, entries)

    monkeypatch.setattr(store_module, "_prepare_group", restored)
    ok = await store.renew(b["lease_id"])
    assert ok["event"] == "renewed"
    assert ok["group"]["rank_by_instance"] == {"a": 0, "b": 1}


@pytest.mark.asyncio
async def test_lease_expiry_wins_over_prepare_failure(make_store, clock, monkeypatch):
    """准备失败与租约到期叠加时，按当前状态先返回 410（租约不可恢复）。"""
    store = make_store(world_size=2, lease_ttl=30.0)
    await store.checkin("a", "a:1")
    b = await store.checkin("b", "b:1")

    started = asyncio.Event()
    release = asyncio.Event()

    async def fail_late(round_id, entries):
        started.set()
        await release.wait()
        raise RuntimeError("名单生成失败")

    monkeypatch.setattr(store_module, "_prepare_group", fail_late)

    renew_task = asyncio.create_task(store.renew(b["lease_id"]))
    await asyncio.wait_for(started.wait(), timeout=1.0)
    clock.advance(31)  # b 的租约在准备期间到期
    release.set()

    with pytest.raises(LeaseExpired):
        await asyncio.wait_for(renew_task, timeout=2.0)
