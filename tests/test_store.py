"""状态机级测试：覆盖报到、续租、候补、轮次失效、重组与 fencing 规则。"""

from __future__ import annotations

import asyncio

import pytest

from app.store import (
    InvalidLease,
    InvalidState,
    LeaseExpired,
    StaleRound,
    WaitTimeout,
)


# --------------------------------------------------------------------------- #
# 报到与成组
# --------------------------------------------------------------------------- #
@pytest.mark.asyncio
async def test_checkin_forms_round_with_fixed_members_and_ranks(make_store):
    store = make_store(world_size=2)
    r1 = await store.checkin("worker-a", "10.0.0.1:8000")
    assert r1["event"] == "registered"
    assert r1["state"] == "standby"
    assert r1["group"] is None

    r2 = await store.checkin("worker-b", "10.0.0.2:8000")
    assert r2["event"] == "registered"
    group = r2["group"]
    assert group is not None
    assert group["round_id"] == 1
    assert group["world_size"] == 2
    assert group["rank_by_instance"] == {"worker-a": 0, "worker-b": 1}
    assert [(m["instance_id"], m["rank"]) for m in group["members"]] == [
        ("worker-a", 0),
        ("worker-b", 1),
    ]
    assert store.active_round is not None
    assert r1["lease_id"] != r2["lease_id"]


@pytest.mark.asyncio
async def test_rank_follows_instance_id_order_regardless_of_arrival(make_store):
    store = make_store(world_size=3)
    await store.checkin("zebra", "z:1")
    await store.checkin("mike", "m:1")
    r = await store.checkin("alpha", "a:1")
    assert r["group"]["rank_by_instance"] == {"alpha": 0, "mike": 1, "zebra": 2}


@pytest.mark.asyncio
async def test_world_size_one_forms_round_immediately(make_store):
    store = make_store(world_size=1)
    r = await store.checkin("solo", "s:1")
    assert r["group"]["round_id"] == 1
    assert r["state"] == "member"


@pytest.mark.asyncio
async def test_repeated_checkin_reuses_original_lease_without_renewing(make_store, clock):
    store = make_store(lease_ttl=30.0)
    first = await store.checkin("w", "w:1")
    clock.advance(10)
    second = await store.checkin("w", "w:1")
    assert second["event"] == "renewed_existing"
    assert second["lease_id"] == first["lease_id"]
    # 报到不续租：剩余时间应随时钟减少 10s
    assert second["expires_in"] == pytest.approx(20.0)
    # 在线重复报到即使换了地址也沿用原登记信息
    third = await store.checkin("w", "changed:9999")
    assert third["lease_id"] == first["lease_id"]
    assert third["address"] == "w:1"


# --------------------------------------------------------------------------- #
# 候补与长轮询
# --------------------------------------------------------------------------- #
@pytest.mark.asyncio
async def test_new_arrival_goes_standby_while_group_active(make_store):
    store = make_store(world_size=2)
    await store.checkin("a", "a:1")
    await store.checkin("b", "b:1")
    extra = await store.checkin("c", "c:1")
    assert extra["state"] == "standby"
    members = [m["instance_id"] for m in store.active_round.payload()["members"]]
    assert members == ["a", "b"]  # 组员名单固定，候补不会被加入

    with pytest.raises(WaitTimeout):
        await store.wait_for_group(extra["lease_id"], None, timeout=0.05)
    # 超时后挂起记录被清理
    assert extra["lease_id"] not in store._waiters


@pytest.mark.asyncio
async def test_long_poll_resolves_when_quorum_reached(make_store):
    store = make_store(world_size=2)
    a = await store.checkin("a", "a:1")

    async def late_checkin():
        await asyncio.sleep(0.05)
        return await store.checkin("b", "b:1")

    wait_res, _ = await asyncio.gather(
        store.wait_for_group(a["lease_id"], None, timeout=2.0),
        late_checkin(),
    )
    assert wait_res["event"] == "joined"
    assert wait_res["group"]["round_id"] == 1
    assert wait_res["group"]["rank_by_instance"]["a"] == 0


@pytest.mark.asyncio
async def test_duplicate_wait_rejected(make_store):
    store = make_store()
    a = await store.checkin("a", "a:1")
    task = asyncio.create_task(store.wait_for_group(a["lease_id"], None, timeout=2.0))
    await asyncio.sleep(0.02)
    with pytest.raises(InvalidState):
        await store.wait_for_group(a["lease_id"], None, timeout=0.1)
    task.cancel()


# --------------------------------------------------------------------------- #
# 租约过期与轮次失效
# --------------------------------------------------------------------------- #
@pytest.mark.asyncio
async def test_member_expiry_invalidates_round_and_survivor_must_exit(make_store, clock):
    store = make_store(lease_ttl=30.0)
    a = await store.checkin("a", "a:1")
    b = await store.checkin("b", "b:1")
    assert store.active_round.round_id == 1

    # b 续租保活，a 不续租
    clock.advance(5)
    await store.renew(b["lease_id"])
    clock.advance(26)  # t=31：a 已过期，b 仍有效（5+30=35）

    expired = await store.reap_once()
    assert expired == ["a"]
    assert store.active_round is None
    survivor = store._instances["b"]
    assert survivor.state == "pending_exit"

    # 存活组员从续租答复得知必须退出旧组
    renew_b = await store.renew(b["lease_id"])
    assert renew_b["must_exit"] is True
    assert renew_b["event"] == "reset"
    assert "group" not in renew_b

    # 未退出前不能重新申请分组
    with pytest.raises(InvalidState):
        await store.wait_for_group(b["lease_id"], 1, timeout=0.05)

    # 退出后回到候补池
    left = await store.leave(b["lease_id"])
    assert left["state"] == "standby"
    assert left["must_exit"] is False


@pytest.mark.asyncio
async def test_late_renew_cannot_revive_expired_lease(make_store, clock):
    store = make_store(lease_ttl=30.0)
    a = await store.checkin("a", "a:1")

    # 路径一：reaper 已清除，记录不存在 -> 410
    clock.advance(31)
    await store.reap_once()
    with pytest.raises((LeaseExpired, InvalidLease)):
        await store.renew(a["lease_id"])

    # 路径二：刚好过期、reaper 尚未扫描，续租同样被拒并自行清除
    c = await store.checkin("c", "c:1")
    clock.advance(31)
    with pytest.raises(LeaseExpired):
        await store.renew(c["lease_id"])
    assert "c" not in store._instances

    # 未知 lease_id 直接无效
    with pytest.raises(InvalidLease):
        await store.renew("does-not-exist")


@pytest.mark.asyncio
async def test_checkin_after_expiry_gets_fresh_lease(make_store, clock):
    store = make_store(lease_ttl=30.0)
    old = await store.checkin("a", "a:1")
    clock.advance(31)
    await store.reap_once()
    fresh = await store.checkin("a", "a:1")
    assert fresh["event"] == "registered"
    assert fresh["lease_id"] != old["lease_id"]
    assert fresh["state"] == "standby"


# --------------------------------------------------------------------------- #
# 重组：存活组员退出后与有效候补一起进新轮
# --------------------------------------------------------------------------- #
@pytest.mark.asyncio
async def test_rejoin_round_with_valid_standby(make_store, clock):
    store = make_store(world_size=2, lease_ttl=30.0)
    a = await store.checkin("a", "a:1")
    b = await store.checkin("b", "b:1")
    c = await store.checkin("c", "c:1")  # 组满后的候补
    assert c["state"] == "standby"

    clock.advance(5)
    await store.renew(b["lease_id"])
    await store.renew(c["lease_id"])
    clock.advance(26)  # a 过期，b、c 有效
    await store.reap_once()
    assert store.active_round is None
    assert store._instances["b"].state == "pending_exit"
    assert store._instances["c"].state == "standby"

    # b 退出旧组后立即与候补 c 组成新一轮
    left = await store.leave(b["lease_id"])
    assert left["group"] is not None
    assert left["group"]["round_id"] == 2
    assert left["group"]["rank_by_instance"] == {"b": 0, "c": 1}
    assert "a" not in store._instances  # 过期者不允许留在组里


@pytest.mark.asyncio
async def test_standby_waiter_survives_invalidation_and_joins_new_round(make_store, clock):
    """候补的挂起等组请求在旧轮失效期间照常保留，新轮组成时被唤醒。"""
    store = make_store(world_size=2, lease_ttl=30.0)
    a = await store.checkin("a", "a:1")
    b = await store.checkin("b", "b:1")
    c = await store.checkin("c", "c:1")

    wait_task = asyncio.create_task(
        store.wait_for_group(c["lease_id"], None, timeout=2.0)
    )
    await asyncio.sleep(0.02)
    assert c["lease_id"] in store._waiters

    clock.advance(5)
    await store.renew(b["lease_id"])
    await store.renew(c["lease_id"])
    clock.advance(26)
    await store.reap_once()  # a 过期，轮次 1 失效
    assert not wait_task.done()  # 候补请求未被重置、仍挂起

    await store.leave(b["lease_id"])  # b、c 凑齐 -> 轮次 2
    result = await asyncio.wait_for(wait_task, timeout=1.0)
    assert result["event"] == "joined"
    assert result["group"]["round_id"] == 2
    assert result["group"]["rank_by_instance"] == {"b": 0, "c": 1}


# --------------------------------------------------------------------------- #
# fencing：旧轮迟到请求不计入新轮
# --------------------------------------------------------------------------- #
@pytest.mark.asyncio
async def test_late_old_round_wait_is_rejected_not_counted(make_store, clock):
    store = make_store(world_size=2, lease_ttl=30.0)
    await store.checkin("a", "a:1")
    await store.checkin("b", "b:1")  # 轮次 1

    clock.advance(5)
    b_lease = store._instances["b"].lease_id
    await store.renew(b_lease)
    clock.advance(26)
    await store.reap_once()  # a 过期，轮次 1 失效，b pending_exit

    # 尚无新轮时，新进程引用旧轮次号 1 重新申请属于合法重连，可挂起等待
    e = await store.checkin("e", "e:1")
    with pytest.raises(WaitTimeout):
        await store.wait_for_group(e["lease_id"], last_round_id=1, timeout=0.05)

    # b 退出旧组 -> 与候补 e 组成轮次 2
    left = await store.leave(b_lease)
    assert left["group"] is not None
    assert left["group"]["round_id"] == 2
    assert left["group"]["rank_by_instance"] == {"b": 0, "e": 1}

    # 新轮已活跃后，迟到进程 d 拿着旧轮次号 1 请求：拒绝，且不得计入新轮
    d = await store.checkin("d", "d:1")
    with pytest.raises(StaleRound):
        await store.wait_for_group(d["lease_id"], last_round_id=1, timeout=0.05)
    # 不带旧轮次号的正常候补请求可以挂起
    with pytest.raises(WaitTimeout):
        await store.wait_for_group(d["lease_id"], None, timeout=0.05)
    # 未知轮次号同样拒绝
    with pytest.raises(StaleRound):
        await store.wait_for_group(e["lease_id"], last_round_id=99, timeout=0.05)


@pytest.mark.asyncio
async def test_leave_rules(make_store):
    store = make_store(world_size=2)
    await store.checkin("a", "a:1")
    b = await store.checkin("b", "b:1")  # a、b 均为有效组员
    with pytest.raises(InvalidState):
        await store.leave(b["lease_id"])  # 有效轮次进行中不允许自行退出

    s = make_store()
    x = await s.checkin("x", "x:1")  # 候补态
    with pytest.raises(InvalidState):
        await s.leave(x["lease_id"])


@pytest.mark.asyncio
async def test_wait_with_dead_lease_rejected(make_store, clock):
    store = make_store(lease_ttl=30.0)
    a = await store.checkin("a", "a:1")
    clock.advance(31)
    with pytest.raises(LeaseExpired):
        await store.wait_for_group(a["lease_id"], None, timeout=0.05)


@pytest.mark.asyncio
async def test_recheckin_with_pending_waiter_fails_old_wait(make_store, clock):
    """实例挂起等组期间过期且 reaper 未扫描时，重新报到应让旧等组请求以 410 失败。"""
    store = make_store(lease_ttl=30.0)
    a = await store.checkin("a", "a:1")
    old_lease = a["lease_id"]
    task = asyncio.create_task(store.wait_for_group(old_lease, None, timeout=5.0))
    await asyncio.sleep(0.02)
    assert old_lease in store._waiters

    clock.advance(31)  # 过期，但不调用 reap_once，模拟 reaper 尚未扫描
    fresh = await store.checkin("a", "a:1")
    assert fresh["lease_id"] != old_lease
    with pytest.raises((LeaseExpired, InvalidLease)):
        await task
    assert old_lease not in store._waiters


@pytest.mark.asyncio
async def test_cancelled_wait_cleans_up_waiter(make_store):
    """模拟客户端断连：任务取消后挂起记录必须被清理，且允许重新申请。"""
    store = make_store()
    a = await store.checkin("a", "a:1")
    task = asyncio.create_task(store.wait_for_group(a["lease_id"], None, timeout=5.0))
    await asyncio.sleep(0.02)
    assert a["lease_id"] in store._waiters
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert a["lease_id"] not in store._waiters
    # 清理后可以再次发起等组请求
    with pytest.raises(WaitTimeout):
        await store.wait_for_group(a["lease_id"], None, timeout=0.05)
