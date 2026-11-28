"""会合服务的核心状态机。

设计约定（对应需求）：

* 每个进程用 ``instance_id`` 报到，服务签发带唯一 ``lease_id`` 的租约；
  在线期间重复报到沿用原租约（lease_id、expires_at 均不变）。
* 续租必须携带 lease_id；租约过期后记录已被清除，迟到的续租只能得到
  ``LeaseExpired``（HTTP 410），无法恢复，只能重新报到。
* 实例三态：
    standby      —— 候补池中的有效实例；
    member       —— 当前轮次的正式组员；
    pending_exit —— 所在轮次已失效，被要求退出旧组，退出（leave）后才能
                    重新申请进入下一轮。
* 候补池凑齐 world_size 才开一轮，按 instance_id 字典序分配 rank，
  轮次号（round_id）单调递增，成员名单在该轮内固定。
* 等组请求长轮询挂起；组存活期间新到的进程只在候补池等待。
* 任一组员租约到期，当前轮立即失效：存活组员转为 pending_exit，
  其挂起的等组请求收到 reset 通知；候补请求保留并参与下一轮。
* 旧轮的迟到分组请求（引用的 last_round_id 已不是当前轮）一律拒绝，
  不计入新轮。
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import time
import uuid
from dataclasses import dataclass, field
from typing import Awaitable, Callable, Optional

from .config import Settings

logger = logging.getLogger("rendezvous.store")


# --------------------------------------------------------------------------- #
# 错误类型：每种对应一个 HTTP 状态码，见 main.py 的异常处理器
# --------------------------------------------------------------------------- #
class RendezvousError(Exception):
    status_code = 400
    code = "bad_request"


class InvalidLease(RendezvousError):
    status_code = 410
    code = "invalid_lease"


class LeaseExpired(RendezvousError):
    status_code = 410
    code = "lease_expired"


class InvalidState(RendezvousError):
    status_code = 409
    code = "invalid_state"


class StaleRound(RendezvousError):
    status_code = 409
    code = "stale_round"


class WaitTimeout(RendezvousError):
    status_code = 408
    code = "wait_timeout"


# --------------------------------------------------------------------------- #
# 内部数据结构
# --------------------------------------------------------------------------- #
@dataclass
class Instance:
    instance_id: str
    address: str
    lease_id: str
    expires_at: float
    state: str = "standby"  # standby | member | pending_exit
    #: 作为组员时所属的轮次号
    member_of: Optional[int] = None
    #: 最近一次所知的轮次号（含已失效的旧轮），用于等组请求的 fencing
    last_round_id: Optional[int] = None


@dataclass
class Round:
    round_id: int
    members: list[Instance]
    created_at: float

    def payload(self) -> dict:
        members = [
            {
                "instance_id": m.instance_id,
                "address": m.address,
                "rank": i,
            }
            for i, m in enumerate(self.members)
        ]
        return {
            "round_id": self.round_id,
            "rank_by_instance": {m.instance_id: i for i, m in enumerate(self.members)},
            "members": members,
            "world_size": len(self.members),
        }


@dataclass
class _Waiter:
    """一个挂起的等组请求。"""

    lease_id: str
    last_round_id: Optional[int]
    loop: asyncio.AbstractEventLoop
    future: asyncio.Future = field(init=False)

    def __post_init__(self) -> None:
        self.future = self.loop.create_future()


class RendezvousStore:
    def __init__(
        self,
        settings: Settings,
        *,
        time_func: Callable[[], float] = time.monotonic,
    ) -> None:
        self.settings = settings
        self._time = time_func
        self._lock = asyncio.Lock()
        self._instances: dict[str, Instance] = {}
        self._lease_index: dict[str, str] = {}
        self._waiters: dict[str, _Waiter] = {}
        self.active_round: Optional[Round] = None
        self.next_round_id = 1
        self._reaper_task: Optional[asyncio.Task] = None
        self._reaper_stop = asyncio.Event()

    # ------------------------------------------------------------------ #
    # 后台租约回收
    # ------------------------------------------------------------------ #
    async def start_reaper(self) -> None:
        if self._reaper_task is None:
            self._reaper_stop.clear()
            self._reaper_task = asyncio.create_task(self._reap_loop())

    async def stop_reaper(self) -> None:
        if self._reaper_task is not None:
            self._reaper_stop.set()
            self._reaper_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._reaper_task
            self._reaper_task = None

    async def _reap_loop(self) -> None:
        try:
            while not self._reaper_stop.is_set():
                await asyncio.wait_for(
                    self._reaper_stop.wait(), timeout=self.settings.reap_interval
                )
        except asyncio.TimeoutError:
            pass
        while not self._reaper_stop.is_set():
            try:
                await self.reap_once()
            except Exception:  # pragma: no cover - 防御性日志
                logger.exception("租约回收出错")
            try:
                await asyncio.wait_for(
                    self._reaper_stop.wait(), timeout=self.settings.reap_interval
                )
            except asyncio.TimeoutError:
                continue
            break

    async def reap_once(self) -> list[str]:
        """扫描并清除所有过期租约；若涉及当前组员则先使整轮失效。"""
        async with self._lock:
            now = self._time()
            expired = [inst for inst in self._instances.values() if inst.expires_at <= now]
            if not expired:
                return []

            # 组员过期：当前轮立即失效（一次失效覆盖所有同时过期的组员）
            if (
                self.active_round is not None
                and any(inst.member_of == self.active_round.round_id for inst in expired)
            ):
                self._invalidate_round_locked("member_lease_expired")

            expired_ids: list[str] = []
            for inst in list(expired):
                # _invalidate_round_locked 不会删除实例记录，这里统一清除
                if inst.instance_id in self._instances:
                    expired_ids.append(inst.instance_id)
                    self._purge_instance_locked(inst)
                    waiter = self._waiters.pop(inst.lease_id, None)
                    if waiter is not None:
                        self._fail_waiter(waiter, LeaseExpired("租约已过期，等组请求终止"))
            logger.info("回收过期租约: %s", expired_ids)
            return expired_ids

    # ------------------------------------------------------------------ #
    # 内部辅助（调用方须持有 _lock）
    # ------------------------------------------------------------------ #
    def _lease_payload(self, inst: Instance) -> dict:
        return {
            "instance_id": inst.instance_id,
            "address": inst.address,
            "lease_id": inst.lease_id,
            "lease_ttl": self.settings.lease_ttl,
            "expires_in": max(0.0, inst.expires_at - self._time()),
            "state": inst.state,
            "member_of": inst.member_of,
            "last_round_id": inst.last_round_id,
            "must_exit": inst.state == "pending_exit",
        }

    def _resolve_waiter(self, waiter: _Waiter, result: dict) -> None:
        if not waiter.future.done():
            waiter.future.set_result(result)

    def _fail_waiter(self, waiter: _Waiter, exc: Exception) -> None:
        if not waiter.future.done():
            waiter.future.set_exception(exc)

    def _purge_instance_locked(self, inst: Instance) -> None:
        self._instances.pop(inst.instance_id, None)
        self._lease_index.pop(inst.lease_id, None)

    async def _resolve_lease(self, lease_id: str) -> Instance:
        """校验 lease_id 并确认租约仍有效，否则抛 410。"""
        instance_id = self._lease_index.get(lease_id)
        if instance_id is None:
            raise InvalidLease("lease_id 不存在：可能已过期被清除，请重新报到")
        inst = self._instances[instance_id]
        if inst.expires_at <= self._time():
            # 正常由 reaper 清除；此处兜底处理临界过期
            self._purge_instance_locked(inst)
            waiter = self._waiters.pop(lease_id, None)
            if waiter is not None:
                self._fail_waiter(waiter, LeaseExpired("租约已过期，等组请求终止"))
            raise LeaseExpired("租约已过期，请重新报到")
        return inst

    def _maybe_form_round_locked(self) -> Optional[Round]:
        """候补池有效实例凑齐 world_size 时开新轮。"""
        if self.active_round is not None:
            return None
        candidates = sorted(
            (inst for inst in self._instances.values() if inst.state == "standby"),
            key=lambda inst: inst.instance_id,
        )
        if len(candidates) < self.settings.world_size:
            return None

        chosen = candidates[: self.settings.world_size]
        round_id = self.next_round_id
        self.next_round_id += 1
        round_ = Round(round_id=round_id, members=chosen, created_at=self._time())
        for rank, inst in enumerate(chosen):
            inst.state = "member"
            inst.member_of = round_id
            inst.last_round_id = round_id
        self.active_round = round_
        logger.info(
            "新轮次 %d 组成: %s",
            round_id,
            [m.instance_id for m in chosen],
        )

        # 唤醒入选成员挂起的等组请求；未入选的候补继续挂起
        for inst in chosen:
            waiter = self._waiters.pop(inst.lease_id, None)
            if waiter is not None:
                self._resolve_waiter(
                    waiter,
                    {"event": "joined", "group": round_.payload()},
                )
        return round_

    def _invalidate_round_locked(self, reason: str) -> None:
        """当前轮失效：组员转 pending_exit，其挂起请求收到 reset。"""
        round_ = self.active_round
        if round_ is None:
            return
        self.active_round = None
        logger.warning("轮次 %d 失效（原因: %s）", round_.round_id, reason)
        for inst in round_.members:
            # 过期记录可能已被 reap 流程摘除，需判存在
            if inst.instance_id not in self._instances:
                continue
            inst.state = "pending_exit"
            inst.member_of = None
            inst.last_round_id = round_.round_id
            waiter = self._waiters.pop(inst.lease_id, None)
            if waiter is not None:
                self._resolve_waiter(
                    waiter,
                    {
                        "event": "reset",
                        "round_id": round_.round_id,
                        "reason": reason,
                        "message": "旧轮次已失效，请退出旧组后调用 leave 再重新申请",
                    },
                )

    # ------------------------------------------------------------------ #
    # 对外操作
    # ------------------------------------------------------------------ #
    async def checkin(self, instance_id: str, address: str) -> dict:
        """进程报到。租约有效时重复报到原样返回（沿用原租约，不续租）。"""
        async with self._lock:
            existing = self._instances.get(instance_id)
            if existing is not None and existing.expires_at > self._time():
                # 在线重复报到：沿用原租约
                return {"event": "renewed_existing", **self._lease_payload(existing)}

            if existing is not None:
                # 记录残留但已过期（理论上 reaper 已清），先彻底摘除
                stale_waiter = self._waiters.pop(existing.lease_id, None)
                self._purge_instance_locked(existing)
                if stale_waiter is not None:
                    self._fail_waiter(stale_waiter, LeaseExpired("租约已过期，等组请求终止"))

            lease_id = uuid.uuid4().hex
            inst = Instance(
                instance_id=instance_id,
                address=address,
                lease_id=lease_id,
                expires_at=self._time() + self.settings.lease_ttl,
            )
            self._instances[instance_id] = inst
            self._lease_index[lease_id] = instance_id
            logger.info("实例报到: %s @ %s lease=%s", instance_id, address, lease_id)

            formed = self._maybe_form_round_locked()
            return {
                "event": "registered",
                **self._lease_payload(inst),
                "group": formed.payload() if formed is not None and inst in formed.members else None,
            }

    async def renew(self, lease_id: str) -> dict:
        """续租。迟到的续租（租约已过期）返回 410，不能恢复旧租约。"""
        async with self._lock:
            inst = await self._resolve_lease(lease_id)
            inst.expires_at = self._time() + self.settings.lease_ttl
            payload = self._lease_payload(inst)
            if inst.state == "pending_exit":
                payload["event"] = "reset"
                payload["message"] = "旧轮次已失效，请退出旧组后调用 leave 再重新申请"
            else:
                payload["event"] = "renewed"
            if self.active_round is not None and inst.member_of == self.active_round.round_id:
                payload["group"] = self.active_round.payload()
            return payload

    async def leave(self, lease_id: str) -> dict:
        """退出旧组。只有 pending_exit 的组员需要/允许调用。"""
        async with self._lock:
            inst = await self._resolve_lease(lease_id)
            if inst.state == "member":
                raise InvalidState("当前仍是有效轮次的组员，不能自行退出（等租约失效或轮次结束）")
            if inst.state == "standby":
                raise InvalidState("当前不属于任何轮次，无需退出")
            # pending_exit -> 回到候补池，重新参与新一轮分组
            inst.state = "standby"
            inst.member_of = None
            formed = self._maybe_form_round_locked()
            return {
                "event": "left",
                **self._lease_payload(inst),
                "group": formed.payload()
                if formed is not None and inst in formed.members
                else None,
            }

    async def wait_for_group(
        self,
        lease_id: str,
        last_round_id: Optional[int],
        timeout: float,
    ) -> dict:
        """等组长轮询。

        立即返回的情形：已是当前轮组员 / 候补池刚好凑齐开新轮。
        挂起的情形：组存活时的新到进程（候补）、人数不足时。
        拒绝的情形：引用了已失效旧轮的迟到请求、pending_exit 未退出、
        已有一个挂起请求。
        """
        loop = asyncio.get_running_loop()
        async with self._lock:
            inst = await self._resolve_lease(lease_id)

            if inst.state == "pending_exit":
                raise InvalidState("旧轮次已失效，请先调用 leave 退出旧组后再申请")
            if lease_id in self._waiters:
                raise InvalidState("该租约已有一个挂起的等组请求")
            if last_round_id is not None and last_round_id >= self.next_round_id:
                raise StaleRound(f"未知的轮次号 {last_round_id}")
            if (
                self.active_round is not None
                and last_round_id is not None
                and last_round_id != self.active_round.round_id
            ):
                # 旧轮的迟到分组请求：拒绝，不计入新轮
                raise StaleRound(
                    f"轮次 {last_round_id} 已失效，当前轮次为 "
                    f"{self.active_round.round_id}，请 leave 后重新申请"
                )

            # 已是当前轮组员：直接回当前组信息
            if (
                self.active_round is not None
                and inst.member_of == self.active_round.round_id
            ):
                return {"event": "joined", "group": self.active_round.payload()}

            # 尝试即时成组
            formed = self._maybe_form_round_locked()
            if formed is not None and inst in formed.members:
                return {"event": "joined", "group": formed.payload()}

            waiter = _Waiter(
                lease_id=lease_id,
                last_round_id=last_round_id,
                loop=loop,
            )
            self._waiters[lease_id] = waiter
            future = waiter.future

        try:
            return await asyncio.wait_for(future, timeout=timeout)
        except asyncio.TimeoutError:
            async with self._lock:
                # 成组与超时可能竞态：若已被 resolve 则直接取结果
                if lease_id not in self._waiters and future.done():
                    return future.result()
            raise WaitTimeout(f"等待 {timeout}s 后仍未组成新轮次")
        finally:
            # 客户端断连（CancelledError）或超时后，确保挂起记录被清理
            async with self._lock:
                self._waiters.pop(lease_id, None)

    # ------------------------------------------------------------------ #
    # 观测
    # ------------------------------------------------------------------ #
    def snapshot(self) -> dict:
        now = self._time()
        return {
            "world_size": self.settings.world_size,
            "lease_ttl": self.settings.lease_ttl,
            "next_round_id": self.next_round_id,
            "active_round": self.active_round.payload() if self.active_round else None,
            "instances": [
                {
                    **self._lease_payload(inst),
                    "expired": inst.expires_at <= now,
                }
                for inst in sorted(self._instances.values(), key=lambda i: i.instance_id)
            ],
            "waiting_lease_ids": list(self._waiters.keys()),
        }
