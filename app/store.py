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
import inspect
import json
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


class GroupPreparationFailed(RendezvousError):
    """续租答复所需的组名单生成失败；本次续租不生效，客户端可直接重试。"""

    status_code = 503
    code = "group_prepare_failed"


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
class _PreparedGroup:
    """一轮只生成一份的组答复：已构造的名单 + 已编码的 JSON 字节。

    ``payload`` 供等组 / 报到 / 退出等接口复用；``encoded`` 专供续租答复
    直接拼装 JSON 正文，避免每个组员续租时重复序列化整份名单。
    """

    round_id: int
    payload: dict
    encoded: bytes


def _build_group_payload(round_id: int, entries: list[tuple[str, str]]) -> dict:
    """构造一份组名单（纯函数，便于放到线程执行）。"""
    return {
        "round_id": round_id,
        "rank_by_instance": {
            instance_id: rank for rank, (instance_id, _) in enumerate(entries)
        },
        "members": [
            {"instance_id": instance_id, "address": address, "rank": rank}
            for rank, (instance_id, address) in enumerate(entries)
        ],
        "world_size": len(entries),
    }


def _encode_json(value: dict) -> bytes:
    return json.dumps(
        value, ensure_ascii=False, allow_nan=False, separators=(",", ":")
    ).encode("utf-8")


def _prepare_group_sync(round_id: int, entries: list[tuple[str, str]]) -> "_PreparedGroup":
    payload = _build_group_payload(round_id, entries)
    return _PreparedGroup(
        round_id=round_id,
        payload=payload,
        encoded=_encode_json(payload),
    )


async def _prepare_group(
    round_id: int, entries: list[tuple[str, str]]
) -> "_PreparedGroup":
    """构造并编码一份组名单。

    放到线程池执行，避免大名单的构造/编码长时间占用事件循环；整轮只会
    调用一次，同一轮内所有续租共享这一结果。测试可替换本函数以注入慢速
    或失败的名单生成。
    """
    return await asyncio.to_thread(_prepare_group_sync, round_id, entries)


async def _prepare_group_shared(
    round_id: int, entries: list[tuple[str, str]]
) -> "_PreparedGroup":
    """兼容同步/异步的名单生成实现。

    默认 ``_prepare_group`` 是协程；若测试把它替换成同步函数（便于注入
    慢速或失败），这里也能正确等待其返回值。
    """
    result = _prepare_group(round_id, entries)
    if inspect.isawaitable(result):
        return await result
    return result


def _consume_task_result(task: "asyncio.Task") -> None:
    """取走共享名单生成任务的异常，避免无人等待时出现 “never retrieved” 告警。"""
    if not task.cancelled():
        task.exception()


class RenewResult(dict):
    """续租响应：既可当普通字典访问（字段与原 JSON 完全一致），
    也可直接作为 HTTP 正文写回。

    ``body`` 里的完整名单直接取自本轮那份预编码字节，避免每个组员续租时
    重新序列化整份名单；其余租约字段仍按请求各自计算。
    """

    __slots__ = ("body",)

    def __init__(self, payload: dict, body: bytes) -> None:
        super().__init__(payload)
        self.body = body


def _encode_with_group(base: dict, group_encoded: bytes) -> bytes:
    """把已编码的组名单拼接到小体量的租约字段后面，不重复序列化名单。"""
    head = _encode_json(base)
    # base 至少含 event/lease 等字段，去掉收尾的右花括号后插入 group 字段
    return head[:-1] + b',"group":' + group_encoded + b"}"


@dataclass
class Round:
    round_id: int
    members: list[Instance]
    created_at: float
    #: 本轮唯一的一份组答复缓存（懒生成，轮次失效后随 Round 一起丢弃）
    prepared: Optional[_PreparedGroup] = field(default=None, repr=False, compare=False)
    #: 正在进行的组名单生成任务，同一轮内的并发续租共享同一次生成
    prepare_task: Optional[asyncio.Task] = field(default=None, repr=False, compare=False)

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

    def member_entries(self) -> list[tuple[str, str]]:
        """成员身份快照，供线程内构造名单时使用，避免并发读到半更新状态。"""
        return [(m.instance_id, m.address) for m in self.members]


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

    async def renew(self, lease_id: str) -> RenewResult:
        """续租。

        组员续租需要返回完整名单。名单的构造与编码按“每轮一份”缓存：
        同一轮的并发续租共享同一次生成，后续续租直接复用已编码字节，
        避免每个组员各自构造/编码一遍整份名单。

        * 名单生成期间（可能较慢）不持有状态锁，候补报到、其它续租、
          过期租约回收都不会被阻塞；
        * 答复按“当前状态”处理：名单已失效、或生成期间轮次失效，均按
          最新状态回落（失效轮次不得作为有效组返回）；
        * 名单生成失败返回可重试的 503，且本次请求不延长租约。
        """
        # 阶段一：校验租约，确定所属轮次，命中缓存或启动/接入本轮唯一
        # 的名单生成任务；随后释放锁等待生成结果。
        async with self._lock:
            inst = await self._resolve_lease(lease_id)
            round_ = self._active_round_of_member_locked(inst)
            prepared: Optional[_PreparedGroup] = None
            task: Optional[asyncio.Task] = None
            if round_ is not None:
                prepared = round_.prepared
                if prepared is None:
                    task = self._shared_prepare_task_locked(round_)

        if task is not None:
            try:
                prepared = await asyncio.shield(task)
            except Exception:
                logger.exception("轮次 %d 组名单生成失败", round_.round_id)
                async with self._lock:
                    if round_.prepare_task is task:
                        round_.prepare_task = None
                    # 生成失败：若期间租约已到期则按当前状态返回 410（租约
                    # 不可恢复）；否则返回可重试的 503，且本次不延长租约。
                    await self._resolve_lease(lease_id)
                raise GroupPreparationFailed(
                    "生成组名单失败，请稍后重试本次续租"
                ) from None

        # 阶段二：按当前状态生成答复（可能已过期或轮次已失效）。
        async with self._lock:
            inst = await self._resolve_lease(lease_id)
            group: Optional[_PreparedGroup] = None
            current = self._active_round_of_member_locked(inst)
            if current is not None:
                if current.round_id == round_.round_id:
                    group = current.prepared or prepared
                else:
                    # 准备期间该实例已进入另一有效轮次（极罕见）：只复用新轮
                    # 已有缓存；尚未生成则本次不带 group，绝不回退到旧轮名单。
                    group = current.prepared
            return self._renew_response_locked(inst, group)

    def _active_round_of_member_locked(self, inst: Instance) -> Optional[Round]:
        """返回该实例当前所属的有效轮次；不属于任何有效轮则返回 None。"""
        round_ = self.active_round
        if round_ is None or inst.member_of != round_.round_id:
            return None
        return round_

    def _shared_prepare_task_locked(self, round_: Round) -> asyncio.Task:
        """登记/复用本轮唯一的名单生成任务（调用方须持有 ``_lock``）。

        任务完成后把结果写回 ``round_.prepared``，同一轮的所有续租请求
        都等待并复用这一份结果，因此构造与编码各只发生一次。
        """
        task = round_.prepare_task
        if task is not None and not task.done():
            return task

        entries = round_.member_entries()

        async def _run() -> _PreparedGroup:
            prepared = await _prepare_group_shared(round_.round_id, entries)
            round_.prepared = prepared
            return prepared

        task = asyncio.create_task(_run())
        task.add_done_callback(_consume_task_result)
        round_.prepare_task = task
        return task

    def _renew_response_locked(
        self, inst: Instance, group: Optional[_PreparedGroup]
    ) -> RenewResult:
        """按当前实例状态组装续租答复，并延长租约（调用方须持有锁）。"""
        inst.expires_at = self._time() + self.settings.lease_ttl
        base = self._lease_payload(inst)
        if inst.state == "pending_exit":
            base["event"] = "reset"
            base["message"] = "旧轮次已失效，请退出旧组后调用 leave 再重新申请"
        else:
            base["event"] = "renewed"

        if group is None:
            return RenewResult(base, _encode_json(base))

        payload = {**base, "group": group.payload}
        return RenewResult(payload, _encode_with_group(base, group.encoded))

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
