#!/usr/bin/env python3
"""训练进程侧的会合协议参考实现（仅依赖 Python 标准库）。

生命周期::

    checkin ──> 后台续租线程（周期 ttl/3）
      │
      └──> wait_for_group 循环
             ├─ joined       : 拿到轮次号 + 成员名单 + rank，建立通信组
             ├─ reset/409    : 旧轮失效 -> leave -> 带旧轮次号重新申请
             ├─ 408 timeout  : 继续等
             └─ 410          : 租约丢失 -> 重新 checkin

用法：
    python worker_client.py --server http://127.0.0.1:8000 \
        --instance-id worker-1 --address 10.0.0.1:7000
"""

from __future__ import annotations

import argparse
import json
import threading
import time
import urllib.error
import urllib.request
from dataclasses import dataclass
from typing import Any, Optional


class RendezvousClientError(Exception):
    def __init__(self, status: int, body: dict[str, Any]):
        super().__init__(f"HTTP {status}: {body}")
        self.status = status
        self.body = body

    @property
    def code(self) -> str:
        return str(self.body.get("error", "unknown"))


class RendezvousClient:
    def __init__(self, server: str, instance_id: str, address: str):
        self.server = server.rstrip("/")
        self.instance_id = instance_id
        self.address = address
        self.lease_id: Optional[str] = None
        self.lease_ttl = 30.0
        self.last_round_id: Optional[int] = None
        self._stop = threading.Event()
        self._renew_thread: Optional[threading.Thread] = None
        # 续租线程发现旧轮失效时置位，wait 循环据此走 leave+重新申请
        self.must_exit = threading.Event()

    # ------------------------------------------------------------------ #
    def _post(self, path: str, payload: dict[str, Any], timeout: float) -> dict[str, Any]:
        data = json.dumps(payload).encode()
        req = urllib.request.Request(
            f"{self.server}{path}",
            data=data,
            headers={"content-type": "application/json"},
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return json.loads(resp.read())
        except urllib.error.HTTPError as exc:
            raise RendezvousClientError(exc.code, json.loads(exc.read())) from None

    # ------------------------------------------------------------------ #
    def checkin(self) -> None:
        resp = self._post(
            "/checkin",
            {"instance_id": self.instance_id, "address": self.address},
            timeout=10,
        )
        self.lease_id = resp["lease_id"]
        self.lease_ttl = float(resp["lease_ttl"])
        print(f"[checkin] event={resp['event']} lease={self.lease_id[:8]}… ttl={self.lease_ttl}s")

    def renew(self) -> dict[str, Any]:
        assert self.lease_id is not None
        resp = self._post("/renew", {"lease_id": self.lease_id}, timeout=10)
        if resp.get("must_exit"):
            # 仍在线的组员从续租答复得知要退出旧组
            print(f"[renew] 服务端通知旧轮 {resp.get('last_round_id')} 已失效，需要退出")
            self.must_exit.set()
        return resp

    def leave(self) -> None:
        assert self.lease_id is not None
        resp = self._post("/leave", {"lease_id": self.lease_id}, timeout=10)
        print(f"[leave] 已退出旧组，当前状态={resp['state']}")
        self.must_exit.clear()

    def wait_for_group(self, timeout: float = 30.0) -> dict[str, Any]:
        assert self.lease_id is not None
        return self._post(
            "/wait",
            {
                "lease_id": self.lease_id,
                "last_round_id": self.last_round_id,
                "timeout": timeout,
            },
            # 长轮询：HTTP 超时比应用超时略宽
            timeout=timeout + 5,
        )

    # ------------------------------------------------------------------ #
    def _renew_loop(self) -> None:
        interval = max(1.0, self.lease_ttl / 3)
        while not self._stop.wait(interval):
            try:
                self.renew()
            except RendezvousClientError as exc:
                if exc.status == 410:
                    # 迟到续租无法恢复旧租约：重新报到拿新租约
                    print("[renew] 租约已过期（410），重新报到")
                    try:
                        self.checkin()
                    except Exception:
                        print("[renew] 重新报到失败，下轮重试")
                else:
                    print(f"[renew] 续租失败: {exc}")

    def start_keepalive(self) -> None:
        self._stop.clear()
        self._renew_thread = threading.Thread(
            target=self._renew_loop, name="lease-renew", daemon=True
        )
        self._renew_thread.start()

    def stop_keepalive(self) -> None:
        self._stop.set()

    # ------------------------------------------------------------------ #
    def join_group(self) -> dict[str, Any]:
        """阻塞直到加入一个有效轮次，返回组信息（含 rank 与固定成员名单）。"""
        while True:
            if self.must_exit.is_set():
                self.leave()
            try:
                resp = self.wait_for_group(timeout=min(self.lease_ttl, 30))
            except RendezvousClientError as exc:
                if exc.status == 408:
                    continue  # 等组超时，继续挂起
                if exc.status == 410:
                    self.checkin()  # 租约丢失，重新报到后继续等
                    continue
                if exc.status == 409 and exc.code == "invalid_state":
                    # 服务端要求先 leave
                    self.leave()
                    continue
                if exc.status == 409 and exc.code == "stale_round":
                    # 旧轮迟到请求被拒：退出旧组后重新申请
                    print(f"[wait] 迟到的旧轮请求被拒: {exc.body.get('message')}")
                    self.last_round_id = None
                    continue
                raise

            if resp["event"] == "reset":
                # 挂起期间所属旧轮失效
                self.last_round_id = resp["round_id"]
                self.must_exit.set()
                continue
            if resp["event"] == "joined":
                group = resp["group"]
                self.last_round_id = group["round_id"]
                return group
            raise RuntimeError(f"未知等组事件: {resp}")


def main() -> None:
    parser = argparse.ArgumentParser(description="会合服务参考客户端")
    parser.add_argument("--server", default="http://127.0.0.1:8000")
    parser.add_argument("--instance-id", required=True)
    parser.add_argument("--address", required=True, help="本进程通信地址，如 10.0.0.1:7000")
    parser.add_argument("--hold", type=float, default=15.0, help="入组后保持运行的秒数")
    args = parser.parse_args()

    client = RendezvousClient(args.server, args.instance_id, args.address)
    client.checkin()
    client.start_keepalive()
    try:
        group = client.join_group()
        rank = group["rank_by_instance"][args.instance_id]
        print("=" * 60)
        print(f"[{args.instance_id}] 已加入轮次 {group['round_id']}，rank={rank}")
        print(f"[{args.instance_id}] 固定成员名单:")
        for m in group["members"]:
            print(f"    rank {m['rank']}: {m['instance_id']} @ {m['address']}")
        print("=" * 60)
        # 真实训练中：此处用成员名单建立 NCCL/gRPC 通信组并开始训练
        time.sleep(args.hold)
        print(f"[{args.instance_id}] 演示结束")
    finally:
        client.stop_keepalive()


if __name__ == "__main__":
    main()
