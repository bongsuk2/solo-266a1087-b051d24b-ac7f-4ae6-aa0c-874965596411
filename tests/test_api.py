"""HTTP 端到端测试（真实 FastAPI + 短租约 + 真实后台 reaper）。"""

from __future__ import annotations

import threading
import time

import pytest
from fastapi.testclient import TestClient

from app.config import Settings
from app.main import create_app


@pytest.fixture
def client():
    settings = Settings(
        world_size=2,
        lease_ttl=1.0,          # 短租约，便于测试真实过期
        reap_interval=0.05,
        max_wait=10.0,
        default_wait=1.0,
    )
    app = create_app(settings)
    with TestClient(app) as c:
        yield c


def _checkin(client, instance_id, address):
    resp = client.post("/checkin", json={"instance_id": instance_id, "address": address})
    assert resp.status_code == 200, resp.text
    return resp.json()


def test_healthz_and_status(client):
    assert client.get("/healthz").json() == {"status": "ok"}
    status = client.get("/status").json()
    assert status["world_size"] == 2
    assert status["active_round"] is None


def test_full_rendezvous_lifecycle_over_http(client):
    a = _checkin(client, "node-a", "10.0.0.1:7000")
    b = _checkin(client, "node-b", "10.0.0.2:7000")

    # b 报到即拿到完整轮次信息
    assert b["group"]["round_id"] == 1
    assert b["group"]["members"][0]["instance_id"] == "node-a"
    assert b["group"]["members"][0]["rank"] == 0

    # 组员等组立即返回同一轮
    resp = client.post("/wait", json={"lease_id": a["lease_id"], "last_round_id": 1})
    assert resp.status_code == 200
    assert resp.json()["group"]["round_id"] == 1

    # 续租保持租约
    resp = client.post("/renew", json={"lease_id": a["lease_id"]})
    assert resp.status_code == 200
    assert resp.json()["event"] == "renewed"

    # 重复报到沿用原租约
    again = _checkin(client, "node-a", "10.0.0.1:7000")
    assert again["lease_id"] == a["lease_id"]
    assert again["event"] == "renewed_existing"


def test_standby_long_poll_then_join(client):
    _checkin(client, "a", "a:1")
    _checkin(client, "b", "b:1")  # 轮次 1 已满
    c = _checkin(client, "c", "c:1")
    assert c["state"] == "standby"

    result: dict = {}

    def long_poll():
        result["resp"] = client.post(
            "/wait",
            json={"lease_id": c["lease_id"], "timeout": 5.0},
        )

    t = threading.Thread(target=long_poll)
    t.start()
    time.sleep(0.3)
    assert t.is_alive()  # 请求挂起中

    # 拆掉轮次 1：让 a 过期，b、c 续租保活
    time.sleep(0.6)
    b_lease = _checkin(client, "b", "b:1")["lease_id"]  # 重复报到查租约（不续租）
    c_lease = c["lease_id"]
    client.post("/renew", json={"lease_id": b_lease})
    client.post("/renew", json={"lease_id": c_lease})
    time.sleep(0.55)  # a 超过 ttl，reaper 使轮次失效
    status = client.get("/status").json()
    assert status["active_round"] is None

    renew = client.post("/renew", json={"lease_id": b_lease}).json()
    assert renew["must_exit"] is True
    client.post("/leave", json={"lease_id": b_lease})

    t.join(timeout=5)
    assert not t.is_alive()
    assert result["resp"].status_code == 200
    body = result["resp"].json()
    assert body["event"] == "joined"
    assert body["group"]["round_id"] == 2
    assert body["group"]["rank_by_instance"] == {"b": 0, "c": 1}


def test_expired_lease_renew_returns_410(client):
    a = _checkin(client, "a", "a:1")
    time.sleep(1.2)  # 超过 ttl，等 reaper 清除
    resp = client.post("/renew", json={"lease_id": a["lease_id"]})
    assert resp.status_code == 410
    assert resp.json()["error"] in {"lease_expired", "invalid_lease"}


def test_stale_round_request_rejected_over_http(client):
    _checkin(client, "a", "a:1")
    _checkin(client, "b", "b:1")
    c = _checkin(client, "c", "c:1")  # 候补
    # 引用一个不存在的轮次号
    resp = client.post(
        "/wait", json={"lease_id": c["lease_id"], "last_round_id": 42}
    )
    assert resp.status_code == 409
    assert resp.json()["error"] == "stale_round"


def test_pending_exit_cannot_wait_until_leave(client):
    _checkin(client, "a", "a:1")
    b = _checkin(client, "b", "b:1")
    time.sleep(0.6)
    # b 续租保活，a 不续租
    client.post("/renew", json={"lease_id": b["lease_id"]})
    time.sleep(0.55)  # a 过期 -> 轮次 1 失效，b 转 pending_exit
    resp = client.post(
        "/wait", json={"lease_id": b["lease_id"], "last_round_id": 1}
    )
    assert resp.status_code == 409
    assert resp.json()["error"] == "invalid_state"

    leave = client.post("/leave", json={"lease_id": b["lease_id"]})
    assert leave.status_code == 200
    assert leave.json()["state"] == "standby"


def test_wait_timeout_returns_408(client):
    a = _checkin(client, "lonely", "x:1")
    resp = client.post("/wait", json={"lease_id": a["lease_id"], "timeout": 0.2})
    assert resp.status_code == 408
    assert resp.json()["error"] == "wait_timeout"
