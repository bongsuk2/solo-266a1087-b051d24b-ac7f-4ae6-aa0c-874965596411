"""请求/响应模型。"""

from __future__ import annotations

from typing import Optional

from pydantic import BaseModel, Field


class CheckinRequest(BaseModel):
    instance_id: str = Field(min_length=1, max_length=256, description="实例号（进程唯一标识）")
    address: str = Field(min_length=1, max_length=512, description="通信地址，如 host:port 或 URL")


class RenewRequest(BaseModel):
    lease_id: str = Field(min_length=1, description="报到时签发的租约 ID")


class LeaveRequest(BaseModel):
    lease_id: str = Field(min_length=1, description="报到时签发的租约 ID")


class WaitRequest(BaseModel):
    lease_id: str = Field(min_length=1, description="报到时签发的租约 ID")
    last_round_id: Optional[int] = Field(
        default=None,
        description="本进程最近所知的轮次号；首次申请留空，重连时如实填写用于 fencing",
    )
    timeout: Optional[float] = Field(
        default=None,
        ge=0.1,
        description="长轮询等待秒数；缺省用服务端默认值，受 RENDEZVOUS_MAX_WAIT 上限约束",
    )
