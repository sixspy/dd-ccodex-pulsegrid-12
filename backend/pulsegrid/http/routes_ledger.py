"""遥测册、隔离廊、链路窗，以及 PG-BACK-12 齐套灯/积压监控板口径。"""

from __future__ import annotations

from fastapi import APIRouter, Depends, HTTPException, Query, Request
from pydantic import BaseModel, Field

from pulsegrid.http.deps import get_principal
from pulsegrid.security.hmac_session import Principal

router = APIRouter()


@router.get("/telemetry")
def telemetry(
    request: Request,
    bay: str = "",
    limit: int = Query(default=200, ge=1, le=500),
    principal: Principal = Depends(get_principal),
) -> dict:
    del principal
    return {"rows": request.app.state.store.list_telemetry(limit=limit, bay=bay.strip())}


@router.get("/quarantine")
def quarantine(
    request: Request,
    limit: int = Query(default=200, ge=1, le=500),
    principal: Principal = Depends(get_principal),
) -> dict:
    del principal
    return {"rows": request.app.state.store.list_quarantine(limit=limit)}


@router.get("/link-board")
def link_board(request: Request, principal: Principal = Depends(get_principal)) -> dict:
    del principal
    # 复用 PG-BACK-12 同一份判定：在原 link_counters 行上附加 timed_out /
    # health_code / health_text / age_seconds 等积压面字段（纯增量，旧字段不变）。
    return {"rows": request.app.state.pipeline.board()["rows"]}


@router.get("/backlog-board")
def backlog_board(request: Request, principal: Principal = Depends(get_principal)) -> dict:
    """积压监控板：每条链路的积压深度、最老等待、时限与健康判定。"""
    del principal
    return request.app.state.pipeline.board()


@router.get("/backlog")
def backlog_board_alias(request: Request, principal: Principal = Depends(get_principal)) -> dict:
    """/backlog 为 /backlog-board 的稳定别名。"""
    del principal
    return request.app.state.pipeline.board()


@router.get("/suite")
def suite(request: Request, principal: Principal = Depends(get_principal)) -> dict:
    """齐套状态灯的唯一口径来源：lamp=green|off，附带三面同一份判定。"""
    del principal
    return request.app.state.pipeline.suite()


@router.get("/completeness")
def completeness(request: Request, principal: Principal = Depends(get_principal)) -> dict:
    """齐套灯别名。"""
    del principal
    return request.app.state.pipeline.suite()


class BacklogClearBody(BaseModel):
    common_addr: int = Field(ge=0, le=65535)


@router.post("/backlog/clear")
def backlog_clear(
    body: BacklogClearBody,
    request: Request,
    principal: Principal = Depends(get_principal),
) -> dict:
    """值班员清空积压：关片段、熄灯条件解除（不补发、不升正式）。"""
    try:
        return request.app.state.pipeline.clear_backlog(
            common_addr=body.common_addr, badge=principal.badge
        )
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=str(exc).strip("'")) from exc


class BacklogScenarioBody(BaseModel):
    scenario: str = Field(default="PG-BACK-12", min_length=1, max_length=40)
    common_addr: int = Field(default=11, ge=0, le=65535)
    age_seconds: int | None = Field(default=None, ge=0, le=10**7)
    unacked: int | None = Field(default=None, ge=0, le=10**6)


@router.post("/backlog/scenario")
def backlog_scenario(
    body: BacklogScenarioBody,
    request: Request,
    principal: Principal = Depends(get_principal),
) -> dict:
    """注入现场场景 PG-BACK-12：把指定链路置为积压越过当班时限。

    这是调度台自带的场景复现/训练入口，与真实入流共用同一套判定与收口，
    不是旁路：注入后并发入流仍走 Dispatcher 入册锁与乙口径闸。
    """
    if body.scenario != "PG-BACK-12":
        raise HTTPException(status_code=400, detail=f"未知现场场景：{body.scenario}")
    try:
        return request.app.state.pipeline.arm_scenario(
            common_addr=body.common_addr,
            age_seconds=body.age_seconds,
            unacked=body.unacked,
            badge=principal.badge,
        )
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=str(exc).strip("'")) from exc
