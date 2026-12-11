"""遥测册、隔离廊、链路窗。"""

from __future__ import annotations

from fastapi import APIRouter, Depends, Query, Request

from pulsegrid.http.deps import get_principal
from pulsegrid.link.backlog_board import enrich_board
from pulsegrid.link.seq_window import PeerSlot, utc_now, utc_stamp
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
    """积压监控板。读板即核超时：挂账超限的通道当场熔断记账，绝不标成运行健康。"""
    del principal
    store = request.app.state.store
    limit_s = request.app.state.settings.backlog_timeout_s
    now = utc_now()
    with store.lock, store.transaction():
        rows = store.list_link_board()
        for row in rows:
            slot = PeerSlot.from_row(row)
            if not slot.breaker_open and slot.window.timed_out(now, limit_s):
                slot.trip_breaker(utc_stamp())
                store.save_link(slot.to_row())
        rows = store.list_link_board()
    return {"rows": enrich_board(rows, now, limit_s)}
