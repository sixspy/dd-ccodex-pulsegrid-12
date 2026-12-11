"""接收序列与未确认积压窗口。模 32768，k 帧未见到 S 则不再收 I。

积压窗带当班时限：未确认 I 帧从 0 变正的那一刻开始计时，S 帧或 STOPDT
把积压清空才停表。积压挂账超过时限即判积压窗超时，由调度管道硬熔断。
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone

MOD = 32768


def utc_stamp() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def parse_stamp(text: str) -> datetime | None:
    if not text:
        return None
    try:
        return datetime.strptime(text, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
    except ValueError:
        return None


def backlog_timed_out(unacked: int, backlog_since: str, now: datetime, limit_s: int) -> bool:
    """未确认积压挂账超过当班时限即超时。积压为零不算超时。"""
    if unacked <= 0 or limit_s <= 0:
        return False
    started = parse_stamp(backlog_since)
    if started is None:
        return False
    return (now - started).total_seconds() >= limit_s


def backlog_age_s(backlog_since: str, now: datetime) -> float | None:
    started = parse_stamp(backlog_since)
    if started is None:
        return None
    return max(0.0, (now - started).total_seconds())


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


@dataclass
class WindowDecision:
    ok: bool
    reason: str
    detail: str


class SeqWindow:
    def __init__(
        self,
        expected_ns: int,
        unacked: int,
        last_nr: int,
        phase: str,
        k_max: int = 12,
        w_max: int = 8,
        backlog_since: str = "",
    ):
        self.expected_ns = expected_ns % MOD
        self.unacked = unacked
        self.last_nr = last_nr % MOD
        self.phase = phase or "传输中"
        self.k_max = k_max
        self.w_max = w_max
        self.backlog_since = backlog_since

    def _open_backlog(self) -> None:
        if self.unacked == 1 and not self.backlog_since:
            self.backlog_since = utc_stamp()

    def _close_backlog(self) -> None:
        self.backlog_since = ""

    def observe_i(self, ns: int, nr: int) -> WindowDecision:
        if self.phase == "停传":
            return WindowDecision(False, "LINK_STOPPED", "链路处于停传，I帧不入册")
        if self.unacked >= self.k_max:
            return WindowDecision(False, "BACKLOG", f"未确认I帧已达{self.unacked}，窗口k为{self.k_max}")
        got = ns % MOD
        if got != self.expected_ns:
            previous = (self.expected_ns - 1) % MOD
            if got == previous:
                return WindowDecision(False, "SEQ_DUP", f"序列{got}与上一帧重复")
            return WindowDecision(False, "SEQ_GAP", f"期望序列{self.expected_ns}，实收{got}")
        self.expected_ns = (got + 1) % MOD
        self.last_nr = nr % MOD
        self.unacked += 1
        self._open_backlog()
        return WindowDecision(True, "", "")

    def observe_s(self, nr: int) -> WindowDecision:
        self.last_nr = nr % MOD
        self.unacked = 0
        self._close_backlog()
        return WindowDecision(True, "", "")

    def observe_u(self, uname: str) -> WindowDecision:
        if uname in {"STARTDT_ACT", "STARTDT_CON"}:
            self.phase = "传输中"
        elif uname in {"STOPDT_ACT", "STOPDT_CON"}:
            self.phase = "停传"
            self.unacked = 0
            self._close_backlog()
        return WindowDecision(True, "", "")

    def timed_out(self, now: datetime, limit_s: int) -> bool:
        return backlog_timed_out(self.unacked, self.backlog_since, now, limit_s)

    def snapshot(self) -> dict:
        return {
            "expected_ns": self.expected_ns,
            "unacked": self.unacked,
            "last_nr": self.last_nr,
            "phase": self.phase,
            "k_max": self.k_max,
            "w_max": self.w_max,
            "backlog_since": self.backlog_since,
        }


@dataclass
class PeerSlot:
    common_addr: int
    peer_name: str
    window: SeqWindow
    u_startdt: int = 0
    u_stopdt: int = 0
    u_testfr: int = 0
    s_frames: int = 0
    i_frames: int = 0
    holder: str = ""
    last_seen: str = ""
    breaker_open: bool = False
    breaker_since: str = ""
    discarded: int = 0
    dirty: bool = False

    def _touch(self) -> None:
        self.last_seen = utc_stamp()
        self.dirty = True

    def trip_breaker(self, stamp: str | None = None) -> None:
        if self.breaker_open:
            return
        self.breaker_open = True
        self.breaker_since = stamp or utc_stamp()
        self._touch()

    def reset_breaker(self) -> None:
        if not self.breaker_open:
            return
        self.breaker_open = False
        self.breaker_since = ""
        self._touch()

    def note_discarded(self) -> None:
        self.discarded += 1
        self._touch()

    def _drain_check(self) -> None:
        if self.window.unacked == 0:
            self.reset_breaker()

    def accept_i(self, ns: int, nr: int, badge: str) -> WindowDecision:
        if self.holder and badge and self.holder != badge and self.window.unacked > 0:
            return WindowDecision(False, "DUAL_MASTER", f"工牌{self.holder}仍占着未确认窗口")
        decision = self.window.observe_i(ns, nr)
        if not decision.ok:
            return decision
        if badge:
            self.holder = badge
        self.i_frames += 1
        self._touch()
        return decision

    def note_s(self, nr: int) -> WindowDecision:
        decision = self.window.observe_s(nr)
        self.s_frames += 1
        self._drain_check()
        self._touch()
        return decision

    def note_u(self, uname: str) -> WindowDecision:
        decision = self.window.observe_u(uname)
        if uname.startswith("STARTDT"):
            self.u_startdt += 1
        elif uname.startswith("STOPDT"):
            self.u_stopdt += 1
        elif uname.startswith("TESTFR"):
            self.u_testfr += 1
        self._drain_check()
        self._touch()
        return decision

    def to_row(self) -> dict:
        snap = self.window.snapshot()
        return {
            "common_addr": self.common_addr,
            "peer_name": self.peer_name,
            "expected_ns": snap["expected_ns"],
            "unacked": snap["unacked"],
            "last_nr": snap["last_nr"],
            "phase": snap["phase"],
            "k_max": snap["k_max"],
            "w_max": snap["w_max"],
            "u_startdt": self.u_startdt,
            "u_stopdt": self.u_stopdt,
            "u_testfr": self.u_testfr,
            "s_frames": self.s_frames,
            "i_frames": self.i_frames,
            "holder_badge": self.holder,
            "last_seen": self.last_seen,
            "window_state": "积压超时熔断" if self.breaker_open else snap["phase"],
            "backlog_since": snap["backlog_since"],
            "breaker_state": "熔断" if self.breaker_open else "闭合",
            "breaker_since": self.breaker_since,
            "discarded": self.discarded,
        }

    @classmethod
    def from_row(cls, row: dict) -> "PeerSlot":
        window = SeqWindow(
            expected_ns=int(row["expected_ns"]),
            unacked=int(row["unacked"]),
            last_nr=int(row["last_nr"]),
            phase=str(row["phase"]),
            k_max=int(row["k_max"]),
            w_max=int(row["w_max"]),
            backlog_since=str(row.get("backlog_since") or ""),
        )
        return cls(
            common_addr=int(row["common_addr"]),
            peer_name=str(row["peer_name"]),
            window=window,
            u_startdt=int(row["u_startdt"]),
            u_stopdt=int(row["u_stopdt"]),
            u_testfr=int(row["u_testfr"]),
            s_frames=int(row["s_frames"]),
            i_frames=int(row["i_frames"]),
            holder=str(row["holder_badge"] or ""),
            last_seen=str(row["last_seen"] or ""),
            breaker_open=str(row.get("breaker_state") or "闭合") == "熔断",
            breaker_since=str(row.get("breaker_since") or ""),
            discarded=int(row.get("discarded") or 0),
        )

    @classmethod
    def fresh(cls, common_addr: int, peer_name: str, phase: str = "传输中", k_max: int = 12, w_max: int = 8) -> "PeerSlot":
        return cls(common_addr, peer_name, SeqWindow(0, 0, 0, phase, k_max, w_max), dirty=True)
