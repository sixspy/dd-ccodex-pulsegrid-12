"""接收序列与未确认积压窗口。模 32768，k 帧未见到 S 则不再收 I。"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone

MOD = 32768


def _stamp() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _stamp_fine() -> str:
    # 积压最老帧锚点需要亚秒精度，避免短时限下整秒截断造成边界抖动。
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


@dataclass
class WindowDecision:
    ok: bool
    reason: str
    detail: str


class SeqWindow:
    def __init__(self, expected_ns: int, unacked: int, last_nr: int, phase: str, k_max: int = 12, w_max: int = 8):
        self.expected_ns = expected_ns % MOD
        self.unacked = unacked
        self.last_nr = last_nr % MOD
        self.phase = phase or "传输中"
        self.k_max = k_max
        self.w_max = w_max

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
        return WindowDecision(True, "", "")

    def observe_s(self, nr: int) -> WindowDecision:
        self.last_nr = nr % MOD
        self.unacked = 0
        return WindowDecision(True, "", "")

    def observe_u(self, uname: str) -> WindowDecision:
        if uname in {"STARTDT_ACT", "STARTDT_CON"}:
            self.phase = "传输中"
        elif uname in {"STOPDT_ACT", "STOPDT_CON"}:
            self.phase = "停传"
            self.unacked = 0
        return WindowDecision(True, "", "")

    def snapshot(self) -> dict:
        return {
            "expected_ns": self.expected_ns,
            "unacked": self.unacked,
            "last_nr": self.last_nr,
            "phase": self.phase,
            "k_max": self.k_max,
            "w_max": self.w_max,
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
    dirty: bool = False
    # PG-BACK-12：当前未确认积压队列最老一帧的入队时刻（UTC 戳）。
    oldest_pending_at: str = ""
    # 本次积压清空的来源（S_ACK / STARTDT / STOPDT / OPERATOR），供片段收口。
    last_clear: str = ""
    # 仅本次批处理内累计的 BACKLOG_TIMEOUT 改道帧数（不入库，由片段计数落账）。
    timeout_diverted: int = 0

    def _touch(self) -> None:
        self.last_seen = _stamp()
        self.dirty = True

    def _mark_backlog_started(self, was_empty: bool) -> None:
        if was_empty and not self.oldest_pending_at:
            self.oldest_pending_at = _stamp_fine()

    def accept_i(self, ns: int, nr: int, badge: str) -> WindowDecision:
        if self.holder and badge and self.holder != badge and self.window.unacked > 0:
            return WindowDecision(False, "DUAL_MASTER", f"工牌{self.holder}仍占着未确认窗口")
        was_empty = self.window.unacked == 0
        decision = self.window.observe_i(ns, nr)
        if not decision.ok:
            return decision
        self._mark_backlog_started(was_empty)
        if badge:
            self.holder = badge
        self.i_frames += 1
        self._touch()
        return decision

    def note_s(self, nr: int) -> WindowDecision:
        decision = self.window.observe_s(nr)
        # S 帧 N(R) 确认后未确认积压排空，积压时限锚点清除。
        self.oldest_pending_at = ""
        self.last_clear = "S_ACK"
        self.s_frames += 1
        self._touch()
        return decision

    def note_u(self, uname: str) -> WindowDecision:
        decision = self.window.observe_u(uname)
        if uname in {"STARTDT_ACT", "STARTDT_CON"}:
            # 链路重新启动传输，旧的未确认积压不再作为在队积压计时。
            self.window.unacked = 0
            self.oldest_pending_at = ""
            self.last_clear = "STARTDT"
            self.u_startdt += 1
        elif uname in {"STOPDT_ACT", "STOPDT_CON"}:
            self.oldest_pending_at = ""
            self.last_clear = "STOPDT"
            self.u_stopdt += 1
        elif uname in {"TESTFR_ACT", "TESTFR_CON"}:
            self.u_testfr += 1
        self._touch()
        return decision

    def mark_cleared(self, reason: str = "OPERATOR") -> None:
        """值班员手动清积压：排空计数与时限锚点，但不补发、不升正式。"""
        self.window.unacked = 0
        self.oldest_pending_at = ""
        self.last_clear = reason
        self._touch()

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
            "window_state": snap["phase"],
            "oldest_pending_at": self.oldest_pending_at,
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
        )
        keys = row.keys() if hasattr(row, "keys") else []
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
            oldest_pending_at=str(row["oldest_pending_at"] or "") if "oldest_pending_at" in keys else "",
        )

    @classmethod
    def fresh(cls, common_addr: int, peer_name: str, phase: str = "传输中", k_max: int = 12, w_max: int = 8) -> "PeerSlot":
        return cls(common_addr, peer_name, SeqWindow(0, 0, 0, phase, k_max, w_max), dirty=True)
