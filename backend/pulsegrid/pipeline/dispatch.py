"""分阶段管道：入箱 → 校验 → 遥测册或隔离廊。链路帧只拨计数。

PG-BACK-12 选定乙路径（隔离廊口径）：积压超时窗口内的 I 帧在序列窗口
裁决之前先过积压时限闸，一律改道隔离廊（BACKLOG_TIMEOUT），绝不进遥测册；
入册全程持进程内入册锁，保证两路超时流并发冲击时只有一条收口路径。
"""

from __future__ import annotations

import threading
from datetime import timedelta

from pulsegrid.asdu.cot_book import cot_fits
from pulsegrid.asdu.decode import AsduView, decode_asdu
from pulsegrid.asdu.measurand import ENGINEERING_TYPES
from pulsegrid.asdu.type_catalog import TypeCatalog
from pulsegrid.link.apci import parse_apci
from pulsegrid.link.backlog import (
    BACKLOG_TIMEOUT,
    build_board,
    build_suite,
    evaluate_backlog,
    stamp_of,
    utc_now,
)
from pulsegrid.link.seq_window import PeerSlot
from pulsegrid.pipeline.hexbody import FrameSlice, HexSyntax, ca_hint, parse_hex, split_apdu
from pulsegrid.pipeline.reasons import explain
from pulsegrid.pipeline.verdict import FrameVerdict
from pulsegrid.store.sqlite_store import SqliteStore
from pulsegrid.yard.catalog import Point, YardBook, kind_accepts


def _blend_limit(point: Point, type_id: int, numeric: float | None, quality: str) -> str:
    if numeric is None or type_id not in ENGINEERING_TYPES:
        return quality
    extra = ""
    if point.low is not None and numeric < point.low:
        extra = "越下限"
    elif point.high is not None and numeric > point.high:
        extra = "越上限"
    if not extra:
        return quality
    if not quality or quality == "正常":
        return extra
    return f"{quality}、{extra}"


class Dispatcher:
    def __init__(
        self,
        store: SqliteStore,
        yard: YardBook,
        catalog: TypeCatalog,
        backlog_timeout_seconds: int = 120,
    ):
        self.store = store
        self.yard = yard
        self.catalog = catalog
        # PG-BACK-12 当班积压时限（秒），可由 PULSEGRID_BACKLOG_TIMEOUT_SECONDS 调整。
        self.backlog_timeout_seconds = max(1, int(backlog_timeout_seconds))
        # 单进程入册串行闸：并发的两路超时流必须逐批过闸，杜绝同口双写正式行。
        self._ingest_lock = threading.RLock()

    def preview(self, hex_body: str, note: str, badge: str) -> dict:
        slices = self._slices(hex_body)
        slots = self._load_slots()
        verdicts = self._walk(slices, slots, badge, note)
        return {"frames": [item.to_dict() for item in verdicts]}

    def ingest(self, *, badge: str, batch_no: str, hex_body: str, note: str) -> dict:
        slices = self._slices(hex_body)
        # 锁覆盖「载槽 → 裁决 → 落账 → 拨链路 → 片段收口」整段，
        # 与共享 SQLite 连接配合，保证并发批次不会交叉判定积压状态。
        with self._ingest_lock:
            with self.store.transaction():
                slots = self._load_slots()
                verdicts = self._walk(slices, slots, badge, note)
                inbox_id = self.store.insert_inbox(batch_no, hex_body.strip(), note, len(verdicts), badge)
                ledger_rows = 0
                quarantine_rows = 0
                for item in verdicts:
                    if item.disposition == "ledger":
                        for obj in item.objects:
                            self.store.insert_telemetry(
                                {
                                    "inbox_id": inbox_id,
                                    "batch_no": batch_no,
                                    "frame_index": item.index,
                                    "type_id": item.type_id,
                                    "type_name": item.type_name,
                                    "cot": item.cot,
                                    "cot_name": item.cot_name,
                                    "common_addr": item.common_addr,
                                    "ioa": obj["ioa"],
                                    "value_text": obj["value_text"],
                                    "quality": obj["quality"],
                                    "time_tag": obj["time_tag"],
                                    "ns": item.ns if item.ns is not None else 0,
                                    "nr": item.nr if item.nr is not None else 0,
                                    "bay_code": obj.get("bay_code") or item.bay_code,
                                }
                            )
                            ledger_rows += 1
                    elif item.disposition == "quarantine":
                        self.store.insert_quarantine(
                            {
                                "inbox_id": inbox_id,
                                "batch_no": batch_no,
                                "frame_index": item.index,
                                "reason_code": item.reason_code,
                                "reason_text": item.reason_text,
                                "hex_slice": item.hex_slice,
                                "type_id": item.type_id,
                                "common_addr": item.common_addr,
                                "ioa": item.ioa,
                            }
                        )
                        quarantine_rows += 1
                for slot in slots.values():
                    if slot.dirty:
                        self.store.save_link(slot.to_row())
                self._reconcile_episodes(slots)
        return {
            "inbox_id": inbox_id,
            "batch_no": batch_no,
            "frame_count": len(verdicts),
            "ledger_rows": ledger_rows,
            "quarantine_rows": quarantine_rows,
            "frames": [item.to_dict() for item in verdicts],
            "suite": self.suite_locked(),
        }

    # ------------------------------------------------------------------
    # PG-BACK-12：积压面 / 齐套灯 / 监控板
    # ------------------------------------------------------------------

    def board(self) -> dict:
        with self._ingest_lock:
            rows = self.store.list_link_board()
            episodes = self.store.list_open_episodes()
            return build_board(rows, episodes, timeout_seconds=self.backlog_timeout_seconds)

    def suite(self) -> dict:
        with self._ingest_lock:
            return self.suite_locked()

    def suite_locked(self) -> dict:
        """调用方须已持有 _ingest_lock（ingest 收尾时直接用，避免重入死锁）。"""
        rows = self.store.list_link_board()
        episodes = self.store.list_open_episodes()
        board = build_board(rows, episodes, timeout_seconds=self.backlog_timeout_seconds)
        return build_suite(board, counts=self.store.table_counts())

    def arm_scenario(self, *, common_addr: int = 11, age_seconds: int | None = None,
                     unacked: int | None = None, badge: str = "") -> dict:
        """现场场景 PG-BACK-12 注入：把指定链路置为「积压越过当班时限」。

        不依赖真实等待：可直接把最老未确认帧锚点回拨 ``age_seconds``，
        并/或把积压深度置到 k 之上。注入后三面状态立即与真实超时一致。
        """
        with self._ingest_lock:
            with self.store.transaction():
                slots = self._load_slots()
                slot = self._slot_for(slots, int(common_addr))
                if slot is None:
                    raise KeyError(f"公共地址{common_addr}不在间隔树")
                age = int(age_seconds) if age_seconds is not None else max(self.backlog_timeout_seconds + 60, 3600)
                depth = int(unacked) if unacked is not None else max(slot.window.k_max + 1, 13)
                slot.window.unacked = depth
                slot.oldest_pending_at = stamp_of(utc_now().replace(microsecond=0) - timedelta(seconds=age))
                if badge:
                    slot.holder = badge
                slot.dirty = True
                self.store.save_link(slot.to_row())
                state = evaluate_backlog(
                    common_addr=slot.common_addr,
                    unacked=slot.window.unacked,
                    k_max=slot.window.k_max,
                    oldest_pending_at=slot.oldest_pending_at,
                    phase=slot.window.phase,
                    timeout_seconds=self.backlog_timeout_seconds,
                )
                self.store.open_backlog_episode(
                    slot.common_addr,
                    threshold_seconds=self.backlog_timeout_seconds,
                    started_at=state.crossed_at or slot.oldest_pending_at,
                    crossed_at=state.crossed_at,
                    peak_unacked=slot.window.unacked,
                    source="PG-BACK-12",
                    opened_by=badge,
                )
            return self.suite_locked()

    def clear_backlog(self, *, common_addr: int, badge: str = "") -> dict:
        """值班员清积压：排空在队计数并关闭超时片段；不补发、不升正式。"""
        with self._ingest_lock:
            with self.store.transaction():
                slots = self._load_slots()
                slot = slots.get(int(common_addr))
                if slot is None:
                    row = next((r for r in self.store.list_link_board() if int(r["common_addr"]) == int(common_addr)), None)
                    if row is None:
                        raise KeyError(f"公共地址{common_addr}不存在")
                    slot = PeerSlot.from_row(row)
                slot.mark_cleared("OPERATOR")
                if badge:
                    slot.holder = badge
                self.store.save_link(slot.to_row())
                self.store.close_backlog_episode(slot.common_addr, "OPERATOR")
            return self.suite_locked()

    def _reconcile_episodes(self, slots: dict[int, PeerSlot]) -> None:
        """按本批裁决后的槽位状态开合超时片段，并累计改道帧数。"""
        now = utc_now()
        for slot in slots.values():
            state = evaluate_backlog(
                common_addr=slot.common_addr,
                unacked=slot.window.unacked,
                k_max=slot.window.k_max,
                oldest_pending_at=slot.oldest_pending_at,
                phase=slot.window.phase,
                timeout_seconds=self.backlog_timeout_seconds,
                now=now,
            )
            open_ep = self.store.get_open_episode(slot.common_addr)
            if state.timed_out:
                ep_started = (open_ep or {}).get("started_at") or state.crossed_at or stamp_of(now)
                self.store.open_backlog_episode(
                    slot.common_addr,
                    threshold_seconds=self.backlog_timeout_seconds,
                    started_at=ep_started,
                    crossed_at=state.crossed_at,
                    peak_unacked=slot.window.unacked,
                    source="POLICY",
                )
                if slot.timeout_diverted:
                    self.store.bump_episode_diverted(slot.common_addr, slot.timeout_diverted)
            elif open_ep is not None:
                self.store.close_backlog_episode(slot.common_addr, slot.last_clear or "BACKLOG_DRAINED")

    def _backlog_gate(self, slot: PeerSlot) -> tuple[bool, str]:
        """返回 (是否超时改道, 详情)。纯读取槽位当前状态。"""
        state = evaluate_backlog(
            common_addr=slot.common_addr,
            unacked=slot.window.unacked,
            k_max=slot.window.k_max,
            oldest_pending_at=slot.oldest_pending_at,
            phase=slot.window.phase,
            timeout_seconds=self.backlog_timeout_seconds,
        )
        if not state.timed_out:
            return False, ""
        bits = []
        if state.age_timeout and state.age_seconds is not None:
            bits.append(f"最老积压已等待{state.age_seconds:.0f}s，超过当班时限{self.backlog_timeout_seconds}s")
        if state.depth_breach:
            bits.append(f"未确认积压{state.unacked}超过窗口k={state.k_max}")
        return True, "；".join(bits) or "积压窗超时"

    def _slices(self, hex_body: str) -> list[FrameSlice]:
        buf = parse_hex(hex_body)
        slices = split_apdu(buf)
        if not slices:
            raise HexSyntax("没有可切的字节")
        if len(slices) > 64:
            raise HexSyntax("单批帧数超过64")
        return slices

    def _load_slots(self) -> dict[int, PeerSlot]:
        return {int(row["common_addr"]): PeerSlot.from_row(row) for row in self.store.list_link_board()}

    def _slot_for(self, slots: dict[int, PeerSlot], common_addr: int) -> PeerSlot | None:
        if common_addr != 0 and not self.yard.has_ca(common_addr):
            return None
        if common_addr not in slots:
            if common_addr == 0:
                slots[0] = PeerSlot.fresh(0, "链路广播")
            else:
                k_max, w_max = self.yard.window_of(common_addr)
                slots[common_addr] = PeerSlot.fresh(
                    common_addr,
                    self.yard.peer_name(common_addr),
                    self.yard.phase_of(common_addr),
                    k_max,
                    w_max,
                )
        return slots[common_addr]

    def _walk(self, slices, slots, badge: str, note: str) -> list[FrameVerdict]:
        hinted = ca_hint(note)
        focus: int | None = None
        verdicts: list[FrameVerdict] = []
        for index, piece in enumerate(slices):
            hx = piece.raw.hex()
            if piece.garbage:
                verdicts.append(self._bad(index, hx, "BAD", "APCI_START", "出现无法对齐的字节"))
                continue
            if piece.broken:
                detail = "声明长度超出剩余缓冲" if piece.declared is not None else "长度字节缺失"
                verdicts.append(self._bad(index, hx, "BAD", "APCI_LEN", detail))
                continue
            apci = parse_apci(piece.raw)
            if apci.error:
                verdicts.append(self._bad(index, hx, "BAD", apci.error, ""))
                continue
            if apci.kind == "U":
                verdicts.append(self._on_u(index, hx, apci, slots, hinted, focus))
                continue
            if apci.kind == "S":
                verdicts.append(self._on_s(index, hx, apci, slots, hinted, focus))
                continue
            verdict, focus_ca = self._on_i(index, hx, apci, slots, badge)
            if focus_ca is not None:
                focus = focus_ca
            verdicts.append(verdict)
        return verdicts

    def _pick_ca(self, hinted: int | None, focus: int | None) -> int:
        if hinted is not None:
            return hinted
        if focus is not None:
            return focus
        return 0

    def _on_u(self, index, hx, apci, slots, hinted, focus) -> FrameVerdict:
        common = self._pick_ca(hinted, focus)
        slot = self._slot_for(slots, common)
        if slot is None:
            return self._bad(index, hx, "U", "CA_UNKNOWN", f"公共地址{common}", common_addr=common)
        slot.note_u(apci.u_name)
        return FrameVerdict(index, "U", "link", f"{apci.u_label} · {slot.peer_name}", common_addr=common, hex_slice=hx)

    def _on_s(self, index, hx, apci, slots, hinted, focus) -> FrameVerdict:
        common = self._pick_ca(hinted, focus)
        slot = self._slot_for(slots, common)
        if slot is None:
            return self._bad(index, hx, "S", "CA_UNKNOWN", f"公共地址{common}", common_addr=common, nr=apci.nr)
        slot.note_s(apci.nr or 0)
        return FrameVerdict(
            index, "S", "link", f"监视确认 N(R)={apci.nr} · {slot.peer_name}", common_addr=common, nr=apci.nr, hex_slice=hx
        )

    def _on_i(self, index, hx, apci, slots, badge) -> tuple[FrameVerdict, int | None]:
        if not apci.asdu:
            return self._bad(index, hx, "I", "ASDU_SHORT", "", ns=apci.ns, nr=apci.nr), None
        view = decode_asdu(apci.asdu, self.catalog)
        if view.error_code:
            return self._from_view(index, hx, view, "quarantine", view.error_code, view.error_text, apci.ns, apci.nr), view.common_addr or None
        if not cot_fits(view.direction, view.cot):
            return self._from_view(index, hx, view, "quarantine", "COT_MISMATCH", "", apci.ns, apci.nr), view.common_addr
        shaped, clash = self._shape_objects(view)
        if clash is not None:
            code, detail, ioa, bay = clash
            verdict = self._from_view(index, hx, view, "quarantine", code, detail, apci.ns, apci.nr)
            verdict.ioa = ioa
            verdict.bay_code = bay
            verdict.objects = []
            return verdict, view.common_addr
        slot = self._slot_for(slots, view.common_addr)
        if slot is None:
            return self._from_view(index, hx, view, "quarantine", "CA_UNKNOWN", "", apci.ns, apci.nr), None
        # PG-BACK-12 乙口径闸：积压超时一旦成立，本链路所有 I 帧在序列窗口
        # 裁决之前直接改道隔离廊，不拨序列号、不写遥测册、不做正式提升。
        timed_out, gate_detail = self._backlog_gate(slot)
        if timed_out:
            slot.timeout_diverted += 1
            verdict = self._from_view(
                index, hx, view, "quarantine", BACKLOG_TIMEOUT, gate_detail, apci.ns, apci.nr
            )
            verdict.objects = []
            return verdict, view.common_addr
        decision = slot.accept_i(apci.ns or 0, apci.nr or 0, badge)
        if not decision.ok:
            verdict = self._from_view(index, hx, view, "quarantine", decision.reason, decision.detail, apci.ns, apci.nr)
            verdict.objects = []
            return verdict, view.common_addr
        if view.formal == 0:
            slot.u_testfr += 1
            summary = "、".join(obj["value_text"] for obj in shaped) or view.type_name
            verdict = self._from_view(index, hx, view, "link", "", "", apci.ns, apci.nr)
            verdict.summary = f"测试不入册 · {summary}"
            verdict.objects = shaped
            return verdict, view.common_addr
        verdict = self._from_view(index, hx, view, "ledger", "", "", apci.ns, apci.nr)
        verdict.objects = shaped
        verdict.summary = "、".join(obj["value_text"] for obj in shaped) or view.type_name
        if shaped:
            verdict.ioa = shaped[0]["ioa"]
            verdict.bay_code = shaped[0]["bay_code"]
        return verdict, view.common_addr

    def _shape_objects(self, view: AsduView):
        shaped: list[dict] = []
        for obj in view.objects:
            ok, code, bay = self.yard.allow(view.common_addr, obj.ioa, view.direction)
            if not ok:
                return [], (code, "", obj.ioa, bay)
            point = self.yard.point_at(view.common_addr, obj.ioa)
            if point is not None and not kind_accepts(point.kind, view.type_id):
                return [], ("KIND_CLASH", f"{point.name}是{point.kind}", obj.ioa, bay)
            text = obj.value_text
            quality = obj.quality
            if point is not None:
                text = f"{point.name} {obj.value_text}"
                if obj.numeric is not None and point.unit and view.type_id in ENGINEERING_TYPES:
                    text = f"{text} {point.unit}"
                quality = _blend_limit(point, view.type_id, obj.numeric, quality)
            shaped.append(
                {
                    "ioa": obj.ioa,
                    "value_text": text,
                    "quality": quality,
                    "time_tag": obj.time_tag,
                    "bay_code": bay,
                    "raw_hex": obj.raw_hex,
                }
            )
        return shaped, None

    def _bad(self, index, hx, kind, code, detail, common_addr=None, ns=None, nr=None) -> FrameVerdict:
        return FrameVerdict(
            index=index,
            kind=kind,
            disposition="quarantine",
            summary=explain(code, detail),
            reason_code=code,
            reason_text=explain(code, detail),
            common_addr=common_addr,
            ns=ns,
            nr=nr,
            hex_slice=hx,
        )

    def _from_view(self, index, hx, view: AsduView, disposition, code, detail, ns, nr) -> FrameVerdict:
        reason = explain(code, detail) if code else ""
        ioa = view.objects[0].ioa if view.objects else None
        return FrameVerdict(
            index=index,
            kind="I",
            disposition=disposition,
            summary=reason or view.type_name,
            reason_code=code,
            reason_text=reason,
            type_id=view.type_id,
            type_name=view.type_name,
            cot=view.cot,
            cot_name=view.cot_name,
            common_addr=view.common_addr,
            ioa=ioa,
            ns=ns,
            nr=nr,
            hex_slice=hx,
        )
