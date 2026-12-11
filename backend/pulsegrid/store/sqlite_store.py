"""本地文件库。表：duty_ops、apdu_inbox、telemetry_ledger、quarantine_lane、link_counters、type_catalog。"""

from __future__ import annotations

import sqlite3
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path

from pulsegrid.security.pin_seal import seal_pin

SCHEMA = """
CREATE TABLE IF NOT EXISTS duty_ops (
    badge TEXT PRIMARY KEY,
    display TEXT NOT NULL,
    pin_hash TEXT NOT NULL,
    shift_name TEXT NOT NULL,
    bay_scope TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS apdu_inbox (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    batch_no TEXT NOT NULL,
    hex_body TEXT NOT NULL,
    note TEXT NOT NULL DEFAULT '',
    received_at TEXT NOT NULL,
    frame_count INTEGER NOT NULL,
    operator_badge TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS telemetry_ledger (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    inbox_id INTEGER NOT NULL,
    batch_no TEXT NOT NULL,
    frame_index INTEGER NOT NULL,
    type_id INTEGER NOT NULL,
    type_name TEXT NOT NULL,
    cot INTEGER NOT NULL,
    cot_name TEXT NOT NULL,
    common_addr INTEGER NOT NULL,
    ioa INTEGER NOT NULL,
    value_text TEXT NOT NULL,
    quality TEXT NOT NULL,
    time_tag TEXT NOT NULL,
    ns INTEGER NOT NULL,
    nr INTEGER NOT NULL,
    bay_code TEXT NOT NULL,
    recorded_at TEXT NOT NULL,
    FOREIGN KEY (inbox_id) REFERENCES apdu_inbox(id)
);
CREATE TABLE IF NOT EXISTS quarantine_lane (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    inbox_id INTEGER NOT NULL,
    batch_no TEXT NOT NULL,
    frame_index INTEGER NOT NULL,
    reason_code TEXT NOT NULL,
    reason_text TEXT NOT NULL,
    hex_slice TEXT NOT NULL,
    type_id INTEGER,
    common_addr INTEGER,
    ioa INTEGER,
    recorded_at TEXT NOT NULL,
    FOREIGN KEY (inbox_id) REFERENCES apdu_inbox(id)
);
CREATE TABLE IF NOT EXISTS link_counters (
    common_addr INTEGER PRIMARY KEY,
    peer_name TEXT NOT NULL,
    expected_ns INTEGER NOT NULL,
    unacked INTEGER NOT NULL,
    last_nr INTEGER NOT NULL,
    phase TEXT NOT NULL,
    k_max INTEGER NOT NULL,
    w_max INTEGER NOT NULL,
    u_startdt INTEGER NOT NULL,
    u_stopdt INTEGER NOT NULL,
    u_testfr INTEGER NOT NULL,
    s_frames INTEGER NOT NULL,
    i_frames INTEGER NOT NULL,
    holder_badge TEXT NOT NULL,
    last_seen TEXT NOT NULL,
    window_state TEXT NOT NULL,
    oldest_pending_at TEXT NOT NULL DEFAULT ''
);
CREATE TABLE IF NOT EXISTS backlog_episode (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    common_addr INTEGER NOT NULL,
    started_at TEXT NOT NULL,
    crossed_at TEXT NOT NULL DEFAULT '',
    threshold_seconds INTEGER NOT NULL DEFAULT 120,
    peak_unacked INTEGER NOT NULL DEFAULT 0,
    diverted_frames INTEGER NOT NULL DEFAULT 0,
    source TEXT NOT NULL DEFAULT 'POLICY',
    opened_by TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL DEFAULT 'OPEN',
    cleared_at TEXT NOT NULL DEFAULT '',
    cleared_by TEXT NOT NULL DEFAULT ''
);
CREATE TABLE IF NOT EXISTS type_catalog (
    type_id INTEGER PRIMARY KEY,
    mnemonic TEXT NOT NULL,
    title_zh TEXT NOT NULL,
    group_name TEXT NOT NULL,
    info_width INTEGER NOT NULL,
    has_time INTEGER NOT NULL,
    direction TEXT NOT NULL,
    formal INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_inbox_batch ON apdu_inbox(batch_no);
CREATE INDEX IF NOT EXISTS idx_tel_bay ON telemetry_ledger(bay_code, common_addr);
CREATE INDEX IF NOT EXISTS idx_quar_reason ON quarantine_lane(reason_code);
CREATE INDEX IF NOT EXISTS idx_episode_open ON backlog_episode(common_addr, status);
"""

# 旧库补列：CREATE TABLE IF NOT EXISTS 不会改已存在的表。
_LINK_COUNTER_COLUMNS = {
    "oldest_pending_at": "TEXT NOT NULL DEFAULT ''",
}


def utc_stamp() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


class SqliteStore:
    def __init__(self, path: Path):
        self.path = Path(path)
        self._conn: sqlite3.Connection | None = None

    def connect(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(self.path, check_same_thread=False, timeout=30.0)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA foreign_keys = ON")
        conn.execute("PRAGMA busy_timeout = 30000")
        self._conn = conn

    def close(self) -> None:
        if self._conn is not None:
            self._conn.close()
            self._conn = None

    @property
    def conn(self) -> sqlite3.Connection:
        if self._conn is None:
            raise RuntimeError("文件库尚未连接")
        return self._conn

    def ensure_schema(self) -> None:
        self.conn.executescript(SCHEMA)
        self._migrate_link_columns()
        self.conn.commit()

    def _migrate_link_columns(self) -> None:
        """给旧版 link_counters 补 PG-BACK-12 所需列（幂等）。"""
        existing = {row["name"] for row in self.conn.execute("PRAGMA table_info(link_counters)")}
        for name, decl in _LINK_COUNTER_COLUMNS.items():
            if name not in existing:
                self.conn.execute(f"ALTER TABLE link_counters ADD COLUMN {name} {decl}")

    def _count(self, table: str) -> int:
        allowed = {
            "duty_ops",
            "apdu_inbox",
            "telemetry_ledger",
            "quarantine_lane",
            "link_counters",
            "backlog_episode",
            "type_catalog",
        }
        if table not in allowed:
            raise ValueError("未知表")
        row = self.conn.execute(f"SELECT COUNT(*) AS n FROM {table}").fetchone()
        return int(row["n"])

    def count_inbox(self) -> int:
        return self._count("apdu_inbox")

    def seed_reference(self, duties: list[dict], type_rows: list[dict], peers: list[dict]) -> None:
        if self._count("type_catalog") == 0:
            self.conn.executemany(
                """
                INSERT INTO type_catalog (
                    type_id, mnemonic, title_zh, group_name, info_width, has_time, direction, formal
                ) VALUES (
                    :type_id, :mnemonic, :title_zh, :group_name, :info_width, :has_time, :direction, :formal
                )
                """,
                type_rows,
            )
        if self._count("duty_ops") == 0:
            for item in duties:
                self.conn.execute(
                    """
                    INSERT INTO duty_ops (badge, display, pin_hash, shift_name, bay_scope)
                    VALUES (?, ?, ?, ?, ?)
                    """,
                    (
                        item["badge"],
                        item["display"],
                        seal_pin(item["badge"], item["pin"]),
                        item["shift_name"],
                        item["bay_scope"],
                    ),
                )
        if self._count("link_counters") == 0:
            stamp = utc_stamp()
            for peer in peers:
                self.save_link(
                    {
                        "common_addr": peer["common_addr"],
                        "peer_name": peer["peer_name"],
                        "expected_ns": 0,
                        "unacked": 0,
                        "last_nr": 0,
                        "phase": peer["phase"],
                        "k_max": peer["k_max"],
                        "w_max": peer["w_max"],
                        "u_startdt": 0,
                        "u_stopdt": 0,
                        "u_testfr": 0,
                        "s_frames": 0,
                        "i_frames": 0,
                        "holder_badge": "",
                        "last_seen": stamp,
                        "window_state": peer["phase"],
                    }
                )
        self.conn.commit()

    def duty_by_badge(self, badge: str) -> dict | None:
        row = self.conn.execute("SELECT * FROM duty_ops WHERE badge = ?", (badge,)).fetchone()
        return dict(row) if row else None

    def list_types(self) -> list[dict]:
        return [dict(row) for row in self.conn.execute("SELECT * FROM type_catalog ORDER BY type_id")]

    def list_link_board(self) -> list[dict]:
        return [dict(row) for row in self.conn.execute("SELECT * FROM link_counters ORDER BY common_addr")]

    def list_inbox(self, limit: int = 40) -> list[dict]:
        rows = self.conn.execute(
            """
            SELECT id, batch_no, hex_body, note, received_at, frame_count, operator_badge
            FROM apdu_inbox ORDER BY id DESC LIMIT ?
            """,
            (limit,),
        ).fetchall()
        return [dict(row) for row in rows]

    def list_telemetry(self, limit: int = 200, bay: str = "") -> list[dict]:
        if bay:
            rows = self.conn.execute(
                "SELECT * FROM telemetry_ledger WHERE bay_code = ? ORDER BY id DESC LIMIT ?",
                (bay, limit),
            ).fetchall()
        else:
            rows = self.conn.execute(
                "SELECT * FROM telemetry_ledger ORDER BY id DESC LIMIT ?",
                (limit,),
            ).fetchall()
        return [dict(row) for row in rows]

    def list_quarantine(self, limit: int = 200) -> list[dict]:
        rows = self.conn.execute(
            "SELECT * FROM quarantine_lane ORDER BY id DESC LIMIT ?",
            (limit,),
        ).fetchall()
        return [dict(row) for row in rows]

    def insert_inbox(self, batch_no: str, hex_body: str, note: str, frame_count: int, badge: str) -> int:
        cur = self.conn.execute(
            """
            INSERT INTO apdu_inbox (batch_no, hex_body, note, received_at, frame_count, operator_badge)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            (batch_no, hex_body, note, utc_stamp(), frame_count, badge),
        )
        return int(cur.lastrowid)

    def insert_telemetry(self, row: dict) -> None:
        self.conn.execute(
            """
            INSERT INTO telemetry_ledger (
                inbox_id, batch_no, frame_index, type_id, type_name, cot, cot_name,
                common_addr, ioa, value_text, quality, time_tag, ns, nr, bay_code, recorded_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                row["inbox_id"],
                row["batch_no"],
                row["frame_index"],
                row["type_id"],
                row["type_name"],
                row["cot"],
                row["cot_name"],
                row["common_addr"],
                row["ioa"],
                row["value_text"],
                row["quality"],
                row["time_tag"],
                row["ns"],
                row["nr"],
                row["bay_code"],
                utc_stamp(),
            ),
        )

    def insert_quarantine(self, row: dict) -> None:
        self.conn.execute(
            """
            INSERT INTO quarantine_lane (
                inbox_id, batch_no, frame_index, reason_code, reason_text, hex_slice,
                type_id, common_addr, ioa, recorded_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                row["inbox_id"],
                row["batch_no"],
                row["frame_index"],
                row["reason_code"],
                row["reason_text"],
                row["hex_slice"],
                row.get("type_id"),
                row.get("common_addr"),
                row.get("ioa"),
                utc_stamp(),
            ),
        )

    def save_link(self, row: dict) -> None:
        self.conn.execute(
            """
            INSERT INTO link_counters (
                common_addr, peer_name, expected_ns, unacked, last_nr, phase,
                k_max, w_max, u_startdt, u_stopdt, u_testfr, s_frames, i_frames,
                holder_badge, last_seen, window_state, oldest_pending_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(common_addr) DO UPDATE SET
                peer_name = excluded.peer_name,
                expected_ns = excluded.expected_ns,
                unacked = excluded.unacked,
                last_nr = excluded.last_nr,
                phase = excluded.phase,
                k_max = excluded.k_max,
                w_max = excluded.w_max,
                u_startdt = excluded.u_startdt,
                u_stopdt = excluded.u_stopdt,
                u_testfr = excluded.u_testfr,
                s_frames = excluded.s_frames,
                i_frames = excluded.i_frames,
                holder_badge = excluded.holder_badge,
                last_seen = excluded.last_seen,
                window_state = excluded.window_state,
                oldest_pending_at = excluded.oldest_pending_at
            """,
            (
                row["common_addr"],
                row["peer_name"],
                row["expected_ns"],
                row["unacked"],
                row["last_nr"],
                row["phase"],
                row["k_max"],
                row["w_max"],
                row["u_startdt"],
                row["u_stopdt"],
                row["u_testfr"],
                row["s_frames"],
                row["i_frames"],
                row["holder_badge"],
                row["last_seen"],
                row["window_state"],
                row.get("oldest_pending_at", "") or "",
            ),
        )

    def list_open_episodes(self) -> dict[int, dict]:
        rows = self.conn.execute(
            "SELECT * FROM backlog_episode WHERE status = 'OPEN' ORDER BY id"
        ).fetchall()
        return {int(row["common_addr"]): dict(row) for row in rows}

    def get_open_episode(self, common_addr: int) -> dict | None:
        row = self.conn.execute(
            "SELECT * FROM backlog_episode WHERE common_addr = ? AND status = 'OPEN' ORDER BY id DESC LIMIT 1",
            (common_addr,),
        ).fetchone()
        return dict(row) if row else None

    def open_backlog_episode(
        self,
        common_addr: int,
        *,
        threshold_seconds: int,
        started_at: str,
        crossed_at: str,
        peak_unacked: int,
        source: str = "POLICY",
        opened_by: str = "",
    ) -> int:
        existing = self.get_open_episode(common_addr)
        if existing is not None:
            self.conn.execute(
                """
                UPDATE backlog_episode
                SET peak_unacked = MAX(peak_unacked, ?),
                    threshold_seconds = ?
                WHERE id = ?
                """,
                (int(peak_unacked), int(threshold_seconds), int(existing["id"])),
            )
            return int(existing["id"])
        cur = self.conn.execute(
            """
            INSERT INTO backlog_episode (
                common_addr, started_at, crossed_at, threshold_seconds, peak_unacked,
                diverted_frames, source, opened_by, status
            ) VALUES (?, ?, ?, ?, ?, 0, ?, ?, 'OPEN')
            """,
            (
                common_addr,
                started_at,
                crossed_at or started_at,
                int(threshold_seconds),
                int(peak_unacked),
                source,
                opened_by,
            ),
        )
        return int(cur.lastrowid)

    def bump_episode_diverted(self, common_addr: int, count: int) -> None:
        count = int(count)
        if count <= 0:
            return
        self.conn.execute(
            """
            UPDATE backlog_episode SET diverted_frames = diverted_frames + ?
            WHERE common_addr = ? AND status = 'OPEN'
            """,
            (count, common_addr),
        )

    def close_backlog_episode(self, common_addr: int, cleared_by: str) -> None:
        self.conn.execute(
            """
            UPDATE backlog_episode
            SET status = 'CLEARED', cleared_at = ?, cleared_by = ?
            WHERE common_addr = ? AND status = 'OPEN'
            """,
            (utc_stamp(), cleared_by or "DRAINED", common_addr),
        )

    def table_counts(self) -> dict[str, int]:
        return {
            "duty_ops": self._count("duty_ops"),
            "apdu_inbox": self._count("apdu_inbox"),
            "telemetry_ledger": self._count("telemetry_ledger"),
            "quarantine_lane": self._count("quarantine_lane"),
            "link_counters": self._count("link_counters"),
            "backlog_episode": self._count("backlog_episode"),
            "type_catalog": self._count("type_catalog"),
        }

    @contextmanager
    def transaction(self):
        try:
            yield
            self.conn.commit()
        except Exception:
            self.conn.rollback()
            raise
