import concurrent.futures
import gc
import time
from pathlib import Path

from fastapi.testclient import TestClient

from pulsegrid.asdu.cp56 import pack_cp56, parse_cp56
from pulsegrid.asdu.decode import build_asdu
from pulsegrid.link.apci import parse_apci
from pulsegrid.link.assemble import encode_i, encode_s, encode_u
from pulsegrid.link.seq_window import SeqWindow

ROOT = Path(__file__).resolve().parents[1]


def spi_hex(ns=0, ca=11, ioa=1011, cot=3, spi=1):
    asdu = build_asdu(1, cot, ca, [(ioa, bytes((spi,)))])
    return encode_i(ns, 0, asdu).hex()


def test_known_spi_hex_and_kinds():
    frame = bytes.fromhex(spi_hex())
    assert frame.hex() == "680e00000000010103000b00f3030001"
    view = parse_apci(frame)
    assert view.kind == "I" and view.ns == 0 and view.error == ""
    s_view = parse_apci(encode_s(5))
    assert s_view.kind == "S" and s_view.nr == 5
    u_view = parse_apci(encode_u(0x07))
    assert u_view.kind == "U" and u_view.u_name == "STARTDT_ACT"


def test_seq_window_wrap_and_backlog():
    window = SeqWindow(32767, 0, 0, "传输中", k_max=12, w_max=8)
    assert window.observe_i(32767, 0).ok
    assert window.expected_ns == 0
    assert window.observe_i(0, 1).ok
    gap = window.observe_i(5, 0)
    assert not gap.ok and gap.reason == "SEQ_GAP"
    blocked = SeqWindow(0, 12, 0, "传输中", k_max=12)
    assert blocked.observe_i(0, 0).reason == "BACKLOG"
    stopped = SeqWindow(0, 0, 0, "停传")
    assert stopped.observe_i(0, 0).reason == "LINK_STOPPED"


def test_cp56_invalid_and_roundtrip():
    bad = parse_cp56(b"\xff\xff\x00\x00\x01\x01\x00")
    assert not bad.ok
    raw = pack_cp56(2026, 12, 9, 21, 40, 1, 32)
    parsed = parse_cp56(raw)
    assert parsed.ok
    assert parsed.text.startswith("2026-12-09 21:40:01")


def test_login_and_me(client, auth):
    bad = client.post("/api/gate/login", json={"badge": "grid01", "pin": "nope"})
    assert bad.status_code == 401
    naked = client.get("/api/gate/me")
    assert naked.status_code == 401
    me = client.get("/api/gate/me", headers=auth)
    assert me.status_code == 200
    body = me.json()
    assert body["badge"] == "grid01"
    assert body["display"] == "值班员甲"


def test_ingest_ledger_and_quarantine(client, auth):
    before = client.get("/api/ledger/telemetry", headers=auth).json()["rows"]
    preview = client.post("/api/stream/preview", headers=auth, json={"hex_body": spi_hex(), "note": ""})
    assert preview.status_code == 200
    assert preview.json()["frames"][0]["disposition"] == "ledger"
    after_preview = client.get("/api/ledger/telemetry", headers=auth).json()["rows"]
    assert len(after_preview) == len(before)
    ingested = client.post(
        "/api/stream/ingest",
        headers=auth,
        json={"batch_no": "B-SPI", "hex_body": spi_hex(), "note": "公共地址11"},
    )
    assert ingested.status_code == 200, ingested.text
    assert ingested.json()["ledger_rows"] == 1
    rows = client.get("/api/ledger/telemetry", headers=auth).json()["rows"]
    hit = [row for row in rows if row["batch_no"] == "B-SPI"]
    assert hit and hit[0]["ioa"] == 1011 and "合" in hit[0]["value_text"]
    lied = bytes.fromhex(spi_hex())
    lied = bytes((0x68, 0x2A)) + lied[2:]
    bad = client.post(
        "/api/stream/ingest",
        headers=auth,
        json={"batch_no": "B-LIE", "hex_body": lied.hex(), "note": ""},
    )
    assert bad.status_code == 200
    quar = client.get("/api/ledger/quarantine", headers=auth).json()["rows"]
    assert any(row["batch_no"] == "B-LIE" and row["reason_code"] == "APCI_LEN" for row in quar)
    board = client.get("/api/ledger/link-board", headers=auth).json()["rows"]
    assert any(row["common_addr"] == 11 and row["i_frames"] >= 1 for row in board)


def test_unreg_cot_and_stopped_link(client, auth):
    unknown = build_asdu(200, 3, 11, [(1011, bytes((1,)))])
    response = client.post(
        "/api/stream/ingest",
        headers=auth,
        json={"batch_no": "B-TYPE", "hex_body": encode_i(0, 0, unknown).hex(), "note": ""},
    )
    assert response.json()["frames"][0]["reason_code"] == "TYPE_UNREG"
    mismatch = build_asdu(1, 6, 11, [(1011, bytes((1,)))])
    response = client.post(
        "/api/stream/ingest",
        headers=auth,
        json={"batch_no": "B-COT", "hex_body": encode_i(1, 0, mismatch).hex(), "note": ""},
    )
    assert response.json()["frames"][0]["reason_code"] == "COT_MISMATCH"
    zj = build_asdu(1, 3, 12, [(12011, bytes((1,)))])
    stopped = client.post(
        "/api/stream/ingest",
        headers=auth,
        json={"batch_no": "B-STOP", "hex_body": encode_i(0, 0, zj).hex(), "note": ""},
    )
    assert stopped.json()["frames"][0]["reason_code"] == "LINK_STOPPED"
    started = encode_u(0x07) + encode_i(0, 0, zj)
    opened = client.post(
        "/api/stream/ingest",
        headers=auth,
        json={"batch_no": "B-START", "hex_body": started.hex(), "note": "公共地址12"},
    )
    kinds = [frame["disposition"] for frame in opened.json()["frames"]]
    assert kinds == ["link", "ledger"]


def test_yard_inbox_and_no_cut_route(client, auth):
    yard = client.get("/api/stream/yard", headers=auth)
    assert yard.status_code == 200
    names = [item["name"] for item in yard.json()["stations"]]
    assert "青浦变" in names and "张江变" in names
    inbox = client.get("/api/stream/inbox", headers=auth)
    assert inbox.status_code == 200
    spec = client.get("/openapi.json").json()
    assert all("/cut" not in path for path in spec["paths"])


def storm_hex(ns=2, ca=11):
    """半截帧粘连字节流：对齐不了的垃圾字节 + 有效I帧 + 未封口半截帧。"""
    garbage = bytes((0xDE, 0xAD, 0xBE, 0xEF))
    valid = bytes.fromhex(spi_hex(ns=ns, ca=ca))
    half = bytes((0x68, 0x2A, 0x01, 0x02, 0x03))
    return (garbage + valid + half).hex()


def board_row(client, auth, common_addr):
    rows = client.get("/api/ledger/link-board", headers=auth).json()["rows"]
    for row in rows:
        if int(row["common_addr"]) == common_addr:
            return row
    raise AssertionError(f"链路板没有公共地址{common_addr}")


def telemetry_count(client, auth):
    return len(client.get("/api/ledger/telemetry", headers=auth).json()["rows"])


def quarantine_count(client, auth):
    return len(client.get("/api/ledger/quarantine", headers=auth).json()["rows"])


def test_pg_back_12_three_surfaces(back_client, back_auth):
    """主链路：积压窗超时禁假绿齐套（甲路径·硬熔断）。三面同时核对。"""
    base = telemetry_count(back_client, back_auth)
    live = spi_hex(ns=0) + spi_hex(ns=1)
    seeded = back_client.post(
        "/api/stream/ingest",
        headers=back_auth,
        json={"batch_no": "B-BACK-1", "hex_body": live, "note": "公共地址11"},
    )
    assert seeded.status_code == 200, seeded.text
    assert seeded.json()["ledger_rows"] == 2
    row = board_row(back_client, back_auth, 11)
    assert row["unacked"] == 2 and row["light"] == "绿" and not row["backlog_timed_out"]

    time.sleep(1.2)  # 半截帧粘连堵着，积压挂账超过当班时限

    storm = back_client.post(
        "/api/stream/ingest",
        headers=back_auth,
        json={"batch_no": "B-BACK-2", "hex_body": storm_hex(ns=2), "note": "公共地址11"},
    )
    assert storm.status_code == 200, storm.text
    body = storm.json()
    assert body["ledger_rows"] == 0 and body["dropped_rows"] == 3
    assert all(frame["disposition"] == "dropped" for frame in body["frames"])
    assert all(frame["reason_code"] == "BACKLOG_TIMEOUT" for frame in body["frames"])

    # 失败现象甲核对：遥测册不得净增，隔离廊也不得被风暴灌草稿
    assert telemetry_count(back_client, back_auth) == base + 2
    assert quarantine_count(back_client, back_auth) == 0
    again = back_client.post(
        "/api/stream/ingest",
        headers=back_auth,
        json={"batch_no": "B-BACK-3", "hex_body": storm_hex(ns=3), "note": "公共地址11"},
    )
    assert again.json()["dropped_rows"] == 3
    assert telemetry_count(back_client, back_auth) == base + 2

    # 失败现象乙核对：积压监控板不得把超时窗口标成运行健康，齐套灯必须熄灭
    row = board_row(back_client, back_auth, 11)
    assert row["backlog_timed_out"] is True
    assert row["breaker_state"] == "熔断"
    assert row["light"] == "红" and row["complete"] is False
    assert row["discarded"] == 6
    assert row["backlog_age_s"] >= row["backlog_limit_s"]

    # 甲路径恢复：源流自然回落（S帧清账）后熔断复位，遥测册恢复净增
    ack = back_client.post(
        "/api/stream/ingest",
        headers=back_auth,
        json={"batch_no": "B-BACK-4", "hex_body": encode_s(2).hex(), "note": "公共地址11"},
    )
    assert ack.json()["frames"][0]["disposition"] == "link"
    row = board_row(back_client, back_auth, 11)
    assert row["breaker_state"] == "闭合" and row["light"] == "绿" and row["unacked"] == 0
    resumed = back_client.post(
        "/api/stream/ingest",
        headers=back_auth,
        json={"batch_no": "B-BACK-5", "hex_body": spi_hex(ns=2), "note": "公共地址11"},
    )
    assert resumed.json()["ledger_rows"] == 1
    assert telemetry_count(back_client, back_auth) == base + 3


def test_pg_back_12_contention(back_client, back_auth):
    """争用失败现象：两路超时积压流同时冲击入册口，不得两边都写出正式行。"""
    live = spi_hex(ns=0) + spi_hex(ns=1)
    back_client.post(
        "/api/stream/ingest",
        headers=back_auth,
        json={"batch_no": "B-CONT-1", "hex_body": live, "note": "公共地址11"},
    )
    time.sleep(1.2)
    base = telemetry_count(back_client, back_auth)

    def hit(batch_no, ns):
        with TestClient(back_client.app_instance) as rival:
            return rival.post(
                "/api/stream/ingest",
                headers=back_auth,
                json={"batch_no": batch_no, "hex_body": spi_hex(ns=ns), "note": "公共地址11"},
            )

    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(lambda args: hit(*args), [("B-CONT-A", 2), ("B-CONT-B", 3)]))
    assert all(response.status_code == 200 for response in results)
    assert sum(response.json()["ledger_rows"] for response in results) == 0
    assert sum(response.json()["dropped_rows"] for response in results) == 2
    assert telemetry_count(back_client, back_auth) == base
    row = board_row(back_client, back_auth, 11)
    assert row["breaker_state"] == "熔断" and row["discarded"] == 2


def _rss_mb():
    with open("/proc/self/status", encoding="utf-8") as handle:
        for line in handle:
            if line.startswith("VmRSS"):
                return int(line.split()[1]) / 1024.0
    return 0.0


def test_pg_back_12_storm_memory(back_client, back_auth):
    """第二目标：积压风暴压测下内存尖峰不越线、进程零崩溃，三面持续达标。"""
    live = spi_hex(ns=0) + spi_hex(ns=1)
    back_client.post(
        "/api/stream/ingest",
        headers=back_auth,
        json={"batch_no": "B-STORM-0", "hex_body": live, "note": "公共地址11"},
    )
    time.sleep(1.2)
    base = telemetry_count(back_client, back_auth)
    gc.collect()
    rss_before = _rss_mb()

    batches = 0

    def hammer(tag, count):
        nonlocal batches
        with TestClient(back_client.app_instance) as rival:
            for index in range(count):
                response = rival.post(
                    "/api/stream/ingest",
                    headers=back_auth,
                    json={
                        "batch_no": f"B-STORM-{tag}-{index}",
                        "hex_body": storm_hex(ns=index % 100),
                        "note": "公共地址11",
                    },
                )
                assert response.status_code == 200, response.text
                assert response.json()["ledger_rows"] == 0
                batches += 1

    hammer("solo", 200)
    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
        list(pool.map(lambda tag: hammer(tag, 25), [f"t{n}" for n in range(8)]))
    assert batches == 400

    gc.collect()
    rss_after = _rss_mb()
    assert rss_after - rss_before < 96, f"内存尖峰越线: {rss_before:.1f}MB → {rss_after:.1f}MB"

    # 进程零崩溃：会话仍可用，三面在风暴后依旧达标
    assert back_client.get("/api/gate/me", headers=back_auth).status_code == 200
    assert telemetry_count(back_client, back_auth) == base
    assert quarantine_count(back_client, back_auth) == 0
    row = board_row(back_client, back_auth, 11)
    assert row["breaker_state"] == "熔断" and row["light"] == "红"
    assert row["discarded"] == 400 * 3


def test_no_isomorphic_pair_and_loader():
    pkg = ROOT / "backend" / "pulsegrid"
    assert not (pkg / "services" / "feed.py").exists()
    assert not (pkg / "services" / "formal.py").exists()
    assert not (pkg / "auth.py").exists()
    assert not (pkg / "db.py").exists()
    assert not (pkg / "cut_registry.py").exists()
    assert not (pkg / "routes" / "api.py").exists()
    from pulsegrid.cuts.loader import load_cut_modules

    modules = load_cut_modules()
    titles = [module.describe()["title"] for module in modules]
    assert titles == [
        "APCI长度谎称",
        "ASDU类型未登记",
        "COT错绑",
        "IOA越界",
        "I/S/U乱序",
        "时钟同步畸形",
        "双主站争用",
        "信息体半截",
        "序列号回绕",
        "测试帧冒充正式",
        "激活确认迟到覆盖",
        "积压窗超时假绿",
        "远动日志半写",
        "负载板越阈齐套",
        "拒收廊混读假绿",
    ]
    for module in modules:
        report = module.run_stub({})
        assert report["armed"] is False
        assert "telemetry_ledger" not in Path(module.__file__).read_text(encoding="utf-8")
