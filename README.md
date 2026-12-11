# PulseGrid（47）— 变电站远动调度台

**所属领域**：系统与存储
**子方向**：畸形字节流 · 电力远动
**帧机理**：IEC 60870-5-104 APCI/ASDU

调度台是一整屏：顶上当班条，左侧间隔树，中间字节入流和即时译码，底下遥测册、隔离廊、链路窗。

## 一键起

```bash
docker compose up -d --build
```

浏览器 http://127.0.0.1:15122  工牌 `grid01` / 口令 `grid01`

## 本地

```bash
pip install -r requirements.txt
set PULSEGRID_DB=data/pulsegrid.sqlite
set PYTHONPATH=backend
uvicorn pulsegrid.app:app --host 0.0.0.0 --port 15111
pytest -q
python scripts/count_loc.py
```

## pulsegrid-12 · PG-BACK-12 积压窗超时禁假绿齐套

本任务**选定乙路径（隔离廊口径），单选不并用**：积压越过当班时限（默认
`PULSEGRID_BACKLOG_TIMEOUT_SECONDS=120` 秒，或 `unacked > k`）后——

- 页头与状态带的**齐套灯立刻熄灭**（`GET /api/ledger/suite` 返回 `lamp:"off"`，
  `path.selected_path:"乙"`）；
- 超时窗口内的 I 帧一律转**隔离廊**（`reason_code=BACKLOG_TIMEOUT`），
  遥测册对超时批次零净增，且不存在把积压帧升正式的路径；
- 积压清空（S 确认 / STARTDT / 监控板「清积压」）前灯保持熄灭，清后才重新点亮。

页面五面齐备：**帧入册台、遥测册、隔离廊、链路相位条、登录条**，状态带另含
**齐套状态灯**与**积压监控板**（超时窗标「积压超时」，绝不标「运行健康」）。

一键现场复现：登录 `grid01/grid01` 后点积压监控板右上角
「注入现场场景 PG-BACK-12」；或跑验收驱动（含双路争用、9600 帧风暴、
`/proc` RSS 采样与账实核对，31 项检查）：

```bash
PYTHONPATH=backend python scripts/pg_back_12.py \
  --base-url http://127.0.0.1:15111 --storm-batches 600 --workers 12 \
  --frames-per-batch 16 --memory-limit-mb 300
```

契约测试：`pytest -q tests/test_cut12_backlog.py`。
完整口径、实测数据与浏览器截图证据见 [`docs/pg-back-12/README.md`](docs/pg-back-12/README.md)。

