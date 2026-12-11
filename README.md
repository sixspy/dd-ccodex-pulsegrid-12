# PulseGrid（47）— 变电站远动调度台

**所属领域**：系统与存储
**子方向**：畸形字节流 · 电力远动
**帧机理**：IEC 60870-5-104 APCI/ASDU

调度台是一整屏：顶上登录条（当班条）与齐套灯，左侧间隔树，中间帧入册台和即时译码，底下遥测册、隔离廊、链路窗·积压监控。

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

## PG-BACK-12 积压窗超时（拍定甲路径·硬熔断）

远动通道积压超时的落库口径全厂站只此一种，不与溢流隔离缓冲混用：

- 未确认 I 帧挂账超过当班时限（`PULSEGRID_BACKLOG_TIMEOUT_S`，默认 300 秒）即判积压窗超时；
- 超时瞬间入口硬熔断：齐套灯熄灭（积压监控板/顶栏/间隔树同步转红），超限新帧即刻丢弃且**不建缓冲草稿**，遥测册停增；
- 源流自然回落（S 帧清账或 STOPDT）后熔断自动复位，齐套灯复绿，遥测册恢复净增；
- 入册临界区全程持锁，两路超时积压流同时冲击入册口也不会两边都写出正式行。

动态复核（起真实服务进程复现 PG-BACK-12，三面核对 + 积压风暴压测）：

```bash
python scripts/pg_back_12_verify.py
```
