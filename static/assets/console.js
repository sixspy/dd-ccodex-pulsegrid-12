const { createApp, ref, computed, onMounted, onBeforeUnmount } = Vue;

const SAMPLE = "68 0E 00 00 00 00 01 01 03 00 0B 00 F3 03 00 01";

function readDetail(payload) {
  if (!payload) return "请求失败";
  if (typeof payload.detail === "string") return payload.detail;
  return "请求格式不对";
}

function ageText(seconds) {
  if (seconds === null || seconds === undefined) return "—";
  if (seconds < 60) return `${Math.round(seconds)}秒`;
  return `${(seconds / 60).toFixed(1)}分`;
}

createApp({
  setup() {
    const token = ref(sessionStorage.getItem("pulsegrid.token") || "");
    const badge = ref("grid01");
    const pin = ref("grid01");
    const me = ref(null);
    const stations = ref([]);
    const inbox = ref([]);
    const telemetry = ref([]);
    const quarantine = ref([]);
    const links = ref([]);
    const frames = ref([]);
    const batchNo = ref("");
    const hexBody = ref("");
    const note = ref("");
    const selected = ref("");
    const clock = ref("");
    const error = ref("");
    const busy = ref(false);
    // PG-BACK-12：齐套灯 + 积压监控板 + 链路相位条的唯一状态来源。
    const suite = ref({ lamp: "green", lamp_text: "齐套", suite_ok: true, rows: [], counts: {}, path: null, headline: "" });
    let timer = 0;
    let pollTimer = 0;

    const signedIn = computed(() => Boolean(token.value && me.value));
    const boardRows = computed(() => (suite.value && suite.value.rows) || []);
    const selectedBay = computed(() => {
      for (const station of stations.value) {
        for (const bay of station.bays) {
          if (bay.code === selected.value) return { station, bay };
        }
      }
      return null;
    });
    const visibleTelemetry = computed(() => {
      const bay = selected.value;
      if (!bay) return telemetry.value;
      return telemetry.value.filter((row) => row.bay_code === bay);
    });
    const visibleQuarantine = computed(() => quarantine.value);
    const linkHint = computed(() => {
      const found = selectedBay.value;
      if (!found) return "未选间隔时，启动帧记到链路广播";
      return `当前公共地址 ${found.station.common_addr} · ${found.station.link_phase}`;
    });

    function phaseSegments(row) {
      const defs = [
        { key: "start", label: "启动" },
        { key: "data", label: row.phase === "停传" ? "停传" : "传输中" },
        { key: "backlog", label: "积压" },
        { key: "timeout", label: "超时" },
      ];
      return defs.map((seg, i) => {
        let cls = "phase-seg";
        if (row.timed_out) {
          cls += " on";
          if (i === 2) cls += " warn";
          if (i === 3) cls += " hot";
        } else if (row.window_full || row.unacked >= row.k_max) {
          if (i <= 2) cls += " on";
          if (i === 2) cls += " warn";
        } else if (row.phase === "停传") {
          if (i === 0) cls += " on";
          if (i === 1) cls += " stop";
        } else if (i <= 1) {
          cls += " on";
        }
        return { key: seg.key, label: seg.label, cls };
      });
    }

    function tick() {
      const now = new Date();
      const pad = (n) => String(n).padStart(2, "0");
      clock.value = `${pad(now.getHours())}:${pad(now.getMinutes())}:${pad(now.getSeconds())}`;
    }

    async function api(path, options) {
      const headers = Object.assign({ "Content-Type": "application/json" }, (options && options.headers) || {});
      if (token.value) headers.Authorization = `Bearer ${token.value}`;
      const response = await fetch(path, Object.assign({}, options, { headers }));
      const text = await response.text();
      let payload = {};
      if (text) {
        try { payload = JSON.parse(text); } catch (err) { payload = { detail: text }; }
      }
      if (response.status === 401) {
        logout();
        throw new Error(readDetail(payload));
      }
      if (!response.ok) throw new Error(readDetail(payload));
      return payload;
    }

    async function refresh() {
      const [yard, box, tel, quar, board] = await Promise.all([
        api("/api/stream/yard"),
        api("/api/stream/inbox"),
        api("/api/ledger/telemetry"),
        api("/api/ledger/quarantine"),
        api("/api/ledger/link-board"),
      ]);
      stations.value = yard.stations || [];
      inbox.value = box.rows || [];
      telemetry.value = tel.rows || [];
      quarantine.value = quar.rows || [];
      links.value = board.rows || [];
    }

    async function refreshSuite() {
      if (!token.value) return;
      try {
        suite.value = await api("/api/ledger/suite");
      } catch (err) {
        // 轮询失败不打断值班操作；401 已由 api() 触发交班。
      }
    }

    async function enter() {
      error.value = "";
      busy.value = true;
      try {
        const session = await api("/api/gate/login", {
          method: "POST",
          body: JSON.stringify({ badge: badge.value.trim(), pin: pin.value }),
        });
        token.value = session.token;
        sessionStorage.setItem("pulsegrid.token", session.token);
        me.value = await api("/api/gate/me");
        await Promise.all([refresh(), refreshSuite()]);
      } catch (err) {
        error.value = err.message || "登录失败";
      } finally {
        busy.value = false;
      }
    }

    function logout() {
      token.value = "";
      me.value = null;
      sessionStorage.removeItem("pulsegrid.token");
    }

    function chooseBay(station, bay) {
      selected.value = selected.value === bay.code ? "" : bay.code;
      if (!note.value.includes("公共地址")) {
        note.value = `公共地址${station.common_addr}`;
      }
    }

    function fillSample() {
      hexBody.value = SAMPLE;
      if (!batchNo.value) batchNo.value = "手输-接地刀";
      const found = selectedBay.value;
      note.value = found ? `公共地址${found.station.common_addr}` : "公共地址11";
    }

    async function preview() {
      error.value = "";
      busy.value = true;
      try {
        const result = await api("/api/stream/preview", {
          method: "POST",
          body: JSON.stringify({ hex_body: hexBody.value, note: note.value }),
        });
        frames.value = result.frames || [];
      } catch (err) {
        error.value = err.message || "预览失败";
      } finally {
        busy.value = false;
      }
    }

    async function ingest() {
      error.value = "";
      busy.value = true;
      try {
        const result = await api("/api/stream/ingest", {
          method: "POST",
          body: JSON.stringify({
            batch_no: batchNo.value.trim(),
            hex_body: hexBody.value,
            note: note.value,
          }),
        });
        frames.value = result.frames || [];
        await Promise.all([refresh(), refreshSuite()]);
      } catch (err) {
        error.value = err.message || "入册失败";
      } finally {
        busy.value = false;
      }
    }

    async function armScenario() {
      error.value = "";
      busy.value = true;
      try {
        const data = await api("/api/ledger/backlog/scenario", {
          method: "POST",
          body: JSON.stringify({ scenario: "PG-BACK-12", common_addr: 11 }),
        });
        suite.value = data;
        await refresh();
      } catch (err) {
        error.value = err.message || "场景注入失败";
      } finally {
        busy.value = false;
      }
    }

    async function clearBacklog(commonAddr) {
      error.value = "";
      busy.value = true;
      try {
        const data = await api("/api/ledger/backlog/clear", {
          method: "POST",
          body: JSON.stringify({ common_addr: commonAddr }),
        });
        suite.value = data;
        await Promise.all([refresh(), refreshSuite()]);
      } catch (err) {
        error.value = err.message || "清积压失败";
      } finally {
        busy.value = false;
      }
    }

    function showRow(row) {
      frames.value = [{
        index: row.frame_index,
        kind: "I",
        disposition: row.reason_code ? "quarantine" : "ledger",
        summary: row.value_text || row.reason_text,
        reason_code: row.reason_code || "",
        reason_text: row.reason_text || "",
        type_name: row.type_name || "",
        cot_name: row.cot_name || "",
        ioa: row.ioa,
        hex_slice: row.hex_slice || "",
        objects: [],
      }];
    }

    onMounted(async () => {
      tick();
      timer = setInterval(tick, 1000);
      pollTimer = setInterval(() => {
        if (!token.value) return;
        refreshSuite();
        refresh().catch(() => {});
      }, 3000);
      if (!token.value) return;
      try {
        me.value = await api("/api/gate/me");
        await Promise.all([refresh(), refreshSuite()]);
      } catch (err) {
        error.value = err.message || "";
      }
    });
    onBeforeUnmount(() => {
      clearInterval(timer);
      clearInterval(pollTimer);
    });

    return {
      badge, pin, me, stations, inbox, telemetry, quarantine, links, frames,
      batchNo, hexBody, note, selected, clock, error, busy, signedIn,
      suite, boardRows,
      visibleTelemetry, visibleQuarantine, linkHint, selectedBay,
      ageText, phaseSegments,
      enter, logout, chooseBay, fillSample, preview, ingest, showRow,
      armScenario, clearBacklog,
    };
  },
  template: `
    <div v-if="!signedIn" class="login-layer">
      <form class="login-card" @submit.prevent="enter">
        <div class="login-bar-tag">登录条 · 工牌进入当班</div>
        <h1>脉冲网远动调度台</h1>
        <p>IEC 60870-5-104 · 积压窗超时禁假绿齐套（PG-BACK-12 · 乙口径）</p>
        <label>工牌<input v-model="badge" autocomplete="username"/></label>
        <label>口令<input v-model="pin" type="password" autocomplete="current-password"/></label>
        <button class="primary" :disabled="busy">进入调度台</button>
        <div class="error">{{ error }}</div>
      </form>
    </div>
    <div v-else class="console">
      <header class="status">
        <div class="brand">
          <strong>脉冲网远动调度台</strong>
          <span>{{ me.display }} · {{ me.shift_name }} · {{ me.bay_scope }} · {{ clock }}</span>
        </div>
        <div class="header-right">
          <div class="lamp-chip" :class="suite.lamp">
            <span class="lamp-bulb"></span>
            <span>齐套灯 · {{ suite.lamp_text }}</span>
          </div>
          <span class="login-strip">登录条 {{ me.badge }}</span>
          <div class="pills">
            <span class="pill">遥测 {{ telemetry.length }}</span>
            <span class="pill">隔离 {{ quarantine.length }}</span>
            <span class="pill">链路 {{ links.length }}</span>
          </div>
          <button @click="logout">交班</button>
        </div>
      </header>

      <section class="suite-band">
        <div class="suite-card lamp-card" :class="suite.lamp">
          <h2>齐套状态灯</h2>
          <div class="lamp-main">
            <span class="lamp-bulb big" :class="suite.lamp"></span>
            <div class="lamp-words">
              <div class="lamp-state" :class="suite.lamp">{{ suite.lamp === 'green' ? '齐套 · 绿灯' : '齐套熄灭 · 红灯告警' }}</div>
              <div class="muted">{{ suite.headline }}</div>
            </div>
          </div>
          <div class="lamp-policy">
            <span class="tag" :class="suite.lamp">{{ suite.lamp_text }}</span>
            <span class="muted">选定口径：{{ (suite.path && suite.path.selected_path) || '乙' }} · {{ (suite.path && suite.path.name) || '隔离廊口径' }} · 时限 {{ suite.timeout_seconds || 120 }}s</span>
          </div>
        </div>

        <div class="suite-card phase-card">
          <h2>链路相位条</h2>
          <div v-for="row in boardRows" :key="'phase-' + row.common_addr" class="phase-row">
            <div class="phase-name">{{ row.peer_name }}<span class="muted"> CA{{ row.common_addr }}</span></div>
            <div class="phase-bar">
              <span v-for="seg in phaseSegments(row)" :key="seg.key" class="phase-seg" :class="seg.cls">{{ seg.label }}</span>
            </div>
            <div class="phase-sub">{{ row.phase }} · 待收NS {{ row.expected_ns }} · 积压 {{ row.unacked }}/{{ row.k_max }} · 最老等待 {{ ageText(row.age_seconds) }}</div>
          </div>
          <div v-if="!boardRows.length" class="empty">链路相位加载中…</div>
        </div>

        <div class="suite-card board-card">
          <h2>
            <span>积压监控板</span>
            <button class="mini" :disabled="busy" @click="armScenario">注入现场场景 PG-BACK-12</button>
          </h2>
          <table class="backlog-table">
            <thead><tr><th>链路</th><th>积压/k</th><th>最老/时限</th><th>监控判定</th><th>处置</th></tr></thead>
            <tbody>
              <tr v-for="row in boardRows" :key="'backlog-' + row.common_addr" :class="{ alarm: row.timed_out }">
                <td>{{ row.peer_name }}<div class="muted">CA{{ row.common_addr }}</div></td>
                <td>{{ row.unacked }}/{{ row.k_max }}<div class="muted">改道 {{ row.diverted_frames }}</div></td>
                <td>{{ ageText(row.age_seconds) }}<div class="muted">限 {{ row.timeout_seconds }}s</div></td>
                <td>
                  <span class="health-badge" :class="row.health_code">{{ row.health_text }}</span>
                  <div class="muted" v-if="row.timed_out">{{ row.board_label }}</div>
                </td>
                <td>
                  <button v-if="row.can_clear" class="mini danger" :disabled="busy" @click="clearBacklog(row.common_addr)">清积压</button>
                  <span v-else class="muted">—</span>
                </td>
              </tr>
            </tbody>
          </table>
          <div class="error">{{ error }}</div>
        </div>
      </section>

      <aside class="bay">
        <h2>间隔树</h2>
        <div v-for="station in stations" :key="station.code">
          <div class="tree-station">{{ station.name }} · 公共地址 {{ station.common_addr }} · {{ station.link_phase }}</div>
          <div v-for="bay in station.bays" :key="bay.code" class="tree-bay" :class="{active: selected===bay.code}" @click="chooseBay(station, bay)">
            {{ bay.name }} · {{ bay.voltage_kv }}kV
            <div v-for="point in bay.points" :key="point.ioa" class="tree-point">{{ point.ioa }} {{ point.name }}</div>
          </div>
        </div>
      </aside>
      <section class="center">
        <div class="pane">
          <h2>帧入册台 <span class="h2-sub">字节入流 · 切帧 · 预览 · 入册</span></h2>
          <div class="form">
            <div class="rowline">
              <input class="grow" v-model="batchNo" placeholder="批次号"/>
              <button @click="fillSample">填入接地刀样例</button>
            </div>
            <textarea v-model="hexBody" placeholder="68 开头的 104 十六进制"></textarea>
            <input v-model="note" placeholder="备注，可写公共地址11"/>
            <div class="muted">{{ linkHint }}</div>
            <div class="rowline">
              <button :disabled="busy" @click="preview">预览</button>
              <button class="primary" :disabled="busy" @click="ingest">入册</button>
            </div>
            <div class="error">{{ error }}</div>
            <div class="muted">最近入箱 {{ inbox.length }} 批</div>
            <div v-for="row in inbox" :key="row.id" class="tree-point">{{ row.batch_no }} · {{ row.frame_count }} 帧 · {{ row.note }}</div>
          </div>
        </div>
        <div class="pane">
          <h2>即时译码</h2>
          <div class="decode">
            <div v-if="!frames.length" class="empty">预览或入册后，帧裁决显示在这里。</div>
            <article v-for="frame in frames" :key="frame.index" class="frame">
              <div :class="frame.disposition === 'quarantine' ? 'bad' : (frame.disposition === 'link' ? 'linkish' : 'ok')">
                #{{ frame.index }} {{ frame.kind }} · {{ frame.disposition === 'ledger' ? '入册' : (frame.disposition === 'link' ? '链路' : '隔离') }}
              </div>
              <div>{{ frame.summary }}</div>
              <div class="muted" v-if="frame.type_name">{{ frame.type_name }} · {{ frame.cot_name }} · IOA {{ frame.ioa }}</div>
              <div class="bad" v-if="frame.reason_text">{{ frame.reason_text }}</div>
              <div class="hex" v-if="frame.hex_slice">{{ frame.hex_slice }}</div>
            </article>
          </div>
        </div>
      </section>
      <section class="dock">
        <div class="dock-col">
          <h2>遥测册</h2>
          <table>
            <thead><tr><th>间隔</th><th>点号</th><th>值</th><th>品质</th><th>原因</th></tr></thead>
            <tbody>
              <tr v-for="row in visibleTelemetry" :key="row.id" @click="showRow(row)">
                <td>{{ row.bay_code }}</td>
                <td>{{ row.ioa }}</td>
                <td>{{ row.value_text }}</td>
                <td>{{ row.quality }}</td>
                <td>{{ row.cot_name }}</td>
              </tr>
            </tbody>
          </table>
          <div v-if="!visibleTelemetry.length" class="empty">这一侧还没有入册值。</div>
        </div>
        <div class="dock-col">
          <h2>隔离廊</h2>
          <table>
            <thead><tr><th>批次</th><th>原因</th><th>说明</th></tr></thead>
            <tbody>
              <tr v-for="row in visibleQuarantine" :key="row.id" @click="showRow(row)">
                <td>{{ row.batch_no }}</td>
                <td class="bad">{{ row.reason_code }}</td>
                <td>{{ row.reason_text }}</td>
              </tr>
            </tbody>
          </table>
          <div v-if="!visibleQuarantine.length" class="empty">隔离廊是空的。</div>
        </div>
        <div class="dock-col">
          <h2>链路窗</h2>
          <table>
            <thead><tr><th>对端</th><th>相位</th><th>待收</th><th>积压</th></tr></thead>
            <tbody>
              <tr v-for="row in links" :key="row.common_addr">
                <td>{{ row.peer_name }}</td>
                <td>{{ row.phase }}</td>
                <td>{{ row.expected_ns }}</td>
                <td>{{ row.unacked }}</td>
              </tr>
            </tbody>
          </table>
        </div>
      </section>
    </div>
  `,
}).mount("#app");
