"use strict";

const $ = (id) => document.getElementById(id);
const VOLUME_COUNT = 8;

const state = {
  samples: [],
  hotfix: false,
  pid: null,
  pool: null,
  movedShards: new Set(),
  initialPlacement: null,
  pollTimer: null,
};

// ------------------------------------------------------------------ helpers
async function api(path, options) {
  const res = await fetch(path, Object.assign({ headers: { "Content-Type": "application/json" } }, options));
  let body = null;
  try { body = await res.json(); } catch (_) { body = {}; }
  if (!res.ok) {
    const err = new Error(body.error || ("HTTP " + res.status));
    err.payload = body;
    throw err;
  }
  return body;
}

function el(tag, cls, text) {
  const node = document.createElement(tag);
  if (cls) node.className = cls;
  if (text !== undefined && text !== null) node.textContent = String(text);
  return node;
}

function fmtSeconds(v) {
  if (v === null || v === undefined) return "—";
  return v.toFixed(2) + " s";
}

function placementOf(pool) {
  const map = {};
  if (!pool) return map;
  for (const vol of pool.volumes) {
    for (const s of vol.shards) map[s.id] = vol.volume;
  }
  return map;
}

// ---------------------------------------------------------------- rendering
function renderVolumes(pool) {
  state.pool = pool;
  const grid = $("volume-grid");
  grid.textContent = "";
  const held = {};
  if (pool && pool.held) Object.assign(held, pool.held);
  for (const vol of pool.volumes) {
    const card = el("div", "volume");
    if (held[String(vol.volume)]) card.classList.add("busy");
    const head = el("div", "vhead");
    head.appendChild(el("span", "name", "卷 " + vol.volume));
    head.appendChild(el("span", "bytes", vol.bytes + " B / " + vol.shards.length + " 片"));
    card.appendChild(head);
    const shards = el("div", "shards");
    for (const s of vol.shards) {
      const chip = el("span", "shard");
      const dot = el("span", "dot " + (state.movedShards.has(s.id) ? "moved" : "home"));
      chip.appendChild(dot);
      chip.appendChild(document.createTextNode(s.id));
      chip.title = s.id + " · " + s.size + " B · " + s.sha256.slice(0, 16) + "…";
      shards.appendChild(chip);
    }
    if (!vol.shards.length) shards.appendChild(el("span", "empty", "（空）"));
    card.appendChild(shards);
    const holder = held[String(vol.volume)];
    if (holder) card.appendChild(el("div", "vhint", "由 " + holder + " 持有"));
    grid.appendChild(card);
  }
  renderShardOptions(pool);
}

function renderShardOptions(pool) {
  const placement = placementOf(pool);
  const list = $("shard-list");
  list.textContent = "";
  const ids = Object.keys(placement).sort();
  for (const id of ids) {
    const opt = el("option");
    opt.value = id;
    opt.label = "卷 " + placement[id];
    list.appendChild(opt);
  }
  const input = $("shard-input");
  if (!input.value && ids.length) input.value = "S-00";
}

function renderInvariants(inv) {
  const box = $("invariants");
  box.textContent = "";
  if (!inv) return;
  box.appendChild(el("span", null, "总字节 " + inv.total_bytes));
  const sha = el("span", inv.unique_placement ? "ok" : "bad", "SHA " + inv.total_sha256.slice(0, 16) + "…");
  box.appendChild(sha);
  const place = el("span", inv.unique_placement ? "ok" : "bad",
    inv.unique_placement ? "单份放置 ✓" : ("重复 " + inv.duplicated_shards + " / 缺失 " + inv.missing_shards));
  box.appendChild(place);
  box.appendChild(el("span", null, "分片 " + inv.shard_count));
}

function renderStatus(st) {
  state.hotfix = st.hotfix_enabled;
  state.pid = st.pid;
  $("pid-value").textContent = st.pid;
  $("slot-used").textContent = st.slots.used + " / " + st.slots.total;
  $("incomplete-count").textContent = st.incomplete_count;
  $("deadlock-count").textContent = st.deadlock_count;
  $("queued-count").textContent = st.queued_count;
  $("slotbar-fill").style.width = Math.min(100, (st.slots.used / st.slots.total) * 100) + "%";
  $("diag-stamp").textContent = new Date().toLocaleTimeString();

  renderDeadlocks(st.deadlocks);
  renderOutside(st.outside);
  renderQueue(st.waiting_slot);

  $("hotfix-btn").textContent = st.hotfix_enabled ? "热修已启用" : "启用热修";
  $("hotfix-btn").classList.toggle("on", st.hotfix_enabled);
  $("hotfix-btn").disabled = st.hotfix_enabled;
  const busy = st.incomplete_count > 0 || st.queued_count > 0;
  $("disable-btn").disabled = !st.hotfix_enabled || busy;
  $("disable-btn").title = (st.hotfix_enabled && busy) ? "有在途或排队请求时禁止撤除热修" : "";
}

function renderDeadlocks(deadlocks) {
  const box = $("deadlock-list");
  box.textContent = "";
  if (!deadlocks || !deadlocks.length) {
    box.appendChild(el("div", "empty", "无死锁环"));
    return;
  }
  for (const d of deadlocks) {
    const card = el("div", "card deadlock");
    const head = el("div", "head");
    head.appendChild(el("span", "rid", d.size + " 卷环 · " + d.request_ids.join(" ⇄ ")));
    head.appendChild(el("span", "tag", "请求号 / 分片"));
    card.appendChild(head);
    const chain = el("div", "chain");
    for (const m of d.members) {
      const row = el("div", "row");
      row.appendChild(el("span", "rid", m.request_id));
      const mid = el("span", "meta");
      mid.appendChild(el("span", "vol hold", "持 " + m.holds_volume));
      mid.appendChild(document.createTextNode("  等 "));
      mid.appendChild(el("span", "vol wait", m.waits_volume === null ? "?" : "卷 " + m.waits_volume));
      mid.appendChild(document.createTextNode("  · " + m.shard));
      row.appendChild(mid);
      row.appendChild(el("span", "meta", "等待 " + fmtSeconds(m.wait_seconds)));
      chain.appendChild(row);
    }
    card.appendChild(chain);
    box.appendChild(card);
  }
}

function renderOutside(outside) {
  const box = $("outside-list");
  box.textContent = "";
  if (!outside || !outside.length) {
    box.appendChild(el("div", "empty", "无环外受阻请求"));
    return;
  }
  for (const o of outside) {
    const card = el("div", "card " + (o.kind === "blocked" ? "blocked" : ""));
    const head = el("div", "head");
    head.appendChild(el("span", "rid", o.request_id));
    head.appendChild(el("span", "tag", (o.kind === "blocked" ? "受阻" : "持有中") + " · " + o.shard));
    card.appendChild(head);
    const row = el("div", "row");
    row.appendChild(el("span", "rid", o.src_volume + " → " + o.dst_volume));
    const mid = el("span", "meta");
    mid.appendChild(el("span", "vol hold", "持 " + o.holds_volume));
    if (o.waits_volume !== null && o.waits_volume !== undefined) {
      mid.appendChild(document.createTextNode("  等 "));
      mid.appendChild(el("span", "vol wait", "卷 " + o.waits_volume));
      if (o.blocked_by) mid.appendChild(document.createTextNode(" 被 " + o.blocked_by));
    }
    row.appendChild(mid);
    row.appendChild(el("span", "meta", "等待 " + fmtSeconds(o.wait_seconds)));
    card.appendChild(row);
    box.appendChild(card);
  }
}

function renderQueue(items) {
  const box = $("queue-list");
  box.textContent = "";
  if (!items || !items.length) {
    box.appendChild(el("div", "empty", "无排队请求"));
    return;
  }
  for (const q of items) {
    const card = el("div", "card");
    const head = el("div", "head");
    head.appendChild(el("span", "rid", q.request_id));
    head.appendChild(el("span", "tag", (q.reason === "slot" ? "等槽" : "等卷") + " · " + q.shard));
    card.appendChild(head);
    const row = el("div", "row");
    row.appendChild(el("span", "rid", q.src_volume + " → " + q.dst_volume));
    row.appendChild(el("span", "meta", "已排队"));
    row.appendChild(el("span", "meta", fmtSeconds(q.wait_seconds)));
    card.appendChild(row);
    box.appendChild(card);
  }
}

// ------------------------------------------------------------------- refresh
async function refresh() {
  try {
    const [status, pool] = await Promise.all([api("/api/status"), api("/api/pool")]);
    renderStatus(status);
    renderVolumes(pool);
    renderInvariants(pool.invariants);
    if (!state.initialPlacement) state.initialPlacement = placementOf(pool);
  } catch (err) {
    $("diag-stamp").textContent = "刷新失败: " + err.message;
  }
}

function note(text, kind) {
  const msg = $("form-msg");
  msg.textContent = text;
  msg.className = "msg " + (kind || "");
  clearTimeout(note._t);
  note._t = setTimeout(() => { msg.textContent = ""; msg.className = "msg"; }, 6000);
}

function hotfixNote(text, kind) {
  const msg = $("hotfix-msg");
  msg.textContent = text;
  msg.className = "msg " + (kind || "");
}

// ---------------------------------------------------------------- actions
async function submitRequest() {
  const src = Number($("src-volume").value);
  const dst = Number($("dst-volume").value);
  const shard = $("shard-input").value.trim();
  $("submit-btn").disabled = true;
  try {
    const res = await api("/api/request", {
      method: "POST",
      body: JSON.stringify({ src: src, dst: dst, shard: shard }),
    });
    if (res.status) renderStatus(res.status);
    if (res.pool) { renderVolumes(res.pool); renderInvariants(res.pool.invariants); }
    if (res.state === "done" || res.moved) {
      state.movedShards.add(shard);
      note("已搬移 " + shard + "：卷" + src + " → 卷" + dst + "（" + res.request_id + "）", "ok");
    } else if (res.state === "rejected") {
      note("拒收（" + (res.error || "执行失败") + "），两卷未改动", "err");
    } else {
      const where = res.state === "incomplete" ? "已占源卷、等待目标卷" : "已排队等槽";
      note("已接收 " + res.request_id + "（" + where + "）", "warn");
    }
    await refresh();
  } catch (err) {
    const payload = err.payload || {};
    const labels = {
      SAME_VOLUME: "同卷调拨",
      VOLUME_OUT_OF_RANGE: "卷号越界",
      SHARD_UNKNOWN: "分片号不存在",
      SHARD_NOT_ON_SOURCE: "执行时源卷无该分片",
      SHARD_ALREADY_AT_DESTINATION: "分片已在目标卷",
      BAD_REQUEST: "参数不完整",
    };
    note("拒收（" + (labels[payload.error] || payload.error || err.message) + "），两卷未改动", "err");
    await refresh();
  } finally {
    $("submit-btn").disabled = false;
  }
}

async function runSample(id) {
  try {
    const res = await api("/api/sample/" + encodeURIComponent(id), { method: "POST" });
    if (res.status) renderStatus(res.status);
    if (res.pool) { renderVolumes(res.pool); renderInvariants(res.pool.invariants); }
    const states = res.states || {};
    const total = res.accepted.length + res.rejected.length;
    const done = Object.values(states).filter((v) => v === "done").length;
    const incomplete = Object.values(states).filter((v) => v === "incomplete").length;
    const queued = Object.values(states).filter((v) => v === "queued").length;
    let text = "样例 " + id + "：接收 " + res.accepted.length + " / " + total;
    if (incomplete) text += "，占卷等待 " + incomplete;
    if (queued) text += "，排队 " + queued;
    if (done) text += "，完成 " + done;
    if (res.rejected.length) text += "，拒收 " + res.rejected.length;
    note(text, (incomplete || queued) ? "warn" : "ok");
    await refresh();
  } catch (err) {
    note("样例失败：" + err.message, "err");
  }
}

async function enableHotfix() {
  $("hotfix-btn").disabled = true;
  const before = state.pid;
  try {
    const res = await api("/api/hotfix/enable", { method: "POST" });
    if (res.status) renderStatus(res.status);
    if (res.pool) { renderVolumes(res.pool); renderInvariants(res.pool.invariants); }
    if (res.status) {
      for (const h of (res.status.history_tail || [])) {
        if (h.moved) state.movedShards.add(h.shard);
      }
    }
    const pidNote = before === res.pid ? "PID " + res.pid + " 不变" : "PID " + before + " → " + res.pid;
    hotfixNote("热修已启用（" + pidNote + "）。原卡死/排队请求 " + res.retried +
      " 个全部零失败完成，仍待办 " + res.still_pending.length + " 个。", "ok");
    await refresh();
  } catch (err) {
    hotfixNote("启用失败：" + err.message, "err");
  }
}

async function disableHotfix() {
  $("disable-btn").disabled = true;
  try {
    const res = await api("/api/hotfix/disable", { method: "POST" });
    if (res.status) renderStatus(res.status);
    if (res.disabled) {
      hotfixNote("热修已撤除（PID " + res.pid + " 不变），已搬分片保留；并发反向调拨可再次复现死锁。", "ok");
    }
    await refresh();
  } catch (err) {
    const p = err.payload || {};
    if (p.error === "HOTFIX_BUSY") {
      hotfixNote("撤除被拒绝：仍有 " + p.pending + " 个在途或排队请求。", "err");
    } else {
      hotfixNote("撤除失败：" + (p.error || err.message), "err");
    }
    await refresh();
  }
}

async function dispatch() {
  try {
    const res = await api("/api/dispatch", { method: "POST" });
    renderStatus(res);
    if (res.pool) renderVolumes(res.pool);
    note("已推进调度。", "ok");
    await refresh();
  } catch (err) {
    note("推进失败：" + err.message, "err");
  }
}

async function resetAll() {
  if (!confirm("重置将恢复初始分片布局并清空热修状态，确定继续？")) return;
  try {
    const res = await api("/api/reset", { method: "POST" });
    state.movedShards.clear();
    state.initialPlacement = null;
    hotfixNote("已重置到初始布局。", "ok");
    if (res.pool) renderVolumes(res.pool);
    if (res.status) renderStatus(res.status);
    await refresh();
  } catch (err) {
    const p = err.payload || {};
    hotfixNote(p.error === "BUSY" ? "仍有在途请求，无法重置。" : ("重置失败：" + (p.error || err.message)), "err");
    await refresh();
  }
}

function buildVolumeSelects() {
  for (const id of ["src-volume", "dst-volume"]) {
    const sel = $(id);
    for (let i = 0; i < VOLUME_COUNT; i++) {
      const opt = el("option", null, "卷 " + i);
      opt.value = String(i);
      sel.appendChild(opt);
    }
  }
  $("src-volume").value = "0";
  $("dst-volume").value = "1";
}

async function loadSamples() {
  const data = await api("/api/samples");
  state.samples = data.samples;
  const box = $("sample-buttons");
  box.textContent = "";
  for (const s of data.samples) {
    const btn = el("button", "sample");
    btn.appendChild(el("span", "t", s.label));
    btn.appendChild(el("span", "d", s.description));
    btn.addEventListener("click", () => runSample(s.id));
    box.appendChild(btn);
  }
}

function startPolling() {
  if (state.pollTimer) clearInterval(state.pollTimer);
  state.pollTimer = setInterval(refresh, 1500);
}

async function init() {
  buildVolumeSelects();
  $("submit-btn").addEventListener("click", submitRequest);
  $("hotfix-btn").addEventListener("click", enableHotfix);
  $("disable-btn").addEventListener("click", disableHotfix);
  $("dispatch-btn").addEventListener("click", dispatch);
  $("reset-btn").addEventListener("click", resetAll);
  $("shard-input").addEventListener("keydown", (e) => { if (e.key === "Enter") submitRequest(); });
  try {
    const health = await api("/api/health");
    state.hotfix = health.hotfix_enabled;
    $("pid-value").textContent = health.pid;
  } catch (err) {
    note("无法连接服务：" + err.message, "err");
  }
  await loadSamples();
  await refresh();
  startPolling();
}

document.addEventListener("DOMContentLoaded", init);
