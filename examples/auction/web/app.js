"use strict";
// The trading screen. The state comes over /ws: everything once, then changes. Texts of users only
// ever go into textContent.

const CATEGORIES = { art: ["Art", "🖼️"], collectibles: ["Collectibles", "🏺"], electronics: ["Electronics", "📷"], fashion: ["Fashion", "⌚"], vehicles: ["Vehicles", "🏎️"], other: ["Other", "📦"] };
const FILTERS = [["all", "All"], ["ending", "Ending soon"], ...Object.entries(CATEGORIES).map(([k, v]) => [k, v[0]]), ["ended", "Ended"]];
const MAX_ROWS = 100;
const MAX_FEED = 50;

const $ = (id) => document.getElementById(id);
const el = (tag, props = {}, ...children) => {
  const e = Object.assign(document.createElement(tag), props);
  e.append(...children);
  return e;
};
const svg = (tag, attributes, text) => {
  const e = document.createElementNS("http://www.w3.org/2000/svg", tag);
  for (const [k, v] of Object.entries(attributes)) e.setAttribute(k, v);
  if (text !== undefined) e.textContent = text;
  return e;
};
const store = {
  get: (key, otherwise) => { try { return JSON.parse(localStorage.getItem(key)) ?? otherwise; } catch { return otherwise; } },
  set: (key, value) => { try { localStorage.setItem(key, JSON.stringify(value)); } catch { /* private mode */ } },
};

const auctions = new Map();
let user = store.get("user", "");
let selected = null; // id
let detail = null; // { id, description, bids }
let filter = "all";
let sort = "ends";
let descending = false;
let tab = "bids";
let feed = [];
let links = {};
let skew = 0; // cluster clock - local clock
// Auctions this browser bid on, by user. The id alone may come again after a new cluster.
let myBids = store.get("bids", {});

// ---- formatting ----
const usd = new Intl.NumberFormat("en-US", { style: "currency", currency: "USD" });
const money = (cents) => usd.format(cents / 100);
const now = () => Date.now() + skew;
const clock = (ms) => new Date(ms - skew).toLocaleTimeString([], { hour12: false });
const isOpen = (a) => a.status === "open" && a.ends_ms > now();
const change = (a) => (a.price - a.start_price) / a.start_price * 100;
const changeText = (a) => a.bid_count ? `+${change(a).toFixed(change(a) < 1000 ? 2 : 0)}%` : "0.00%";
const icon = (a) => CATEGORIES[a.category][1];
function remaining(a) {
  if (a.status !== "open") return { sold: "Sold", unsold: "Unsold", canceled: "Canceled" }[a.status];
  const s = Math.max(0, Math.ceil((a.ends_ms - now()) / 1000));
  if (!s) return "Ending";
  const [d, h, m] = [Math.floor(s / 86400), Math.floor(s / 3600) % 24, Math.floor(s / 60) % 60];
  const two = (n) => String(n).padStart(2, "0");
  return d ? `${d}d ${h}h` : h ? `${h}h ${two(m)}m` : `${two(m)}:${two(s % 60)}`;
}
/** Cents from what was typed, or NaN. */
function cents(text) {
  const clean = text.replace(/[$,\s]/g, "");
  return /^\d+(\.\d{0,2})?$/.test(clean) ? Math.round(Number(clean) * 100) : NaN;
}
const plain = (c) => (c / 100).toFixed(2);

// ---- server ----
async function call(path, body) {
  const started = performance.now();
  let response, answer;
  try {
    response = await fetch(path, body && { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body) });
    answer = await response.json();
  } catch {
    return { ok: false, answer: { message: "The gateway does not answer" } };
  }
  return { ok: response.ok, answer, ms: performance.now() - started, trace: response.headers.get("x-trace-id") };
}

let retry = 500;
function connect() {
  const ws = new WebSocket(`${location.protocol === "https:" ? "wss" : "ws"}://${location.host}/ws`);
  ws.onmessage = (m) => {
    retry = 500;
    const message = JSON.parse(m.data);
    if (message.type === "snapshot") load(message); else message.events.forEach(apply);
    draw();
  };
  ws.onclose = () => {
    showConnection({ connected: false }, "Reconnecting");
    setTimeout(connect, retry);
    retry = Math.min(retry * 2, 8000);
  };
}

function load(message) {
  skew = message.now - Date.now();
  auctions.clear();
  for (const a of message.auctions) auctions.set(a.id, a);
  showConnection(message.cluster);
  const wanted = Number(location.hash.slice(1));
  if (!auctions.has(selected)) selected = null;
  if (selected === null) {
    const open = [...auctions.values()].filter(isOpen).sort((a, b) => b.bid_count - a.bid_count);
    select(auctions.has(wanted) ? wanted : open[0]?.id ?? null);
  } else {
    readDetail();
  }
}

function apply(e) {
  if (e.kind === "cluster") return showConnection(e);
  if (e.kind === "created") {
    auctions.set(e.auction.id, e.auction);
    note(e.auction, `listed by ${e.auction.seller}`, e.auction.start_price, e.auction.created_ms);
    if (selected === null) select(e.auction.id);
    return;
  }
  const a = auctions.get(e.id);
  if (!a) return;
  if (e.kind === "bid") {
    const before = a.leader;
    Object.assign(a, { price: e.bid.amount, leader: e.bid.bidder, bid_count: e.bid_count, ends_ms: e.ends_ms, min_next_bid: e.bid.amount + a.min_increment });
    a.flash = true;
    if (detail?.id === a.id && detail.count < e.bid_count) {
      detail.bids.push(e.bid);
      detail.count = e.bid_count;
      if (detail.bids.length > 50) detail.bids.shift();
    }
    if (e.bid.bidder === user) remember(a);
    else if (before === user && user) toast(false, "You were outbid", `${a.title}: ${money(a.price)}`);
    note(a, `bid by ${e.bid.bidder}`, e.bid.amount, e.bid.time_ms);
  } else {
    a.status = e.status;
    const won = e.status === "sold";
    note(a, won ? `sold to ${a.leader}` : e.status, a.price, now());
    if (won && a.leader === user) toast(true, "You won", `${a.title} for ${money(a.price)}`);
  }
}

const mark = (a) => `${a.id}:${a.created_ms}`;
function remember(a) {
  const mine = myBids[user] ??= [];
  if (mine.includes(mark(a))) return;
  mine.push(mark(a));
  mine.splice(0, mine.length - 200);
  store.set("bids", myBids);
}
function note(a, text, amount, time) {
  feed.unshift({ id: a.id, title: a.title, text, amount, time });
  feed.length = Math.min(feed.length, MAX_FEED);
}

function showConnection(c, text) {
  $("connection").className = c.connected ? "connection on" : "connection";
  $("connection").textContent = text ?? (!c.connected ? "No cluster" : c.standby ? "Running on the standby" : `Leader: member ${c.leader}`);
}

async function readDetail() {
  const id = selected;
  if (id === null) return;
  const { ok, answer } = await call(`/api/auctions/${id}`);
  if (!ok || selected !== id) return;
  detail = { id, description: answer.description, bids: answer.bids, count: answer.bid_count };
  draw();
}

function select(id) {
  selected = id;
  detail = null;
  typed = false;
  history.replaceState(null, "", id === null ? "/" : `#${id}`);
  const a = auctions.get(id);
  if (a) $("amount").value = plain(a.min_next_bid);
  setNote("");
  readDetail();
  draw();
}

// ---- drawing, at most once per frame ----
let scheduled = false;
function draw() {
  if (scheduled) return;
  scheduled = true;
  requestAnimationFrame(() => {
    scheduled = false;
    drawList();
    drawTicker();
    drawBook();
    drawOrder();
    drawChart();
    drawMine();
  });
}

const rows = new Map(); // id -> nodes, reused so that scrolling and focus survive
function row(a) {
  let r = rows.get(a.id);
  if (!r) {
    const title = el("b"), sub = el("small"), price = el("span"), pct = el("small"), ends = el("span"), sign = el("span", { className: "icon" });
    const root = el("button", { className: "row", onclick: () => select(a.id) },
      el("span", { className: "item" }, sign, el("span", {}, title, sub)), el("span", {}, price, el("br"), pct), ends);
    r = { root, title, sub, price, pct, ends, sign };
    rows.set(a.id, r);
  }
  r.sign.textContent = icon(a);
  r.title.textContent = a.title;
  r.sub.textContent = `${a.bid_count} ${a.bid_count === 1 ? "bid" : "bids"}`;
  r.price.textContent = money(a.price);
  r.pct.textContent = changeText(a);
  r.pct.className = a.bid_count ? "up" : "muted";
  r.root.classList.toggle("on", a.id === selected);
  if (a.flash) {
    a.flash = false;
    r.root.classList.remove("flash");
    void r.root.offsetWidth;
    r.root.classList.add("flash");
  }
  r.ends.textContent = remaining(a);
  r.ends.className = isOpen(a) ? (a.ends_ms - now() < 60000 ? "down" : "") : "muted";
  return r.root;
}

const SORTS = { title: (a) => a.title.toLowerCase(), price: (a) => a.price, ends: (a) => a.status === "open" ? a.ends_ms : Infinity };
function drawList() {
  const words = $("search").value.trim().toLowerCase();
  const shown = [...auctions.values()].filter((a) => {
    if (words && !`${a.title} ${a.seller}`.toLowerCase().includes(words)) return false;
    if (filter === "ended") return !isOpen(a);
    if (!isOpen(a)) return false;
    return filter === "all" || filter === a.category || (filter === "ending" && a.ends_ms - now() < 300000);
  });
  const key = SORTS[sort];
  shown.sort((a, b) => (key(a) < key(b) ? -1 : key(a) > key(b) ? 1 : b.id - a.id) * (descending ? -1 : 1));
  if (filter === "ended") shown.sort((a, b) => b.ends_ms - a.ends_ms);
  const nodes = shown.slice(0, MAX_ROWS).map(row);
  if (!shown.length) nodes.push(el("div", { className: "empty", textContent: words ? "Nothing matches" : filter === "all" ? "No open auctions. List an item to start one." : "Nothing here" }));
  if (shown.length > MAX_ROWS) nodes.push(el("div", { className: "empty", textContent: `${shown.length - MAX_ROWS} more, search to narrow the list` }));
  const list = $("list");
  if (nodes.length !== list.childNodes.length || nodes.some((n, i) => n !== list.childNodes[i])) {
    const focused = document.activeElement;
    list.replaceChildren(...nodes);
    if (list.contains(focused)) focused.focus({ preventScroll: true });
  }
  for (const id of rows.keys()) if (!auctions.has(id)) rows.delete(id);
}

function drawTicker() {
  const a = auctions.get(selected);
  $("t-icon").textContent = a ? icon(a) : "";
  $("t-title").textContent = a?.title ?? "No auction selected";
  $("t-title").title = a?.title ?? "";
  $("t-seller").textContent = a ? `#${a.id} · ${CATEGORIES[a.category][0]} · sold by ${a.seller}` : "";
  $("t-price").textContent = a ? money(a.price) : "–";
  $("t-price").className = a?.bid_count ? "big up" : "big";
  $("t-change").textContent = a ? changeText(a) : "–";
  $("t-change").className = a?.bid_count ? "up" : "";
  $("t-start").textContent = a ? money(a.start_price) : "–";
  $("t-step").textContent = a ? money(a.min_increment) : "–";
  $("t-bids").textContent = a ? a.bid_count.toLocaleString("en-US") : "–";
  $("t-ends").textContent = a ? remaining(a) : "–";
  $("t-ends").className = a && isOpen(a) && a.ends_ms - now() < 60000 ? "down" : "";
  $("description").textContent = detail?.description ?? "";
  document.title = a ? `${money(a.price)} | ${a.title} | Aeron Auction` : "Aeron Auction";
}

function drawBook() {
  const bids = detail?.bids ?? [];
  $("book-note").textContent = detail && detail.count > bids.length ? `latest ${bids.length} of ${detail.count.toLocaleString("en-US")}` : "";
  if (!bids.length) return $("book").replaceChildren(el("div", { className: "empty", textContent: "No bids yet" }));
  const [low, high] = [bids[0].amount, bids.at(-1).amount];
  $("book").replaceChildren(...bids.toReversed().map((b, i) => {
    const depth = el("i", { className: "depth" });
    depth.style.width = `${high === low ? 100 : 10 + 90 * (b.amount - low) / (high - low)}%`;
    return el("div", { className: `bid${b.bidder === user ? " me" : ""}${i ? "" : " lead"}` }, depth,
      el("span", { className: "up", textContent: money(b.amount) }),
      el("span", { className: "cut", textContent: b.bidder === user ? `${b.bidder} (you)` : b.bidder }),
      el("span", { textContent: clock(b.time_ms) }));
  }));
}

let sending = false;
let typed = false; // the amount is the user's own, not a suggestion
function drawOrder() {
  const a = auctions.get(selected);
  const open = !!a && isOpen(a);
  $("o-price").textContent = a ? money(a.price) : "–";
  $("o-min").textContent = open ? money(a.min_next_bid) : "–";
  // A suggested amount follows the price; one that was typed stays.
  if (open && !typed && !(cents($("amount").value) >= a.min_next_bid)) $("amount").value = plain(a.min_next_bid);
  const reason = !a ? "Select an auction" : !open ? (a.status === "sold" ? `Sold to ${a.leader} for ${money(a.price)}` : "This auction has ended")
    : a.seller === user ? "This is your item" : a.leader === user ? "You are the highest bidder" : "";
  const blocked = !open || a.seller === user;
  for (const c of $("bid-form").querySelectorAll("button, input")) c.disabled = blocked || sending;
  $("bid").textContent = user ? "Place bid" : "Choose a name to bid";
  if (!$("bid-note").classList.contains("bad") || blocked) setNote(reason);
}
function setNote(text, bad = false) {
  $("bid-note").textContent = text;
  $("bid-note").classList.toggle("bad", bad);
}

// ---- chart: the leading bid over time, one step line ----
let hover = null; // x in pixels
function drawChart() {
  const box = $("chart"), a = auctions.get(selected);
  const { width, height } = box.getBoundingClientRect();
  if (!a || !detail || width < 50) return box.replaceChildren();
  const all = detail.count <= detail.bids.length;
  $("chart-note").textContent = all ? "" : `latest ${detail.bids.length} bids`;
  const points = detail.bids.map((b) => ({ t: b.time_ms, v: b.amount, who: b.bidder }));
  if (all) points.unshift({ t: a.created_ms, v: a.start_price, who: "Start price" });
  const end = a.status === "open" ? Math.min(now(), a.ends_ms) : Math.min(a.ends_ms, Math.max(points.at(-1).t, a.ends_ms));
  const from = points[0].t, span = Math.max(end - from, 1000);
  const low = Math.min(...points.map((p) => p.v)), high = Math.max(...points.map((p) => p.v));
  const pad = Math.max((high - low) * 0.12, a.min_increment);
  const [bottom, top] = [Math.max(0, low - pad), high + pad];
  const right = 84, foot = 24, w = width - right - 10, h = height - foot - 12;
  const x = (t) => 10 + (t - from) / span * w, y = (v) => 12 + (top - v) / (top - bottom) * h;

  const s = svg("svg", { role: "img", "aria-label": `Price from ${money(low)} to ${money(high)}; the bids are listed beside the chart` });
  for (let i = 0; i <= 4; i++) {
    const v = bottom + (top - bottom) * i / 4;
    s.append(svg("line", { class: "grid", x1: 10, x2: 10 + w, y1: y(v), y2: y(v) }));
    if (Math.abs(y(v) - y(high)) > 14) s.append(svg("text", { x: 16 + w, y: y(v) + 4 }, money(v)));
  }
  const labels = width < 480 ? 2 : 4;
  for (let i = 0; i <= labels; i++) {
    const anchor = i === 0 ? "start" : i === labels ? "end" : "middle";
    s.append(svg("text", { x: 10 + w * i / labels, y: height - 6, "text-anchor": anchor }, clock(from + span * i / labels)));
  }
  let path = `M${x(from)},${y(points[0].v)}`;
  for (const p of points.slice(1)) path += `H${x(p.t)}V${y(p.v)}`;
  path += `H${x(from + span)}`;
  s.append(svg("path", { class: "area", d: `${path}V${12 + h}H${x(from)}Z` }), svg("path", { class: "line", d: path }));
  s.append(svg("circle", { class: "dot", cx: x(from + span), cy: y(high), r: 5 }));
  s.append(svg("text", { class: "last", x: 16 + w, y: y(high) + 4 }, money(high)));

  const nodes = [s];
  if (hover !== null) {
    const t = from + Math.min(1, Math.max(0, (hover - 10) / w)) * span;
    const p = points.findLast((q) => q.t <= t) ?? points[0];
    const at = x(t);
    s.append(svg("line", { class: "cross", x1: at, x2: at, y1: 12, y2: 12 + h }), svg("circle", { class: "dot", cx: at, cy: y(p.v), r: 5 }));
    const tip = el("div", { className: "tip" }, el("b", { textContent: money(p.v) }), el("small", { textContent: `${p.who} · ${clock(p.t)}` }));
    tip.style.top = "16px";
    if (at > width / 2) tip.style.right = `${width - at + 10}px`; else tip.style.left = `${at + 10}px`;
    nodes.push(tip);
  }
  box.replaceChildren(...nodes);
}

// ---- my bids, my listings, feed ----
function table(head, body) {
  return el("table", {}, el("thead", {}, el("tr", {}, ...head.map((t) => el("th", { textContent: t })))), el("tbody", {}, ...body));
}
const go = (id, title) => el("td", {}, el("button", { className: "link", textContent: title, onclick: () => select(id) }));
const cell = (text, className = "") => el("td", { textContent: text, className });
function standing(a) {
  if (a.status === "sold") return a.leader === user ? ["Won", "up"] : ["Lost", "muted"];
  return a.leader === user ? ["Leading", "up"] : ["Outbid", "down"];
}
let mineKey = "";
function drawMine() {
  for (const t of document.querySelectorAll("[data-tab]")) t.setAttribute("aria-selected", t.dataset.tab === tab);
  const mine = new Set(myBids[user] ?? []);
  const list = [...auctions.values()].reverse().filter((a) => tab === "bids" ? mine.has(mark(a)) : a.seller === user);
  // Leaves the buttons alone while nothing changed, so that they can be clicked.
  const key = JSON.stringify([tab, user, tab === "feed" ? feed : list.map((a) => [a.id, a.price, a.leader, remaining(a)])]);
  if (key === mineKey) return;
  mineKey = key;
  let content;
  if (tab === "feed") {
    content = feed.length && table(["Item", "Event", "Price", "Time"], feed.map((f) => el("tr", {}, go(f.id, f.title), cell(f.text), cell(money(f.amount)), cell(clock(f.time), "muted"))));
  } else if (tab === "bids") {
    content = list.length && table(["Item", "Price", "Status", "Ends in"], list.map((a) => el("tr", {}, go(a.id, a.title), cell(money(a.price)), cell(...standing(a)), cell(remaining(a), "muted"))));
  } else {
    content = list.length && table(["Item", "Price", "Bids", "Ends in", ""], list.map((a) => {
      const action = el("td");
      if (isOpen(a) && !a.bid_count) action.append(el("button", { className: "link down", textContent: "Cancel", onclick: () => cancel(a) }));
      return el("tr", {}, go(a.id, a.title), cell(money(a.price)), cell(a.bid_count), cell(remaining(a), "muted"), action);
    }));
  }
  const empty = { bids: "Your bids from this browser appear here", listings: "Items you list appear here", feed: "Waiting for bids" }[tab];
  $("mine").replaceChildren(content || el("div", { className: "empty", textContent: empty }));
}

// ---- actions ----
function toast(good, title, text, trace) {
  const t = el("div", { className: good ? "toast" : "toast bad" }, el("b", { textContent: title }), el("small", { textContent: text }));
  if (trace && links.grafana) {
    const query = { a: { datasource: "tempo", queries: [{ refId: "A", datasource: { type: "tempo", uid: "tempo" }, queryType: "traceql", query: trace }], range: { from: "now-1h", to: "now" } } };
    const href = `${links.grafana}/explore?schemaVersion=1&orgId=1&panes=${encodeURIComponent(JSON.stringify(query))}`;
    t.append(el("a", { href, target: "_blank", rel: "noopener", textContent: "View trace" }));
  }
  $("toasts").prepend(t);
  while ($("toasts").childNodes.length > 2) $("toasts").lastChild.remove();
  setTimeout(() => t.remove(), 5000);
}

async function placeBid(event) {
  event.preventDefault();
  if (!user) return askUser();
  const a = auctions.get(selected);
  const amount = cents($("amount").value);
  if (!a || sending) return;
  if (!Number.isFinite(amount)) return setNote("Enter an amount such as 120.50", true);
  if (amount < a.min_next_bid) return setNote(`Bid at least ${money(a.min_next_bid)}`, true);
  sending = true;
  drawOrder();
  const { ok, answer, ms, trace } = await call(`/api/auctions/${a.id}/bids`, { bidder: user, amount });
  sending = false;
  if (ok) {
    remember(a);
    toast(true, `Bid placed: ${money(amount)}`, `${a.title} · answered in ${ms.toFixed(0)} ms`, trace);
    setNote("");
    typed = false;
    $("amount").value = plain(amount + a.min_increment);
  } else {
    setNote(answer.min_next_bid ? `Someone was faster. Bid at least ${money(answer.min_next_bid)}` : answer.message, true);
    if (answer.min_next_bid) $("amount").value = plain(answer.min_next_bid);
  }
  draw();
}

async function cancel(a) {
  const { ok, answer, trace } = await call(`/api/auctions/${a.id}/cancel`, { user });
  toast(ok, ok ? "Auction canceled" : "Not canceled", ok ? a.title : answer.message, trace);
}

function askUser(then) {
  $("user-name").value = user;
  $("user-dialog").showModal();
  $("user-form").onsubmit = () => {
    user = $("user-name").value.trim();
    store.set("user", user);
    showUser();
    draw();
    then?.();
  };
}
const showUser = () => { $("user").textContent = user || "Choose a name"; };

async function sell(event) {
  event.preventDefault();
  const form = event.target, f = new FormData(form);
  const [start_price, min_increment] = [cents(f.get("start")), cents(f.get("step"))];
  const fail = (text) => { $("sell-note").textContent = text; $("sell-note").classList.add("bad"); };
  if (!(start_price > 0 && min_increment > 0)) return fail("Enter prices such as 100 or 99.50");
  const submit = form.querySelector(".primary");
  submit.disabled = true;
  const { ok, answer, trace } = await call("/api/auctions", {
    seller: user, title: f.get("title"), description: f.get("description"), category: f.get("category"),
    start_price, min_increment, duration_secs: Number(f.get("duration")),
  });
  submit.disabled = false;
  if (!ok) return fail(answer.message);
  $("sell-dialog").close();
  toast(true, "Auction started", f.get("title"), trace);
  form.reset();
  tab = "listings";
  if (auctions.has(answer.id)) select(answer.id); else { selected = null; location.hash = answer.id; }
}

// ---- start ----
for (const [key, label] of FILTERS) {
  $("filters").append(el("button", { textContent: label, onclick: () => { filter = key; press(); draw(); }, value: key }));
}
for (const [key, [label]] of Object.entries(CATEGORIES)) $("sell-form").elements.category.append(el("option", { value: key, textContent: label }));
function press() {
  for (const b of $("filters").children) b.setAttribute("aria-pressed", b.value === filter);
  for (const b of document.querySelectorAll("[data-sort]")) b.setAttribute("aria-pressed", b.dataset.sort === sort);
}
for (const b of document.querySelectorAll("[data-sort]")) {
  b.onclick = () => { descending = sort === b.dataset.sort && !descending; sort = b.dataset.sort; press(); draw(); };
}
for (const b of document.querySelectorAll("[data-tab]")) b.onclick = () => { tab = b.dataset.tab; draw(); };
for (const b of document.querySelectorAll("[data-close]")) b.onclick = () => b.closest("dialog").close();
for (const b of document.querySelectorAll("[data-steps]")) {
  b.onclick = () => { const a = auctions.get(selected); $("amount").value = plain(a.min_next_bid + b.dataset.steps * a.min_increment); setNote(""); draw(); };
}
const step = (n) => () => {
  const a = auctions.get(selected), amount = cents($("amount").value);
  $("amount").value = plain(Math.max(a.min_next_bid, (Number.isFinite(amount) ? amount : a.min_next_bid) + n * a.min_increment));
  setNote("");
  draw();
};
$("less").onclick = step(-1);
$("more").onclick = step(1);
$("amount").oninput = () => { typed = true; setNote(""); draw(); };
$("search").oninput = draw;
$("bid-form").onsubmit = placeBid;
$("sell-form").onsubmit = sell;
$("user").onclick = () => askUser();
$("sell").onclick = () => { const open = () => $("sell-dialog").showModal(); if (user) open(); else askUser(() => setTimeout(open)); };
$("chart").onpointermove = (e) => { hover = e.clientX - $("chart").getBoundingClientRect().left; drawChart(); };
$("chart").onpointerleave = () => { hover = null; drawChart(); };
addEventListener("resize", draw);
addEventListener("hashchange", () => { const id = Number(location.hash.slice(1)); if (auctions.has(id) && id !== selected) select(id); });
setInterval(draw, 1000);
showUser();
press();
connect();
call("/api/links").then(({ ok, answer }) => {
  if (!ok) return;
  links = answer;
  for (const [id, href] of [["grafana-link", links.grafana && `${links.grafana}/d/auction`], ["cluster-link", links.cluster]]) {
    if (href) Object.assign($(id), { href, hidden: false });
  }
});
