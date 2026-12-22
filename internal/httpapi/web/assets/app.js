"use strict";

const REFRESH_MS = 3000;
const LABELS = { pending: "Waiting", delivering: "Delivering", delivered: "Delivered", failed: "Failed" };
const $ = (id) => document.getElementById(id);

// sessionStorage: the token goes away with the tab.
let token = sessionStorage.getItem("token");
let timer;
let latest = 0; // number of the newest refresh, so slower older ones are dropped
const drawn = {};

async function api(path, options = {}) {
  const res = await fetch("/v1" + path, { ...options, headers: { Authorization: "Bearer " + token } });
  const data = await res.json();
  if (res.status === 401) {
    signOut();
    throw new Error("That admin token was not accepted.");
  }
  if (!res.ok) throw new Error(data.error);
  return data;
}

function say(text, isError = false) {
  $("message").textContent = text;
  $("message").className = isError ? "error" : "";
  $("message").hidden = !text;
}

// el builds an element. Text always goes through textContent, never HTML.
function el(tag, className, ...children) {
  const node = document.createElement(tag);
  if (className) node.className = className;
  node.append(...children);
  return node;
}

function clipped(text, className = "") {
  const td = el("td", "clip " + className, text);
  td.title = text;
  return td;
}

function actionButton(id, label, action) {
  const b = el("button", "", label);
  b.type = "button";
  b.id = id;
  b.addEventListener("click", async () => {
    b.disabled = true;
    try {
      say(await action());
      await refresh();
    } catch (err) {
      say(err.message, true);
    } finally {
      b.disabled = false;
    }
  });
  return b;
}

// draw replaces the rows only when the data changed, and keeps keyboard focus.
function draw(id, data, rows, columns, emptyText) {
  const key = JSON.stringify(data);
  if (drawn[id] === key) return;
  drawn[id] = key;
  const focused = document.activeElement?.id;
  if (!rows.length) {
    const td = el("td", "empty", emptyText);
    td.colSpan = columns;
    rows = [el("tr", "", td)];
  }
  $(id).replaceChildren(...rows);
  if (focused) $(focused)?.focus();
}

const time = (iso) => (iso ? new Date(iso).toLocaleString() : "–");

function eventRow(e, names) {
  const action = el("td");
  if (e.status !== "delivering") {
    action.append(actionButton("replay-" + e.id, e.status === "pending" ? "Retry now" : "Replay", async () => {
      await api(`/events/${e.id}/replay`, { method: "POST" });
      return "Event queued for delivery.";
    }));
  }
  return el("tr", "",
    el("td", "", el("i", "dot " + e.status), LABELS[e.status]),
    el("td", "mono", e.id),
    clipped(names.get(e.endpoint_id) ?? e.endpoint_id),
    el("td", "num", String(e.attempts)),
    clipped(e.last_error ?? (e.last_status ? "HTTP " + e.last_status : "–")),
    el("td", "", time(e.received_at)),
    el("td", "", time(e.next_attempt_at)),
    action);
}

function endpointRow(ep) {
  const url = location.origin + ep.ingest_path;
  return el("tr", "",
    clipped(ep.name),
    clipped(ep.target_url),
    el("td", "mono", url),
    el("td", "", actionButton("replay-failed-" + ep.id, "Replay failed", async () => {
      const { replayed } = await api(`/endpoints/${ep.id}/replay-failed`, { method: "POST" });
      return replayed ? `Queued ${replayed} failed event${replayed === 1 ? "" : "s"}.` : "This endpoint has no failed events.";
    })));
}

async function refresh() {
  const mine = ++latest;
  const filter = $("filter").value;
  const [stats, events, endpoints] = await Promise.all([
    api("/stats"), api("/events?limit=20" + (filter ? "&status=" + filter : "")), api("/endpoints"),
  ]);
  if (mine !== latest) return;
  for (const [status, n] of Object.entries(stats)) $("n-" + status).textContent = n.toLocaleString();
  const names = new Map(endpoints.map((ep) => [ep.id, ep.name]));
  draw("events", [events, [...names]], events.map((e) => eventRow(e, names)), 8, filter ? "No events with this status." : "No events yet. Send a webhook to one of the URLs below.");
  draw("endpoints", endpoints, endpoints.map(endpointRow), 4, "No endpoints yet. Add the first one below.");
}

let offline = false;
async function tick() {
  clearTimeout(timer);
  if (!token) return;
  try {
    if (!document.hidden) await refresh();
    if (offline) say("");
    offline = false;
  } catch (err) {
    if (token) {
      offline = true;
      say("Could not refresh: " + err.message, true);
    } else {
      say(err.message, true);
    }
  }
  clearTimeout(timer);
  if (token) timer = setTimeout(tick, REFRESH_MS);
}

function show() {
  $("login").hidden = Boolean(token);
  $("app").hidden = $("sign-out").hidden = !token;
  if (!token) $("token").focus();
}

function signOut() {
  token = null;
  latest++;
  sessionStorage.removeItem("token");
  clearTimeout(timer);
  for (const id of ["events", "endpoints"]) {
    $(id).replaceChildren();
    delete drawn[id];
  }
  show();
}

$("login-form").addEventListener("submit", (ev) => {
  ev.preventDefault();
  token = $("token").value;
  sessionStorage.setItem("token", token);
  ev.target.reset();
  say("");
  show();
  tick();
});
$("sign-out").addEventListener("click", () => { signOut(); say(""); });
$("filter").addEventListener("change", tick);
document.addEventListener("visibilitychange", () => { if (!document.hidden) tick(); });
$("endpoint-form").addEventListener("submit", async (ev) => {
  ev.preventDefault();
  const form = ev.target;
  try {
    await api("/endpoints", { method: "POST", body: JSON.stringify(Object.fromEntries(new FormData(form))) });
    form.reset();
    say("Endpoint added.");
    await refresh();
  } catch (err) {
    say(err.message, true);
  }
});

show();
tick();
