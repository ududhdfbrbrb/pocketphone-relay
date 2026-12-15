// PocketPhone relay: lets PocketPhone calls, video calls, messages and contacts work on ANY Minecraft server,
// as long as both players have the mod. Players log in with the same Mojang check Minecraft servers use,
// so nobody can pretend to be someone else.
//
//   npm install
//   node relay.js            (listens on PORT, default 8787)
//
// Put the address in the phone: Settings > Voice & Network > relay, e.g. ws://your-ip:8787 or wss://your-host

const http = require("http");
const https = require("https");
const crypto = require("crypto");
const fs = require("fs");
const path = require("path");
const { WebSocketServer } = require("ws");

const PORT = parseInt(process.env.PORT || "8787", 10);
const DATA = process.env.DATA_FILE || path.join(__dirname, "pocketphone-data.json");
const ALLOW_OFFLINE = process.env.ALLOW_OFFLINE === "1"; // testing only: skip the Mojang check
const RING_MS = 30000;
const MAX_THREAD = 200, MAX_HISTORY = 60;

// ---------------------------------------------------------------- storage
let db = { players: {}, names: {}, numbers: {}, skins: {} };
try { db = Object.assign(db, JSON.parse(fs.readFileSync(DATA, "utf8"))); } catch (_) {}
let dirty = false;
setInterval(() => { if (dirty) { dirty = false; fs.writeFile(DATA, JSON.stringify(db), () => {}); } }, 10000);
const save = () => { dirty = true; };

function pdata(id) {
  if (!db.players[id]) db.players[id] = { contacts: [], threads: {}, history: [], dnd: false, blocked: [] };
  return db.players[id];
}
function number(id, cc) {
  // the number starts with the player's own country code (sent by their client), e.g. +420 for Czechia
  cc = /^\+\d{1,4}$/.test(String(cc || "")) ? cc : null;
  if (cc && db.numbers[id] && !db.numbers[id].startsWith(cc + " ")) delete db.numbers[id];
  if (!db.numbers[id]) {
    // same idea as the server mod: a fixed fake number from the UUID
    const h = BigInt("0x" + id.replace(/-/g, "").slice(0, 15));
    const n = (h % 900n) + 100n, a = (h / 1000n) % 1000n, b = (h / 1000000n) % 1000n;
    db.numbers[id] = `${cc || "+44"} ${n} ${String(a).padStart(3, "0")} ${String(b).padStart(3, "0")}`;
    save();
  }
  return db.numbers[id];
}
const nameOf = (id) => db.names[id] || id.slice(0, 8);
function putSkin(o, id) { const s = db.skins[id]; if (s) { o.tex = s.v; if (s.s) o.sig = s.s; } return o; }
function findByName(n) { n = n.toLowerCase(); for (const [id, nm] of Object.entries(db.names)) if (nm.toLowerCase() === n) return id; return null; }
function findByNumber(s) { const d = s.replace(/[^0-9]/g, ""); if (!d) return null; for (const [id, nb] of Object.entries(db.numbers)) if (nb.replace(/[^0-9]/g, "") === d) return id; return null; }
const isBlocked = (owner, other) => pdata(owner).blocked.includes(other);

// ---------------------------------------------------------------- live users
const users = new Map(); // uuid -> { ws, name, server, mic }
const rooms = new Map(); // room code -> Set of uuids
function roomCast(code, from, o) {
  const set = rooms.get(code); if (!set) return;
  const msg = Object.assign({ t: "room", room: code, from, name: nameOf(from) }, o);
  for (const id of set) if (id !== from) send(id, msg);
}
function send(id, o) { const u = users.get(id); if (u && u.ws.readyState === 1) u.ws.send(JSON.stringify(o)); }
function toast(id, text) { send(id, { t: "toast", text }); }

function withNames(arr) { return arr.map((e) => putSkin(Object.assign({}, e, { name: nameOf(e.id), number: number(e.id) }), e.id)); }

function sync(id) {
  const d = pdata(id);
  send(id, {
    t: "sync", number: number(id), dnd: d.dnd, voiceMod: true, meetHidden: !!d.meetHidden,
    contacts: withNames(d.contacts), history: withNames(d.history), blocked: d.blocked,
    threads: Object.entries(d.threads).map(([w, m]) => putSkin({ with: w, name: nameOf(w), m }, w)),
  });
}
function sendHistory(id) { send(id, { t: "history", history: withNames(pdata(id).history) }); }

// "online" = people on the same Minecraft server as you, plus your contacts wherever they are
function online(id) {
  const me = users.get(id); if (!me) return;
  const mine = new Set(pdata(id).contacts.map((c) => c.id));
  const list = [];
  for (const [uid, u] of users) {
    if (uid === id) continue;
    if (u.server === me.server || mine.has(uid)) list.push(putSkin({ id: uid, name: u.name, number: number(uid), phone: true }, uid));
  }
  send(id, { t: "online", players: list });
}
const onlineAll = () => { for (const id of users.keys()) online(id); };

// "Meet": everyone online with PocketPhone right now, anywhere (unless they hid themselves)
function discover(id) {
  const me = users.get(id); if (!me) return;
  const mine = new Set(pdata(id).contacts.map((c) => c.id));
  const list = [];
  for (const [uid, u] of users) {
    if (uid === id) continue;
    if (pdata(uid).meetHidden && !mine.has(uid)) continue;
    if (isBlocked(uid, id) || isBlocked(id, uid)) continue;
    list.push(putSkin({ id: uid, name: u.name, number: number(uid), same: !!me.server && u.server === me.server, busy: byPlayer.has(uid), since: u.since, contact: mine.has(uid) }, uid));
  }
  list.sort((a, b) => (b.same - a.same) || (b.since - a.since));
  send(id, { t: "discover", players: list.slice(0, 150), total: users.size });
}

function addHistory(owner, other, kind, video, dur) {
  const h = pdata(owner).history;
  h.push({ id: other, kind, video, time: Date.now(), dur: dur || 0 });
  while (h.length > MAX_HISTORY) h.shift();
  save();
}
function addMessage(owner, other, me, text, read) {
  const th = (pdata(owner).threads[other] = pdata(owner).threads[other] || []);
  const m = { me, text, time: Date.now(), read };
  th.push(m);
  while (th.length > MAX_THREAD) th.shift();
  save();
  return m;
}

// ---------------------------------------------------------------- calls
const calls = new Map();    // callId -> call
const byPlayer = new Map(); // uuid -> call
const other = (c, p) => (p === c.caller ? c.callee : c.caller);
const cam = (c, p) => (p === c.caller ? c.camCaller : c.camCallee);
const muted = (c, p) => (p === c.caller ? c.muteCaller : c.muteCallee);

function base(c, who) {
  const o = other(c, who);
  return putSkin({ t: "call", id: c.id, peer: o, name: nameOf(o), number: number(o), video: c.video }, o);
}
function state(c) {
  for (const who of [c.caller, c.callee]) {
    const o = base(c, who);
    o.state = c.active ? "active" : who === c.caller ? "outgoing" : "incoming";
    o.camMe = cam(c, who); o.camPeer = cam(c, other(c, who));
    o.muted = muted(c, who); o.peerMuted = muted(c, other(c, who));
    o.speaker = c.speaker; o.since = c.since || 0; o.serverNow = Date.now();
    o.voiceMod = true;
    o.voiceMe = !!(users.get(who) || {}).mic;
    o.voicePeer = !!(users.get(other(c, who)) || {}).mic;
    send(who, o);
  }
  callers();
}
function finish(c, rCaller, rCallee) {
  clearTimeout(c.timer);
  calls.delete(c.id); byPlayer.delete(c.caller); byPlayer.delete(c.callee);
  for (const [who, why] of [[c.caller, rCaller], [c.callee, rCallee]]) {
    const o = base(c, who); o.state = "ended"; o.reason = why;
    if (c.active) o.dur = Date.now() - c.since;
    send(who, o); sendHistory(who);
  }
  callers();
}
function callers() {
  // tell people on the same server who is holding a phone (for the 3rd person pose)
  const list = [];
  for (const c of calls.values()) {
    if (c.active) { list.push({ id: c.caller, mode: c.camCaller ? "video" : "voice" }, { id: c.callee, mode: c.camCallee ? "video" : "voice" }); }
    else list.push({ id: c.caller, mode: "voice" });
  }
  for (const id of users.keys()) send(id, { t: "callers", list });
}
function startCall(me, to, video) {
  const name = nameOf(to);
  if (me === to) return toast(me, "You can't call yourself");
  if (byPlayer.has(me)) return toast(me, "You're already in a call");
  let fail = null;
  if (!users.has(to)) fail = name + " is offline";
  else if (isBlocked(to, me)) fail = "Call failed";
  else if (pdata(to).dnd) fail = name + " has Do Not Disturb on";
  else if (byPlayer.has(to)) fail = name + " is busy";
  if (fail) {
    addHistory(me, to, "out", video, 0);
    send(me, putSkin({ t: "call", state: "ended", peer: to, name, number: number(to), video, reason: fail }, to));
    if (users.has(to) && !isBlocked(to, me)) { addHistory(to, me, "missed", video, 0); sendHistory(to); if (!pdata(to).dnd) toast(to, "Missed call from " + nameOf(me)); }
    return sendHistory(me);
  }
  const c = { id: crypto.randomUUID(), caller: me, callee: to, video, active: false, camCaller: video, camCallee: video, muteCaller: false, muteCallee: false, speaker: false };
  c.timer = setTimeout(() => {
    if (calls.has(c.id) && !c.active) { addHistory(c.caller, c.callee, "out", c.video, 0); addHistory(c.callee, c.caller, "missed", c.video, 0); finish(c, "No answer", "Missed call"); }
  }, RING_MS);
  calls.set(c.id, c); byPlayer.set(me, c); byPlayer.set(to, c);
  state(c);
}
function hangUp(p) {
  const c = byPlayer.get(p); if (!c) return;
  if (!c.active) {
    if (p === c.callee) { addHistory(c.caller, c.callee, "out", c.video, 0); addHistory(c.callee, c.caller, "declined", c.video, 0); return finish(c, "Declined", "Declined"); }
    addHistory(c.caller, c.callee, "out", c.video, 0); addHistory(c.callee, c.caller, "missed", c.video, 0);
    return finish(c, "Cancelled", "Missed call");
  }
  const dur = Date.now() - c.since;
  addHistory(c.caller, c.callee, "out", c.video, dur); addHistory(c.callee, c.caller, "in", c.video, dur);
  finish(c, "Call ended", "Call ended");
}

// ---------------------------------------------------------------- messages from phones
function handle(me, m) {
  const d = pdata(me);
  switch (m.t) {
    case "hello": sync(me); onlineAll(); callers(); break;
    case "call": startCall(me, m.to, !!m.video); break;
    case "call_number": { const id = findByNumber(m.number || "") || findByName(m.number || ""); if (id) startCall(me, id, !!m.video); else toast(me, "Number not found"); break; }
    case "accept": { const c = byPlayer.get(me); if (c && !c.active && c.callee === me) { c.active = true; c.since = Date.now(); c.camCallee = c.video && !!m.video; clearTimeout(c.timer); state(c); } break; }
    case "decline": { const c = byPlayer.get(me); if (c && !c.active && c.callee === me) hangUp(me); break; }
    case "end": hangUp(me); break;
    case "mute": { const c = byPlayer.get(me); if (c) { if (me === c.caller) c.muteCaller = !!m.on; else c.muteCallee = !!m.on; state(c); } break; }
    case "speaker": { const c = byPlayer.get(me); if (c) { c.speaker = !!m.on; state(c); } break; }
    case "camera": { const c = byPlayer.get(me); if (c) { if (me === c.caller) c.camCaller = !!m.on; else c.camCallee = !!m.on; state(c); } break; }
    case "mic": { const u = users.get(me); if (u) u.mic = !!m.ok; const c = byPlayer.get(me); if (c) state(c); break; }
    case "pose_up": case "scene_up": {
      // video: forward your own pose / camera picture to the other person if your camera is on
      const c = byPlayer.get(me); if (!c || !c.active || !cam(c, me)) break;
      const o = Object.assign({}, m, { t: m.t === "pose_up" ? "pose" : "scene", peer: me });
      send(other(c, me), o); break;
    }
    case "msg": {
      const to = m.to; let text = String(m.text || "").trim().slice(0, 500);
      if (!text || to === me) break;
      const mine = addMessage(me, to, true, text, true);
      send(me, putSkin({ t: "msg", with: to, name: nameOf(to), m: mine }, to));
      if (isBlocked(to, me)) break;
      const theirs = addMessage(to, me, false, text, false);
      send(to, putSkin({ t: "msg", with: me, name: nameOf(me), m: theirs, notify: !pdata(to).dnd }, me));
      break;
    }
    case "read": for (const x of d.threads[m.with] || []) x.read = true; save(); break;
    case "del_thread": delete d.threads[m.with]; save(); sync(me); break;
    case "contact_add": {
      const id = m.id || findByName(String(m.name || "").trim());
      if (!id) { toast(me, "No player called " + m.name + " has used PocketPhone yet"); break; }
      if (id === me) { toast(me, "That's you"); break; }
      const ex = d.contacts.find((c) => c.id === id);
      if (ex) { if (m.nick) ex.nick = m.nick; } else d.contacts.push({ id, nick: m.nick || "", fav: false });
      save(); sync(me); online(me); toast(me, "Saved " + nameOf(id)); break;
    }
    case "contact_remove": d.contacts = d.contacts.filter((c) => c.id !== m.id); save(); sync(me); break;
    case "contact_fav": for (const c of d.contacts) if (c.id === m.id) c.fav = !!m.on; save(); sync(me); break;
    case "block": d.blocked = d.blocked.filter((x) => x !== m.id); if (m.on) d.blocked.push(m.id); save(); sync(me); break;
    case "clear_history": d.history = []; save(); sync(me); break;
    case "dnd": d.dnd = !!m.on; save(); sync(me); break;
    case "discover": discover(me); break;
    case "meet_hidden": d.meetHidden = !!m.on; save(); sync(me); break;
    case "ping": send(me, { t: "pong", ts: m.ts, n: users.size }); break;
    case "app": {
      // app-to-app messages (mail, bank transfers, invites...). "toName" lets mail use a username address.
      let to = String(m.to || "");
      if (!to && m.toName) to = findByName(String(m.toName)) || "";
      if (!to) { send(me, { t: "app", app: m.app, from: "", d: { error: "No PocketPhone user called " + m.toName } }); break; }
      if (to === me && !m.self) break;
      if (isBlocked(to, me)) break;
      const o = { t: "app", app: String(m.app || "").slice(0, 32), from: me, name: nameOf(me), d: m.d || {} };
      if (JSON.stringify(o).length > 60000) break;
      if (users.has(to)) send(to, o);
      else { const p = pdata(to); p.inbox = (p.inbox || []).concat([o]).slice(-150); save(); }
      send(me, { t: "app_ok", app: o.app, to, name: nameOf(to), ref: m.ref || "" });
      break;
    }
    case "room": {
      // shared live spaces (drawing together, group chats): join / leave / msg broadcast to everyone in the room
      const code = String(m.room || "").slice(0, 40); if (!code) break;
      if (m.a === "join") {
        if (!rooms.has(code)) rooms.set(code, new Set());
        const set = rooms.get(code); if (set.size >= 24) { toast(me, "That room is full"); break; }
        set.add(me);
        send(me, { t: "room", room: code, a: "members", d: { list: [...set].map((id) => ({ id, name: nameOf(id) })) } });
        roomCast(code, me, { a: "join" });
      } else if (m.a === "leave") {
        const set = rooms.get(code); if (set && set.delete(me)) roomCast(code, me, { a: "leave" });
        if (set && !set.size) rooms.delete(code);
      } else {
        const set = rooms.get(code); if (!set || !set.has(me)) break;
        const d = m.d || {}; if (JSON.stringify(d).length > 30000) break;
        roomCast(code, me, { a: String(m.a || "msg"), d });
      }
      break;
    }
    case "phone_out": {
      // someone took their phone out / put it away: tell the people on the same Minecraft server (3rd person animation)
      const u = users.get(me); if (!u || !u.server) break;
      const st = Math.max(0, Math.min(4, m.s | 0)); u.phoneOut = st;
      for (const [uid, o] of users) if (uid !== me && o.server === u.server) send(uid, { t: "phone_out", id: me, s: st });
      break;
    }
    case "chess": {
      // chess between two players: invites, moves and results are passed straight through
      const to = String(m.to || "");
      if (!to || to === me || isBlocked(to, me)) break;
      if (!users.has(to)) { if (m.a === "invite") toast(me, nameOf(to) + " isn't online"); break; }
      const o = putSkin({ t: "chess", from: me, name: nameOf(me) }, me);
      for (const k of ["a", "g", "m", "w"]) if (m[k] !== undefined) o[k] = typeof m[k] === "string" ? m[k].slice(0, 40) : m[k];
      send(to, o);
      break;
    }
  }
}

// ---------------------------------------------------------------- Mojang login check
function hasJoined(name, sid) {
  return new Promise((resolve) => {
    const url = `https://sessionserver.mojang.com/session/minecraft/hasJoined?username=${encodeURIComponent(name)}&serverId=${encodeURIComponent(sid)}`;
    https.get(url, (res) => {
      let body = ""; res.on("data", (c) => (body += c));
      res.on("end", () => { if (res.statusCode !== 200 || !body) return resolve(null); try { resolve(JSON.parse(body)); } catch (_) { resolve(null); } });
    }).on("error", () => resolve(null));
  });
}
const dashed = (s) => s.replace(/^(.{8})(.{4})(.{4})(.{4})(.{12})$/, "$1-$2-$3-$4-$5");

// ---------------------------------------------------------------- server
const server = http.createServer((req, res) => { res.writeHead(200, { "content-type": "text/plain" }); res.end(`PocketPhone relay - ${users.size} online\n`); });
const wss = new WebSocketServer({ server, maxPayload: 256 * 1024 });

wss.on("connection", (ws) => {
  let me = null;
  const sid = crypto.randomBytes(10).toString("hex");
  ws.send(JSON.stringify({ t: "challenge", sid }));
  let voiceBudget = 0, lastRefill = Date.now();

  ws.on("message", async (data, isBinary) => {
    if (isBinary) {
      // voice: pass straight to the other person in an active call (rate limited, ~3x normal voice)
      if (!me) return;
      const now = Date.now(); voiceBudget = Math.min(60000, voiceBudget + (now - lastRefill) * 30); lastRefill = now;
      if (data.length > 2048 || voiceBudget < data.length) return;
      voiceBudget -= data.length;
      const c = byPlayer.get(me); if (!c || !c.active || muted(c, me)) return;
      const u = users.get(other(c, me)); if (u && u.ws.readyState === 1) u.ws.send(data, { binary: true });
      return;
    }
    let m; try { m = JSON.parse(data.toString()); } catch (_) { return; }
    if (!me) {
      if (m.t !== "auth" || !m.name) return;
      let prof = await hasJoined(m.name, sid);
      if (!prof && ALLOW_OFFLINE) prof = { id: crypto.createHash("md5").update("OfflinePlayer:" + m.name).digest("hex"), name: m.name, properties: [] };
      if (!prof) { ws.send(JSON.stringify({ t: "denied", why: "Couldn't verify your Minecraft account" })); return ws.close(); }
      me = dashed(prof.id);
      const old = users.get(me); if (old) try { old.ws.close(4000, "Logged in somewhere else"); } catch (_) {}
      db.names[me] = prof.name; number(me, m.cc);
      const tex = (prof.properties || []).find((p) => p.name === "textures");
      if (tex) db.skins[me] = { v: tex.value, s: tex.signature };
      save();
      users.set(me, { ws, name: prof.name, server: String(m.server || ""), mic: false, since: Date.now() });
      ws.send(JSON.stringify({ t: "authed", id: me }));
      // anything that arrived for them while they were away (mail, money, invites)
      const inbox = pdata(me).inbox || [];
      if (inbox.length) { for (const o of inbox) send(me, o); pdata(me).inbox = []; save(); }
      return;
    }
    try { handle(me, m); } catch (e) { console.error(e); }
  });

  ws.on("close", () => {
    if (!me) return;
    const u = users.get(me); if (!u || u.ws !== ws) return;
    for (const [code, set] of rooms) { if (set.delete(me)) roomCast(code, me, { a: "leave" }); if (!set.size) rooms.delete(code); }
    if (byPlayer.has(me)) hangUp(me);
    users.delete(me);
    onlineAll();
  });
});

server.listen(PORT, () => console.log(`PocketPhone relay on port ${PORT}${ALLOW_OFFLINE ? " (offline accounts allowed)" : ""}`));
