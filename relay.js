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
let db = { players: {}, names: {}, numbers: {}, skins: {}, videos: [], squads: {} };
try { db = Object.assign(db, JSON.parse(fs.readFileSync(DATA, "utf8"))); } catch (_) {}
let dirty = false;
setInterval(() => { if (dirty) { dirty = false; fs.writeFile(DATA, JSON.stringify(db), () => {}); } }, 10000);
const save = () => { dirty = true; };
if (!Array.isArray(db.videos)) db.videos = [];
if (!db.squads || typeof db.squads !== "object") db.squads = {};
const VID_DIR = process.env.VIDEO_DIR || path.join(__dirname, "videos");
try { fs.mkdirSync(VID_DIR, { recursive: true }); } catch (_) {}
const MAX_VIDEOS = 120, MAX_VIDEO_BYTES = 8 * 1024 * 1024, MAX_TOTAL_BYTES = 700 * 1024 * 1024, CHUNK = 120 * 1024;
const uploads = new Map(); // owner|vid -> { parts, n, meta, at }
setInterval(() => { const now = Date.now(); for (const [k, u] of uploads) if (now - u.at > 300000) uploads.delete(k); }, 60000);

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
function sqList(me) {
  const mine = Object.values(db.squads).filter((q) => q.members.includes(me));
  const pub = Object.values(db.squads).filter((q) => q.public && !q.members.includes(me)).sort((a, b) => b.members.length - a.members.length).slice(0, 20);
  const info = (q) => ({ id: q.id, name: q.name, color: q.color, owner: q.owner, code: q.code, public: q.public,
    channels: q.channels, members: q.members.slice(0, 60).map((id) => ({ id, name: nameOf(id), online: users.has(id) })), count: q.members.length });
  send(me, { t: "sq_list", mine: mine.map(info), discover: pub.map((q) => ({ id: q.id, name: q.name, color: q.color, count: q.members.length })) });
}
function sqCast(q, o) { for (const id of q.members) send(id, o); }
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

// the owner's phone keeps a copy of likes / comments on their videos (so they survive a relay restart)
function vidStats(owner) {
  if (!users.has(owner)) return;
  const list = db.videos.filter((v) => v.owner === owner).map((v) => ({ id: v.id, likes: v.likes, comments: v.comments.slice(-100), views: v.views, title: v.title, at: v.at }));
  send(owner, { t: "vid_stats", list });
}
const str = (x, n) => String(x == null ? "" : x).slice(0, n);
const isId = (x) => typeof x === "string" && /^[0-9a-f-]{32,36}$/i.test(x);
function learnName(id, n) { if (isId(id) && n && !db.names[id]) db.names[id] = str(n, 16); }

// a phone handing back what it remembers, after the relay restarted and forgot everything
function restore(me, m) {
  const d = pdata(me);
  const pd = m.pd;
  if (pd && typeof pd === "object" && !d.contacts.length && !Object.keys(d.threads).length && !d.history.length) {
    d.contacts = (Array.isArray(pd.contacts) ? pd.contacts : []).filter((c) => c && isId(c.id) && c.id !== me).slice(0, 300)
      .map((c) => { learnName(c.id, c.name); return { id: c.id, nick: str(c.nick, 32), fav: !!c.fav }; });
    d.threads = {};
    for (const t of (Array.isArray(pd.threads) ? pd.threads : []).slice(0, 100)) {
      if (!t || !isId(t.with) || !Array.isArray(t.m)) continue;
      learnName(t.with, t.name);
      d.threads[t.with] = t.m.slice(-MAX_THREAD).map((x) => ({ me: !!x.me, text: str(x.text, 500), time: +x.time || 0, read: !!x.read }));
    }
    d.history = (Array.isArray(pd.history) ? pd.history : []).filter((h) => h && isId(h.id)).slice(-MAX_HISTORY)
      .map((h) => { learnName(h.id, h.name); return { id: h.id, kind: str(h.kind, 10), video: !!h.video, time: +h.time || 0, dur: +h.dur || 0 }; });
    d.blocked = (Array.isArray(pd.blocked) ? pd.blocked : []).filter(isId).slice(0, 300);
    d.dnd = !!pd.dnd; d.meetHidden = !!pd.meetHidden;
    save();
  }
  const missing = [];
  for (const v of (Array.isArray(m.vids) ? m.vids : []).slice(0, 80)) {
    const id = str(v && v.vid, 24).replace(/[^a-zA-Z0-9]/g, "");
    if (id && !db.videos.find((x) => x.id === id)) missing.push(id);
  }
  if (missing.length) send(me, { t: "vid_missing", list: missing });
  let sq = false;
  for (const q of (Array.isArray(m.sq) ? m.sq : []).slice(0, 40)) {
    if (!q || typeof q.id !== "string" || !/^[0-9a-f]{6,24}$/.test(q.id) || db.squads[q.id]) continue;
    const members = (Array.isArray(q.members) ? q.members : []).map((x) => { const id = x && (x.id || x); if (x && x.name) learnName(id, x.name); return id; }).filter(isId);
    if (!members.includes(me)) members.push(me);
    let code = str(q.code, 8).toUpperCase().replace(/[^0-9A-F]/g, "");
    if (!code || Object.values(db.squads).some((x) => x.code === code)) code = crypto.randomBytes(3).toString("hex").toUpperCase();
    const channels = (Array.isArray(q.channels) ? q.channels : []).filter((c) => c && c.id).slice(0, 15)
      .map((c) => ({ id: str(c.id, 20).toLowerCase().replace(/[^a-z0-9-]/g, "-"), name: str(c.name || c.id, 20) }));
    if (!channels.length) channels.push({ id: "general", name: "general" });
    const msgs = {};
    if (q.msgs && typeof q.msgs === "object") for (const ch of channels) {
      const arr = q.msgs[ch.id]; if (!Array.isArray(arr)) continue;
      msgs[ch.id] = arr.slice(-150).map((x) => ({ from: str(x.from, 36), name: str(x.name, 16), text: str(x.text, 400), at: +x.at || 0 }));
    }
    db.squads[q.id] = { id: q.id, code, name: str(q.name, 32) || "My server", color: q.color | 0, owner: members.includes(q.owner) ? q.owner : me,
      public: !!q.public, members: [...new Set(members)].slice(0, 200), channels, msgs };
    sq = true;
  }
  if (sq) { save(); sqList(me); }
  vidStats(me);
}

// ---------------------------------------------------------------- messages from phones
function handle(me, m) {
  const d = pdata(me);
  switch (m.t) {
    case "hello": sync(me); onlineAll(); callers(); break;
    case "restore": restore(me, m); break;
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
    // ------------------------------------------------ videos (Flicks short clips + Tube videos)
    case "vid_up": {
      const vid = String(m.vid || "").replace(/[^a-zA-Z0-9]/g, "").slice(0, 24); if (!vid) break;
      const n = Math.max(1, Math.min(100, m.n | 0)), i = m.i | 0; if (i < 0 || i >= n) break;
      const key = me + "|" + vid;
      let up = uploads.get(key);
      if (!up) { up = { parts: new Array(n), n, meta: null, at: Date.now() }; uploads.set(key, up); }
      if (m.meta) up.meta = m.meta;
      up.parts[i] = String(m.data || "");
      if (up.parts.filter((x) => x !== undefined).length < n || !up.meta) break;
      uploads.delete(key);
      const buf = Buffer.from(up.parts.join(""), "base64");
      if (buf.length > MAX_VIDEO_BYTES || buf.length < 100) { toast(me, "That video is too big to upload"); break; }
      if (db.videos.find((x) => x.id === vid)) { send(me, { t: "vid_done", vid, restored: true }); break; }
      fs.writeFile(path.join(VID_DIR, vid + ".bin"), buf, () => {});
      const mt = up.meta, back = !!mt.restore;   // "restore": the owner putting back a video the relay lost
      const ids = (a) => (Array.isArray(a) ? a : []).filter((x) => typeof x === "string").slice(0, 2000);
      const v = { id: vid, owner: me, name: nameOf(me), title: String(mt.title || "").slice(0, 120), kind: mt.kind === "long" ? "long" : "short",
        thumb: String(mt.thumb || "").slice(0, 16000), dur: mt.dur | 0, likes: back ? ids(mt.likes) : [], views: back ? Math.max(0, mt.views | 0) : 0,
        comments: back ? (Array.isArray(mt.comments) ? mt.comments : []).slice(-100).map((c) => ({ from: String(c.from || ""), name: String(c.name || "").slice(0, 16), text: String(c.text || "").slice(0, 200), at: +c.at || 0 })) : [],
        at: back && +mt.at > 0 && +mt.at <= Date.now() ? +mt.at : Date.now(), size: buf.length };
      db.videos.push(v);
      db.videos.sort((a, b) => b.at - a.at);
      let total = db.videos.reduce((t, x) => t + (x.size || 0), 0);
      while (db.videos.length > MAX_VIDEOS || (total > MAX_TOTAL_BYTES && db.videos.length > 1)) { const old = db.videos.pop(); total -= old.size || 0; fs.unlink(path.join(VID_DIR, old.id + ".bin"), () => {}); }
      save();
      send(me, { t: "vid_done", vid, restored: back });
      break;
    }
    case "vid_feed": {
      const kind = m.kind === "long" ? "long" : "short";
      let list = db.videos.filter((v) => v.kind === kind);
      if (m.sort === "mine") list = list.filter((v) => v.owner === me);
      else if (m.sort === "user") list = list.filter((v) => v.owner === m.user);
      else if (m.sort === "top") list = list.slice().sort((a, b) => b.likes.length - a.likes.length);
      send(me, { t: "vid_feed", kind, sort: m.sort || "new", list: list.slice(0, 40).map((v) => ({ id: v.id, owner: v.owner, name: v.name, title: v.title, kind: v.kind,
        thumb: v.thumb, dur: v.dur, likes: v.likes.length, liked: v.likes.includes(me), comments: v.comments.length, views: v.views, at: v.at })) });
      break;
    }
    case "vid_get": {
      const v = db.videos.find((x) => x.id === m.vid); if (!v) { send(me, { t: "vid_data", vid: m.vid, i: 0, n: 0, data: "" }); break; }
      v.views++; save();
      fs.readFile(path.join(VID_DIR, v.id + ".bin"), (err, buf) => {
        if (err) { send(me, { t: "vid_data", vid: v.id, i: 0, n: 0, data: "" }); return; }
        const b64 = buf.toString("base64"), n = Math.ceil(b64.length / CHUNK);
        for (let i = 0; i < n; i++) send(me, { t: "vid_data", vid: v.id, i, n, data: b64.slice(i * CHUNK, (i + 1) * CHUNK) });
      });
      break;
    }
    case "vid_like": {
      const v = db.videos.find((x) => x.id === m.vid); if (!v) break;
      const had = v.likes.includes(me);
      if (m.on && !had) { v.likes.push(me); if (v.owner !== me) send(v.owner, { t: "vid_note", text: nameOf(me) + " liked your video", vid: v.id }); }
      if (!m.on && had) v.likes = v.likes.filter((x) => x !== me);
      save(); vidStats(v.owner); break;
    }
    case "vid_comment": {
      const v = db.videos.find((x) => x.id === m.vid); const text = String(m.text || "").trim().slice(0, 200); if (!v || !text) break;
      v.comments.push({ from: me, name: nameOf(me), text, at: Date.now() }); if (v.comments.length > 100) v.comments.shift();
      if (v.owner !== me) send(v.owner, { t: "vid_note", text: nameOf(me) + " commented: " + text, vid: v.id });
      save(); vidStats(v.owner);
      send(me, { t: "vid_comments", vid: v.id, list: v.comments.slice(-50) });
      break;
    }
    case "vid_comments": { const v = db.videos.find((x) => x.id === m.vid); if (v) send(me, { t: "vid_comments", vid: v.id, list: v.comments.slice(-50) }); break; }
    case "vid_del": {
      const v = db.videos.find((x) => x.id === m.vid); if (!v || v.owner !== me) break;
      db.videos = db.videos.filter((x) => x !== v); fs.unlink(path.join(VID_DIR, v.id + ".bin"), () => {}); save();
      break;
    }

    // ------------------------------------------------ Squad: group chat servers with channels
    case "sq_list": sqList(me); break;
    case "sq_create": {
      const mine = Object.values(db.squads).filter((q) => q.owner === me).length; if (mine >= 10) { toast(me, "You own 10 servers already"); break; }
      const id = crypto.randomBytes(6).toString("hex"), code = crypto.randomBytes(3).toString("hex").toUpperCase();
      db.squads[id] = { id, code, name: String(m.name || "My server").trim().slice(0, 32) || "My server", color: m.color | 0, owner: me, public: !!m.public,
        members: [me], channels: [{ id: "general", name: "general" }, { id: "clips", name: "clips" }, { id: "memes", name: "memes" }], msgs: {} };
      save(); sqList(me); break;
    }
    case "sq_join": {
      const q = m.code ? Object.values(db.squads).find((x) => x.code === String(m.code).toUpperCase()) : db.squads[m.id];
      if (!q || (!m.code && !q.public)) { toast(me, "No server with that invite code"); break; }
      if (!q.members.includes(me)) { if (q.members.length >= 200) { toast(me, "That server is full"); break; } q.members.push(me); save(); sqCast(q, { t: "sq_msg", id: q.id, ch: "general", m: { from: "", name: "Squad", text: nameOf(me) + " joined the server", at: Date.now() } }); }
      sqList(me); break;
    }
    case "sq_leave": {
      const q = db.squads[m.id]; if (!q) break;
      if (q.owner === me) { delete db.squads[q.id]; for (const id of q.members) if (users.has(id)) sqList(id); }
      else { q.members = q.members.filter((x) => x !== me); sqList(me); }
      save(); break;
    }
    case "sq_chan": {
      const q = db.squads[m.id]; if (!q || q.owner !== me || q.channels.length >= 15) break;
      const name = String(m.name || "").toLowerCase().replace(/[^a-z0-9-]/g, "-").slice(0, 20); if (!name) break;
      if (!q.channels.find((c) => c.id === name)) q.channels.push({ id: name, name });
      save(); for (const id of q.members) if (users.has(id)) sqList(id); break;
    }
    case "sq_hist": {
      const q = db.squads[m.id]; if (!q || !q.members.includes(me)) break;
      send(me, { t: "sq_hist", id: q.id, ch: String(m.ch || "general"), msgs: (q.msgs[m.ch] || []).slice(-80) }); break;
    }
    case "sq_msg": {
      const q = db.squads[m.id]; const text = String(m.text || "").trim().slice(0, 400); if (!q || !q.members.includes(me) || !text) break;
      const ch = String(m.ch || "general"); if (!q.channels.find((c) => c.id === ch)) break;
      const msg = { from: me, name: nameOf(me), text, at: Date.now() };
      (q.msgs[ch] = q.msgs[ch] || []).push(msg); if (q.msgs[ch].length > 150) q.msgs[ch].shift();
      save(); sqCast(q, { t: "sq_msg", id: q.id, ch, sname: q.name, m: msg }); break;
    }
    case "look": {
      // what someone wears (headphones, cap...) for players on the same Minecraft server
      const u = users.get(me); if (!u || !u.server) break;
      const lk = String(m.a || "").replace(/[^a-z_]/g, "").slice(0, 24); u.look = lk;
      for (const [uid, o] of users) if (uid !== me && o.server === u.server) send(uid, { t: "look", id: me, a: lk, w: !!m.w, r: !!m.r });
      break;
    }
    case "phone_out": {
      // someone took their phone out / put it away: tell the people on the same Minecraft server (3rd person animation)
      const u = users.get(me); if (!u || !u.server) break;
      const st = Math.max(0, Math.min(9, m.s | 0)); u.phoneOut = st;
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
