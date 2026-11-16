"use strict";
/*
  Сервер «Дневника». Он делает две вещи:
  1) отдаёт страницу index.html;
  2) пересылает штрихи, курсоры и настройки между людьми в одной комнате (WebSocket).
  Рисунки нигде не сохраняются — сервер только передаёт их дальше.
*/
const http = require("http");
const fs = require("fs");
const path = require("path");
const crypto = require("crypto");
const { WebSocketServer } = require("ws");

const PORT = process.env.PORT || 3000;
const INDEX = path.join(__dirname, "index.html");
const MAX_PEERS = 8;                 // максимум людей в одной комнате
const EMPTY_ROOM_TTL = 30 * 60 * 1000; // пустую комнату помним 30 минут
const PUBLIC_DIR = path.join(__dirname, "public");
const MIME = {
  ".html": "text/html; charset=utf-8", ".css": "text/css; charset=utf-8", ".js": "text/javascript; charset=utf-8",
  ".json": "application/json; charset=utf-8", ".txt": "text/plain; charset=utf-8", ".pdf": "application/pdf",
  ".png": "image/png", ".jpg": "image/jpeg", ".jpeg": "image/jpeg", ".webp": "image/webp", ".gif": "image/gif",
  ".svg": "image/svg+xml", ".ico": "image/x-icon", ".woff2": "font/woff2",
};
const MAX_BG = 1500000;              // фон-картинка: не больше ~1,5 МБ

// Фон по умолчанию: файл default-bg.jpg лежит рядом с server.js. Если файла нет — обычная бумага.
let DEFAULT_BG = null;
try {
  const data = fs.readFileSync(path.join(__dirname, "default-bg.jpg"));
  if (data[0] === 0xff && data[1] === 0xd8) DEFAULT_BG = { data, ver: 1, lum: 0.73 };
} catch (e) {}

// Загрузка фона: только администратор (по секретному ключу), только JPEG.
function handleBg(req, res, u) {
  const reply = (code, obj) => {
    res.writeHead(code, { "Content-Type": "application/json" });
    res.end(JSON.stringify(obj));
  };
  const name = (u.searchParams.get("room") || "").toLowerCase();
  const key = String(req.headers["x-admin-key"] || "").slice(0, 64);
  const room = rooms.get(name);
  if (!room || !room.adminKey || key !== room.adminKey) return reply(403, { error: "forbidden" });
  const now = Date.now();
  if (now - room.lastBg < 2000) return reply(429, { error: "slow down" });
  room.lastBg = now;
  if (u.searchParams.get("clear") === "1") {
    room.bg = DEFAULT_BG; // «сбросить» возвращает фон по умолчанию
    const v = DEFAULT_BG ? { ver: DEFAULT_BG.ver, lum: DEFAULT_BG.lum } : { ver: 0 };
    broadcast(room, Object.assign({ t: "bg" }, v));
    return reply(200, v);
  }
  const chunks = [];
  let size = 0, dead = false;
  req.on("data", (c) => {
    if (dead) return;
    size += c.length;
    if (size > MAX_BG) { dead = true; return reply(413, { error: "too large" }); }
    chunks.push(c);
  });
  req.on("end", () => {
    if (dead) return;
    const buf = Buffer.concat(chunks);
    if (buf.length < 4 || buf[0] !== 0xff || buf[1] !== 0xd8 || buf[2] !== 0xff) return reply(415, { error: "jpeg only" });
    const lum = clamp(parseFloat(u.searchParams.get("lum")) || 0.7, 0, 1);
    room.bg = { data: buf, ver: now, lum };
    broadcast(room, { t: "bg", ver: now, lum });
    reply(200, { ver: now, lum });
  });
}

// Картинка для страницы: только администратор, только PNG; хранится до следующей картинки.
function handleImg(req, res, u) {
  const reply = (code, obj) => { res.writeHead(code, { "Content-Type": "application/json" }); res.end(JSON.stringify(obj)); };
  const name = (u.searchParams.get("room") || "").toLowerCase();
  const key = String(req.headers["x-admin-key"] || "").slice(0, 64);
  const room = rooms.get(name);
  if (!room || !room.adminKey || key !== room.adminKey) return reply(403, { error: "forbidden" });
  const now = Date.now();
  if (now - (room.lastImg || 0) < 1000) return reply(429, { error: "slow down" });
  room.lastImg = now;
  const chunks = [];
  let size = 0, dead = false;
  req.on("data", (c) => {
    if (dead) return;
    size += c.length;
    if (size > MAX_BG) { dead = true; return reply(413, { error: "too large" }); }
    chunks.push(c);
  });
  req.on("end", () => {
    if (dead) return;
    const buf = Buffer.concat(chunks);
    if (buf.length < 8 || buf[0] !== 0x89 || buf[1] !== 0x50 || buf[2] !== 0x4e || buf[3] !== 0x47) return reply(415, { error: "png only" });
    room.img = { data: buf, ver: now };
    const l = clamp(parseFloat(u.searchParams.get("l")) || 8, 2, 30);
    const f = clamp(Math.round(parseFloat(u.searchParams.get("f"))) || 0, 0, 9);
    broadcast(room, { t: "ev", topic: "img", data: { v: now, l, f }, peer: "server" });
    reply(200, { ver: now });
  });
}

const server = http.createServer((req, res) => {
  const url = (req.url || "/").split("?")[0];
  if (req.method === "POST" && url === "/bg") {
    let u;
    try { u = new URL(req.url, "http://localhost"); } catch (e) { res.writeHead(400); return res.end(); }
    return handleBg(req, res, u);
  }
  if (req.method === "POST" && url === "/img") {
    let u;
    try { u = new URL(req.url, "http://localhost"); } catch (e) { res.writeHead(400); return res.end(); }
    return handleImg(req, res, u);
  }
  if (req.method === "GET" && url.startsWith("/img/")) {
    let name = "";
    try { name = decodeURIComponent(url.slice(5)).toLowerCase(); } catch (e) {}
    const room = rooms.get(name);
    if (!room || !room.img) { res.writeHead(404); return res.end(); }
    res.writeHead(200, { "Content-Type": "image/png", "Cache-Control": "no-store", "X-Content-Type-Options": "nosniff" });
    return res.end(room.img.data);
  }
  if (req.method === "GET" && url.startsWith("/bg/")) {
    let name = "";
    try { name = decodeURIComponent(url.slice(4)).toLowerCase(); } catch (e) {}
    const room = rooms.get(name);
    if (!room || !room.bg) { res.writeHead(404); return res.end(); }
    res.writeHead(200, {
      "Content-Type": "image/jpeg",
      "Cache-Control": "public, max-age=86400",
      "X-Content-Type-Options": "nosniff",
    });
    return res.end(room.bg.data);
  }
  if (url === "/health") {
    res.writeHead(200, { "Content-Type": "text/plain" });
    return res.end("ok");
  }
  if (url === "/" || url === "/index.html") {
    return fs.readFile(INDEX, (err, data) => {
      if (err) {
        res.writeHead(500, { "Content-Type": "text/plain; charset=utf-8" });
        return res.end("Не найден index.html рядом с server.js");
      }
      res.writeHead(200, {
        "Content-Type": "text/html; charset=utf-8",
        "Cache-Control": "no-cache",
        "X-Content-Type-Options": "nosniff",
      });
      res.end(data);
    });
  }
  // Папка public: любые файлы из неё открываются по своему имени (например, /imperio-9x4k2.html).
  // Каталоги не показываются, выйти за пределы папки нельзя.
  if (req.method === "GET" || req.method === "HEAD") {
    let rel = "";
    try { rel = decodeURIComponent(url); } catch (e) {}
    const parts = rel.split("/").filter(Boolean);
    const ext = path.extname(rel).toLowerCase();
    if (rel && !rel.includes("\0") && parts.length && !parts.some((p) => p.startsWith(".") || p === "..") && MIME[ext]) {
      const file = path.join(PUBLIC_DIR, ...parts);
      if (file.startsWith(PUBLIC_DIR + path.sep)) {
        return fs.stat(file, (err, st) => {
          if (err || !st.isFile()) { res.writeHead(404, { "Content-Type": "text/plain; charset=utf-8" }); return res.end("Not found"); }
          res.writeHead(200, {
            "Content-Type": MIME[ext],
            "Content-Length": st.size,
            "Cache-Control": ext === ".html" ? "no-cache" : "public, max-age=86400",
            "X-Content-Type-Options": "nosniff",
            "X-Robots-Tag": "noindex, nofollow", // не показывать в поисковиках
          });
          if (req.method === "HEAD") return res.end();
          fs.createReadStream(file).pipe(res);
        });
      }
    }
  }
  res.writeHead(404, { "Content-Type": "text/plain; charset=utf-8" });
  res.end("Not found");
});

const wss = new WebSocketServer({ server, path: "/ws", maxPayload: 16 * 1024 });
const rooms = new Map(); // имя комнаты -> { peers, adminKey, cfg, timer }

const clamp = (v, a, b) => Math.max(a, Math.min(b, v));
const send = (ws, obj) => { if (ws.readyState === 1) ws.send(JSON.stringify(obj)); };
const broadcast = (room, obj, except) => {
  const s = JSON.stringify(obj);
  for (const p of room.peers.values()) {
    if (p !== except && p.ws.readyState === 1) p.ws.send(s);
  }
};

wss.on("connection", (ws, req) => {
  let u;
  try { u = new URL(req.url, "http://localhost"); } catch (e) { return ws.close(1008, "bad url"); }
  const name = (u.searchParams.get("room") || "").toLowerCase();
  const key = (u.searchParams.get("key") || "").slice(0, 64);
  if (!/^[a-z0-9][a-z0-9-]{3,40}$/.test(name)) return ws.close(1008, "bad room");

  let room = rooms.get(name);
  if (!room) {
    room = { peers: new Map(), adminKey: "", cfg: { life: 4, title: "Напишите что-нибудь...", fx: 0 }, bg: DEFAULT_BG, lastBg: 0, timer: null };
    rooms.set(name, room);
  }
  clearTimeout(room.timer);
  if (room.peers.size >= MAX_PEERS) return ws.close(1013, "room full");

  // Администратор — тот, кто пришёл с секретным ключом создателя комнаты.
  if (key && !room.adminKey) room.adminKey = key;
  const admin = !!key && key === room.adminKey;

  const id = crypto.randomBytes(4).toString("hex");
  const me = { ws, id, admin, presence: {}, tokens: 200, last: Date.now() };
  ws.isAlive = true;
  ws.on("pong", () => { ws.isAlive = true; });

  send(ws, {
    t: "hello",
    peer: id,
    admin,
    cfg: room.cfg,
    bg: room.bg ? { ver: room.bg.ver, lum: room.bg.lum } : null,
    peers: [...room.peers.values()].map((p) => ({ peer: p.id, presence: p.presence })),
  });
  room.peers.set(id, me);
  broadcast(room, { t: "join", peer: id }, me);

  ws.on("message", (raw) => {
    // защита от «заливки» сообщениями: не больше ~100 в секунду
    const now = Date.now();
    me.tokens = Math.min(200, me.tokens + (now - me.last) * 0.1);
    me.last = now;
    if (me.tokens < 1) return;
    me.tokens -= 1;

    let m;
    try { m = JSON.parse(raw); } catch (e) { return; }
    if (!m || typeof m !== "object") return;

    if (m.t === "ev" && m.topic === "stroke" && m.data && typeof m.data === "object") {
      if (JSON.stringify(m.data).length > 4096) return;
      broadcast(room, { t: "ev", topic: "stroke", data: m.data, peer: id }, me);
    } else if (m.t === "ev" && m.topic === "msg" && me.admin && m.data && typeof m.data === "object") {
      // сообщение с клавиатуры: только от администратора, нигде не хранится
      const text = typeof m.data.t === "string" ? m.data.t.replace(/[\u0000-\u0009\u000b-\u001f\u007f]/g, " ").slice(0, 500) : "";
      if (!text.trim()) return;
      broadcast(room, { t: "ev", topic: "msg", data: { t: text, l: clamp(Number(m.data.l) || 8, 2, 30), f: clamp(Math.round(Number(m.data.f)) || 0, 0, 9) }, peer: id }, me);
    } else if (m.t === "pr" && m.p && typeof m.p === "object") {
      const ok = (v) => v === null || (typeof v === "number" && v >= 0 && v <= 1);
      if (!ok(m.p.cx) || !ok(m.p.cy)) return;
      me.presence = { cx: m.p.cx, cy: m.p.cy };
      broadcast(room, { t: "pres", peer: id, presence: me.presence }, me);
    } else if (m.t === "cfg" && me.admin) {
      const life = clamp(Number(m.life) || 8, 2, 30);
      const title = typeof m.title === "string" ? m.title.replace(/[\u0000-\u001f\u007f]/g, "").slice(0, 60) : "";
      const fx = clamp(Math.round(Number(m.fx)) || 0, 0, 9); // вариант исчезновения чернил
      room.cfg = { life, title, fx };
      broadcast(room, { t: "cfg", life, title, fx }, me);
    } else if (m.t === "ping") {
      send(ws, { t: "pong" });
    }
  });

  ws.on("close", () => {
    room.peers.delete(id);
    broadcast(room, { t: "left", peer: id });
    if (room.peers.size === 0) {
      room.timer = setTimeout(() => { if (room.peers.size === 0) rooms.delete(name); }, EMPTY_ROOM_TTL);
    }
  });
  ws.on("error", () => {});
});

// раз в 30 секунд проверяем, что соединения живы
setInterval(() => {
  for (const ws of wss.clients) {
    if (ws.isAlive === false) { ws.terminate(); continue; }
    ws.isAlive = false;
    ws.ping();
  }
}, 30000);

server.listen(PORT, () => console.log("Дневник запущен на порту " + PORT));
