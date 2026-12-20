// Сервер мессенджера. Запуск: node server.js  (Node 18+, зависимостей нет)
// Открывайте http://localhost:3000 — сервер отдаёт и сам мессенджер (messenger.html рядом).
// Переменные: PORT, HOST, DATA_DIR (где лежит db.json), ADMIN_USERNAME (по умолчанию admin6767).
'use strict';
const http = require('http'), fs = require('fs'), path = require('path'), crypto = require('crypto');
const PORT = +process.env.PORT || 3000, HOST = process.env.HOST || '0.0.0.0';
const ADMIN = (process.env.ADMIN_USERNAME || 'admin6767').toLowerCase();
const DIR = process.env.DATA_DIR || path.join(__dirname, 'data'), FILE = path.join(DIR, 'db.json');
fs.mkdirSync(DIR, { recursive: true });

let db = { users: {}, sessions: {}, msgs: [], seq: 0, adminId: null, adminLog: [] };
try { db = Object.assign(db, JSON.parse(fs.readFileSync(FILE, 'utf8'))); } catch (e) {}
let timer = null;
const flush = () => { clearTimeout(timer); timer = null; const t = FILE + '.tmp'; fs.writeFileSync(t, JSON.stringify(db)); fs.renameSync(t, FILE); };
const save = () => { if (!timer) timer = setTimeout(flush, 300); };
['SIGINT', 'SIGTERM'].forEach(s => process.on(s, () => { try { flush(); } catch (e) {} process.exit(0); }));

const fold = v => String(v).toLowerCase().replace(/ё/g, 'е');
const UN = /^[a-zA-Z][a-zA-Z0-9_]{2,31}$/;
const byName = n => Object.values(db.users).find(u => u.username.toLowerCase() == String(n).toLowerCase());
// юзернейм админа принадлежит только первому, кто его зарегистрировал
const taken = (un, id) => { const o = byName(un); return !!(o && o.id != id) || (un.toLowerCase() == ADMIN && !!db.adminId && db.adminId != id); };
const hash = (pw, salt) => crypto.scryptSync(pw, salt, 64).toString('hex');
const same = (a, b) => { const x = Buffer.from(a), y = Buffer.from(b); return x.length == y.length && crypto.timingSafeEqual(x, y); };
const pub = u => ({ u: u.username, name: u.name, a: u.av || 0, admin: u.id == db.adminId });
const talked = (a, b) => db.msgs.some(m => (m.f == a && m.to == b) || (m.f == b && m.to == a));
// сведения о человеке для зрителя; «время захода» учитывает настройку приватности (все / контакты / никто)
const info = (u, viewer) => {
  const pr = u.seenPriv || 'all', vis = u.id == viewer.id || pr == 'all' || (pr == 'contacts' && talked(u.id, viewer.id));
  return { u: u.username, name: u.name, a: u.av || 0, s: vis ? (u.seen || 0) : 0, o: vis && Date.now() - (u.seen || 0) < 20000, h: !vis };
};
const lastSaved = new Map();
const fail = (status, message) => Object.assign(new Error(message), { status });
const tries = new Map();
const limited = ip => { const now = Date.now(), a = (tries.get(ip) || []).filter(t => now - t < 6e5); a.push(now); tries.set(ip, a); return a.length > 20; };
const newSession = u => { const token = crypto.randomBytes(24).toString('hex'); db.sessions[token] = { id: u.id, t: Date.now() }; save(); return token; };
const readBody = req => new Promise((ok, no) => {
  let n = 0; const ch = [];
  req.on('data', c => { n += c.length; if (n > 1e6) { no(fail(413, 'Слишком большой запрос')); req.destroy(); } else ch.push(c); });
  req.on('end', () => { try { ok(ch.length ? JSON.parse(Buffer.concat(ch)) : {}); } catch (e) { no(fail(400, 'Некорректный запрос')); } });
  req.on('error', no);
});
const cleanItem = x => ({
  e: String(x.e || '').slice(0, 16), n: String(x.n || '').slice(0, 40), id: String(x.id || '').slice(0, 20),
  price: Math.max(0, Math.min(1e7, +x.price || 0)), serial: x.serial == null ? null : (+x.serial || null), supply: x.supply == null ? null : (+x.supply || null),
  up: x.up && typeof x.up == 'object' && JSON.stringify(x.up).length < 500 ? x.up : undefined
});

const server = http.createServer(async (req, res) => {
  const url = new URL(req.url, 'http://x'), p = url.pathname;
  const send = (code, obj) => { res.writeHead(code, { 'Content-Type': 'application/json; charset=utf-8', 'Cache-Control': 'no-store' }); res.end(JSON.stringify(obj)); };
  try {
    if (req.method == 'GET' && (p == '/' || p == '/messenger.html')) {
      res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-store', 'X-Content-Type-Options': 'nosniff' });
      return res.end(fs.readFileSync(path.join(__dirname, 'messenger.html')));
    }
    if (req.method == 'GET' && p.startsWith('/api/avatar/')) {
      const t = byName(decodeURIComponent(p.slice(12)));
      if (!t || !t.avatar) { res.writeHead(404); return res.end(); }
      res.writeHead(200, { 'Content-Type': 'image/jpeg', 'Cache-Control': 'public, max-age=31536000, immutable', 'X-Content-Type-Options': 'nosniff' });
      return res.end(Buffer.from(t.avatar, 'base64'));
    }
    if (!p.startsWith('/api/')) return send(404, { error: 'Не найдено' });
    const b = req.method == 'POST' ? await readBody(req) : {}, ip = req.socket.remoteAddress, route = req.method + ' ' + p;
    const tok = (req.headers.authorization || '').replace(/^Bearer /, ''), ses = db.sessions[tok];
    let me = null;
    if (ses) { if (Date.now() - ses.t > 90 * 864e5) { delete db.sessions[tok]; save(); } else me = db.users[ses.id] || null; }
    if (me) { me.seen = Date.now(); if (Date.now() - (lastSaved.get(me.id) || 0) > 60000) { lastSaved.set(me.id, Date.now()); save(); } }
    const need = () => { if (!me) throw fail(401, 'Требуется вход'); return me; };

    if (route == 'POST /api/register') {
      if (limited(ip)) throw fail(429, 'Слишком много попыток, подождите');
      const name = String(b.name || '').trim().slice(0, 40), un = String(b.username || '').trim().replace(/^@/, ''), pw = String(b.password || '');
      if (!name) throw fail(400, 'Введите ник');
      if (!UN.test(un)) throw fail(400, 'Юзернейм: от 3 символов, латиница, цифры и _');
      if (pw.length < 6 || pw.length > 200) throw fail(400, 'Пароль не короче 6 символов');
      if (taken(un)) throw fail(409, 'Этот юзернейм занят');
      const salt = crypto.randomBytes(16).toString('hex');
      const u = { id: crypto.randomBytes(8).toString('hex'), username: un, name, bio: '', salt, hash: hash(pw, salt), events: [], evSeq: 0, created: Date.now() };
      db.users[u.id] = u; if (un.toLowerCase() == ADMIN && !db.adminId) db.adminId = u.id;
      return send(200, { token: newSession(u), user: pub(u) });
    }
    if (route == 'POST /api/login') {
      if (limited(ip)) throw fail(429, 'Слишком много попыток, подождите');
      const u = byName(String(b.username || '').trim().replace(/^@/, ''));
      if (!u || !same(hash(String(b.password || ''), u.salt), u.hash)) throw fail(401, 'Неверный юзернейм или пароль');
      return send(200, { token: newSession(u), user: pub(u) });
    }
    if (route == 'POST /api/logout') { delete db.sessions[tok]; save(); return send(200, {}); }

    if (route == 'POST /api/username') {
      const u = need(), un = String(b.username || '').trim().replace(/^@/, '');
      if (!UN.test(un)) throw fail(400, 'Юзернейм: от 3 символов, латиница, цифры и _');
      if (taken(un, u.id)) throw fail(409, 'Этот юзернейм занят');
      u.username = un; save(); return send(200, { username: un });
    }
    if (route == 'POST /api/profile') {
      const u = need(); const name = String(b.name || '').trim().slice(0, 40);
      if (name) u.name = name; u.bio = String(b.bio || '').slice(0, 70); save(); return send(200, {});
    }
    if (route == 'POST /api/avatar') {
      const u = need(), img = String(b.image || '');
      if (img === '') { delete u.avatar; u.av = 0; }
      else {
        const m = /^data:image\/jpeg;base64,([A-Za-z0-9+/=]+)$/.exec(img);
        const raw = m && Buffer.from(m[1], 'base64');
        if (!m || m[1].length > 300000 || raw[0] != 0xFF || raw[1] != 0xD8) throw fail(400, 'Нужно фото JPEG не больше ~200 КБ');
        u.avatar = m[1]; u.av = Date.now();
      }
      save(); return send(200, { v: u.av || 0 });
    }
    if (route == 'GET /api/user') {
      const u = need(), t = byName(String(url.searchParams.get('u') || '').replace(/^@/, ''));
      if (!t) throw fail(404, 'Пользователь не найден');
      return send(200, Object.assign(info(t, u), { bio: t.bio || '' }));
    }
    if (route == 'GET /api/search') {
      need(); const q = fold(url.searchParams.get('q') || '').trim().replace(/^@/, '');
      if (!q) return send(200, { users: [] });
      const rank = u => { const n = fold(u.username), m = fold(u.name); return n == q ? 0 : n.startsWith(q) ? 1 : n.includes(q) ? 2 : m.startsWith(q) ? 3 : m.includes(q) ? 4 : 9; };
      const users = Object.values(db.users).map(u => ({ u, r: rank(u) })).filter(x => x.r < 9).sort((a, c) => a.r - c.r).slice(0, 20).map(x => ({ u: x.u.username, name: x.u.name, a: x.u.av || 0 }));
      return send(200, { users });
    }
    if (route == 'POST /api/send') {
      const u = need(), to = byName(String(b.to || ''));
      if (!to) throw fail(404, 'Пользователь не найден');
      if (to.id == u.id) throw fail(400, 'Нельзя написать самому себе');
      const m = { id: ++db.seq, f: u.id, to: to.id, cid: String(b.cid || '').slice(0, 40), t: Date.now() };
      if (b.gift) {
        const items = (Array.isArray(b.items) && b.items.length ? b.items : [b.gift]).slice(0, 50).map(cleanItem);
        m.gift = cleanItem(b.gift); m.items = items; m.qty = Math.max(1, Math.min(50, +b.qty || 1));
        m.note = String(b.note || '').slice(0, 100); m.anon = !!b.anon;
      } else {
        m.text = String(b.text || '').slice(0, 4000);
        if (!m.text.trim()) throw fail(400, 'Пустое сообщение');
        if (b.reply) m.reply = String(b.reply).slice(0, 200);
      }
      db.msgs.push(m); save(); return send(200, { msg: { id: m.id, cid: m.cid } });
    }
    if (route == 'GET /api/sync') {
      const u = need(), after = +url.searchParams.get('after') || 0, ev = +url.searchParams.get('ev') || 0;
      let out = [];
      for (let i = db.msgs.length - 1; i >= 0 && db.msgs[i].id > after; i--) { const m = db.msgs[i]; if (m.f == u.id || m.to == u.id) out.push(m); }
      out = out.reverse().slice(0, 500);
      const names = {}, nm = id => { const x = db.users[id]; if (!x) return 'удалён'; names[x.username.toLowerCase()] = x.name; return x.username; };
      const msgs = out.map(m => ({ id: m.id, from: nm(m.f), to: nm(m.to), text: m.text, reply: m.reply, cid: m.cid, gift: m.gift, items: m.items, qty: m.qty, note: m.note, anon: m.anon, t: m.t }));
      const sp = url.searchParams.get('sp');
      if (['all', 'contacts', 'nobody'].includes(sp) && u.seenPriv != sp) { u.seenPriv = sp; save(); }
      const pres = {};
      for (const n of (url.searchParams.get('p') || '').split(',').slice(0, 50)) { const t = n && byName(n); if (t) pres[t.username.toLowerCase()] = info(t, u); }
      return send(200, { me: pub(u), msgs, names, pres, events: u.events.filter(e => e.id > ev) });
    }
    if (route == 'POST /api/admin/grant' || route == 'GET /api/admin/log') {
      const u = need(); if (u.id != db.adminId) throw fail(403, 'Нет доступа');
      if (route == 'POST /api/admin/grant') {
        const to = byName(String(b.to || '').replace(/^@/, ''));
        if (!to) throw fail(404, 'Пользователь не найден');
        const kind = b.kind, n = Math.floor(+b.n);
        if (kind == 'stars' ? !(n >= 1 && n <= 1e9) : kind == 'prem' ? ![1, 3, 6, 12].includes(n) : true) throw fail(400, 'Неверные параметры выдачи');
        to.events.push({ id: ++to.evSeq, type: kind, n, t: Date.now() }); if (to.events.length > 200) to.events.shift();
        db.adminLog.unshift({ t: Date.now(), to: to.username, kind, n }); db.adminLog = db.adminLog.slice(0, 200); save();
      }
      return send(200, { log: db.adminLog.slice(0, 30) });
    }
    send(404, { error: 'Не найдено' });
  } catch (e) {
    if (!e.status) console.error(e);
    send(e.status || 500, { error: e.status ? e.message : 'Ошибка сервера' });
  }
});
server.listen(PORT, HOST, () => console.log(`Мессенджер: http://localhost:${PORT}  (данные: ${FILE})`));
