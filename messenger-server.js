// Сервер мессенджера. Запуск: node messenger-server.js  (Node 18+, зависимостей нет)
// Рядом должен лежать messenger-app.html, сервер отдаёт его по адресу «/».
// Хранилище: если заданы UPSTASH_REDIS_REST_URL и UPSTASH_REDIS_REST_TOKEN, данные лежат в Upstash Redis
// и переживают перезапуск; иначе они сохраняются в файл data/db.json (на бесплатном Render он стирается).
// Прочее: PORT, HOST, DATA_DIR, ADMIN_USERNAME (по умолчанию admin6767), ASSETLINKS (для APK, необязательно).
'use strict';
const http = require('http'), fs = require('fs'), path = require('path'), crypto = require('crypto');
const PORT = +process.env.PORT || 3000, HOST = process.env.HOST || '0.0.0.0';
const ADMIN = (process.env.ADMIN_USERNAME || 'admin6767').toLowerCase();
const DIR = process.env.DATA_DIR || path.join(__dirname, 'data'), FILE = path.join(DIR, 'db.json');
fs.mkdirSync(DIR, { recursive: true });

const REDIS_URL = (process.env.UPSTASH_REDIS_REST_URL || '').replace(/\/$/, ''), REDIS_TOKEN = process.env.UPSTASH_REDIS_REST_TOKEN || '';
const REMOTE = !!(REDIS_URL && REDIS_TOKEN);
const db = { users: {}, sessions: {}, msgs: [], seq: 0, adminId: null, adminLog: [] };
// что уже записано во внешнюю базу: пишем только изменения
const snap = { users: new Map(), av: new Map(), seen: new Map(), sess: new Set(), msgs: 0, meta: '' };

async function redis(cmds) {
  const out = [];
  for (let i = 0; i < cmds.length;) {
    let n = 0, j = i;
    while (j < cmds.length && (j == i || n + JSON.stringify(cmds[j]).length < 8e5)) { n += JSON.stringify(cmds[j]).length; j++; }
    const r = await fetch(REDIS_URL + '/pipeline', { method: 'POST', headers: { Authorization: 'Bearer ' + REDIS_TOKEN, 'Content-Type': 'application/json' }, body: JSON.stringify(cmds.slice(i, j)) });
    if (!r.ok) throw new Error('Redis HTTP ' + r.status + ' ' + (await r.text()).slice(0, 200));
    const a = await r.json(), bad = a.find(x => x.error);
    if (bad) throw new Error('Redis: ' + bad.error);
    out.push(...a.map(x => x.result)); i = j;
  }
  return out;
}
// «был в сети» пишем в базу не чаще раза в 5 минут, чтобы не тратить лимит команд
const userJson = u => {
  const { avatar, ...rest } = u, ps = snap.seen.get(u.id);
  rest.seen = ps === undefined || (u.seen || 0) - ps > 3e5 ? (u.seen || 0) : ps;
  return JSON.stringify(rest);
};
async function flushRemote() {
  const cmds = [], done = [];
  const meta = JSON.stringify({ adminId: db.adminId, adminLog: db.adminLog });
  if (meta !== snap.meta) { cmds.push(['SET', 'meta', meta]); done.push(() => { snap.meta = meta; }); }
  for (const u of Object.values(db.users)) {
    const js = userJson(u);
    if (snap.users.get(u.id) !== js) { cmds.push(['SET', 'u:' + u.id, js]); done.push(() => { snap.users.set(u.id, js); snap.seen.set(u.id, JSON.parse(js).seen); }); }
    const av = u.av || 0;
    if ((snap.av.get(u.id) || 0) !== av) { cmds.push(u.avatar ? ['SET', 'a:' + u.id, u.avatar] : ['DEL', 'a:' + u.id]); done.push(() => { snap.av.set(u.id, av); }); }
  }
  for (const t of Object.keys(db.sessions)) if (!snap.sess.has(t)) { cmds.push(['SET', 's:' + t, JSON.stringify(db.sessions[t]), 'EX', String(90 * 86400)]); done.push(() => { snap.sess.add(t); }); }
  for (const t of snap.sess) if (!db.sessions[t]) { cmds.push(['DEL', 's:' + t]); done.push(() => { snap.sess.delete(t); }); }
  if (db.msgs.length > snap.msgs) { const to = db.msgs.length; cmds.push(['RPUSH', 'm', ...db.msgs.slice(snap.msgs).map(m => JSON.stringify(m))]); done.push(() => { snap.msgs = to; }); }
  if (!cmds.length) return;
  await redis(cmds); done.forEach(f => f());
}
async function loadRemote() {
  const scan = async pat => { let cur = '0'; const ks = []; do { const [[c, k]] = await redis([['SCAN', cur, 'MATCH', pat, 'COUNT', '1000']]); cur = c; ks.push(...k); } while (cur !== '0'); return ks; };
  const mget = async keys => { const v = []; for (let i = 0; i < keys.length; i += 50) v.push(...(await redis([['MGET', ...keys.slice(i, i + 50)]]))[0]); return v; };
  const [meta] = await redis([['GET', 'meta']]);
  if (meta) { const m = JSON.parse(meta); db.adminId = m.adminId || null; db.adminLog = m.adminLog || []; snap.meta = meta; }
  const uk = await scan('u:*'), uv = await mget(uk);
  uv.forEach(js => { if (!js) return; const u = JSON.parse(js); db.users[u.id] = u; snap.users.set(u.id, js); snap.seen.set(u.id, u.seen || 0); });
  const ak = await scan('a:*'), av = await mget(ak);
  ak.forEach((k, i) => { const u = db.users[k.slice(2)]; if (u && av[i]) { u.avatar = av[i]; snap.av.set(u.id, u.av || 0); } });
  const sk = await scan('s:*'), sv = await mget(sk);
  sk.forEach((k, i) => { if (sv[i]) { db.sessions[k.slice(2)] = JSON.parse(sv[i]); snap.sess.add(k.slice(2)); } });
  const [ms] = await redis([['LRANGE', 'm', '0', '-1']]);
  let last = 0; for (const x of ms) { const m = JSON.parse(x); if (m.id > last) { db.msgs.push(m); last = m.id; } }
  snap.msgs = db.msgs.length; db.seq = last;
}
let timer = null, flushing = false, again = false;
async function flush() {
  if (flushing) { again = true; return; }
  flushing = true;
  try {
    if (REMOTE) await flushRemote();
    else { const t = FILE + '.tmp'; fs.writeFileSync(t, JSON.stringify(db)); fs.renameSync(t, FILE); }
  } finally { flushing = false; if (again) { again = false; save(); } }
}
const save = () => { if (timer) return; timer = setTimeout(() => { timer = null; flush().catch(e => { console.error('Не удалось сохранить:', e.message); setTimeout(save, 5000); }); }, 500); };
const flushAll = async () => { while (flushing) await new Promise(r => setTimeout(r, 100)); await flush(); };
['SIGINT', 'SIGTERM'].forEach(sg => process.on(sg, () => { const t = setTimeout(() => process.exit(0), 8000); flushAll().catch(() => {}).finally(() => { clearTimeout(t); process.exit(0); }); }));
process.on('unhandledRejection', e => console.error('Ошибка:', e && e.message || e));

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
const ICON192 = Buffer.from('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', 'base64');
const ICON512 = Buffer.from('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', 'base64');
const SW = `self.addEventListener('install', () => self.skipWaiting());
self.addEventListener('activate', e => e.waitUntil(self.clients.claim()));
self.addEventListener('fetch', e => { if (e.request.mode === 'navigate') e.respondWith(fetch(e.request).catch(() => new Response('<meta charset=utf-8><body style="font-family:sans-serif;padding:24px">Нет соединения с сервером. Попробуйте ещё раз.', { status: 503, headers: { 'Content-Type': 'text/html;charset=utf-8' } }))); });`;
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
    if (req.method == 'GET' && p == '/manifest.webmanifest') {
      const ic = (n, purpose) => ({ src: '/icon-' + n + '.png', sizes: n + 'x' + n, type: 'image/png', purpose });
      res.writeHead(200, { 'Content-Type': 'application/manifest+json; charset=utf-8', 'Cache-Control': 'no-cache' });
      return res.end(JSON.stringify({ name: 'Мессенджер', short_name: 'Мессенджер', description: 'Мессенджер с подарками, Premium и звёздами', lang: 'ru', start_url: '/', scope: '/', id: '/', display: 'standalone', orientation: 'portrait', background_color: '#0e8f7e', theme_color: '#0e8f7e', icons: [ic(192, 'any'), ic(512, 'any'), ic(192, 'maskable'), ic(512, 'maskable')] }));
    }
    if (req.method == 'GET' && (p == '/icon-192.png' || p == '/icon-512.png')) {
      res.writeHead(200, { 'Content-Type': 'image/png', 'Cache-Control': 'public, max-age=86400' });
      return res.end(p == '/icon-192.png' ? ICON192 : ICON512);
    }
    if (req.method == 'GET' && p == '/sw.js') {
      res.writeHead(200, { 'Content-Type': 'text/javascript; charset=utf-8', 'Cache-Control': 'no-cache', 'Service-Worker-Allowed': '/' });
      return res.end(SW);
    }
    if (req.method == 'GET' && p == '/.well-known/assetlinks.json') {
      res.writeHead(200, { 'Content-Type': 'application/json' });
      return res.end(process.env.ASSETLINKS || '[]');
    }
    if (req.method == 'GET' && (p == '/' || p == '/messenger-app.html')) {
      res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-store', 'X-Content-Type-Options': 'nosniff' });
      return res.end(fs.readFileSync(path.join(__dirname, 'messenger-app.html')));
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
(async () => {
  try {
    if (REMOTE) await loadRemote();
    else { try { Object.assign(db, JSON.parse(fs.readFileSync(FILE, 'utf8'))); } catch (e) {} }
  } catch (e) { console.error('Не удалось подключиться к базе данных:', e.message); process.exit(1); }
  server.listen(PORT, HOST, () => console.log(`Мессенджер: http://localhost:${PORT}\nХранилище: ${REMOTE ? 'Upstash Redis (данные сохраняются)' : 'файл ' + FILE + ' (на бесплатном Render стирается при перезапуске)'}\nПользователей: ${Object.keys(db.users).length}, сообщений: ${db.msgs.length}`));
})();
