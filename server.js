'use strict';
// Relay em memoria: guarda o ultimo estado de cada cliente por sala e devolve o estado dos outros.
// Nada vai para disco. Reiniciar o processo apaga todas as salas.
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');

const PORT = Number(process.env.PORT) || 8787;
const MAX_BODY = Number(process.env.MAX_BODY) || 400000;      // bytes por requisicao
const MAX_ROOMS = Number(process.env.MAX_ROOMS) || 500;
const MAX_PEERS = Number(process.env.MAX_PEERS) || 8;          // clientes que enviam, por sala
const PEER_TTL_MS = Number(process.env.PEER_TTL_MS) || 25000;  // sem poll por esse tempo = saiu
const RATE_PER_SEC = Number(process.env.RATE_PER_SEC) || 20;   // requisicoes/s por IP
const TRUST_PROXY = process.env.TRUST_PROXY === '1' || !!process.env.RENDER; // usar X-Forwarded-For (atras de proxy)
const CHAT_ROOM_RE = /^HATSUCHAT/;                           // salas do chat (sem limite de pessoas)

// ---- historico do chat global (guardado no servidor) ----
const GLOBAL_ROOM = process.env.GLOBAL_ROOM || 'HATSUCHAT_GLOBAL_V1';
const MEM_MAX = Number(process.env.CHAT_MEM) || 2000;          // mensagens mantidas na memoria (todas ficam gravadas)
const JOIN_HISTORY = Number(process.env.CHAT_JOIN) || 60;      // quantas mensagens quem entra recebe
const PAGE_MAX = 200;                                          // maximo por resposta
const MAX_TEXT = Number(process.env.MAX_TEXT) || 10000;                                          // caracteres por mensagem
const MIN_GAP_MS = 700;                                        // intervalo minimo entre mensagens da mesma pessoa
const DATA_DIR = process.env.DATA_DIR || path.join(__dirname, 'data');
const UP_URL = process.env.UPSTASH_REDIS_REST_URL || '';
const UP_TOKEN = process.env.UPSTASH_REDIS_REST_TOKEN || '';
const AV_MAX = Number(process.env.AV_MAX) || 8000000;
const AV_CHUNK = 240000;
const MAX_AVS = Number(process.env.MAX_AVS) || 200;
const AV_DIR = path.join(DATA_DIR, 'avatars');
const ROOM_MEM = Number(process.env.ROOM_MEM) || 400;
const MAX_HROOMS = Number(process.env.MAX_HROOMS) || 20000;
const HIST_RE = /^(HATSUNICK|HATSUDM)_/;
const TOK_RE = /^[A-Za-z0-9]{16,64}$/;

const ROOM_RE = /^[A-Za-z0-9_.-]{6,40}$/;
const CLIENT_RE = /^[A-Za-z0-9]{8,32}$/;

const rooms = new Map(); // room -> Map(clientId -> { name, userId, rev, data, seen })

function send(res, code, obj) {
  const body = JSON.stringify(obj);
  res.writeHead(code, {
    'Content-Type': 'application/json',
    'Content-Length': Buffer.byteLength(body),
    'Cache-Control': 'no-store',
  });
  res.end(body);
}

function readJson(req, res, cb, maxBytes) {
  const limitB = maxBytes || MAX_BODY;
  let size = 0;
  const chunks = [];
  let aborted = false;
  req.on('data', (c) => {
    if (aborted) return;
    size += c.length;
    if (size > limitB) {
      aborted = true;
      send(res, 413, { error: 'payload grande demais (limite ' + limitB + ' bytes)' });
      req.destroy();
      return;
    }
    chunks.push(c);
  });
  req.on('end', () => {
    if (aborted) return;
    let parsed;
    try {
      parsed = JSON.parse(Buffer.concat(chunks).toString('utf8'));
    } catch (e) {
      return send(res, 400, { error: 'JSON invalido' });
    }
    if (parsed === null || typeof parsed !== 'object' || Array.isArray(parsed)) {
      return send(res, 400, { error: 'corpo precisa ser um objeto JSON' });
    }
    cb(parsed);
  });
  req.on('error', () => {});
}

// limitador simples de janela fixa de 1s por IP
const hits = new Map();
function limited(req) {
  let ip = req.socket.remoteAddress || '?';
  if (TRUST_PROXY) {
    const xff = req.headers['x-forwarded-for'];
    if (typeof xff === 'string' && xff.length > 0) ip = xff.split(',')[0].trim();
  }
  const sec = Math.floor(Date.now() / 1000);
  const h = hits.get(ip);
  if (!h || h.sec !== sec) {
    hits.set(ip, { sec, n: 1 });
    return false;
  }
  h.n += 1;
  return h.n > RATE_PER_SEC;
}

function pruneRoom(room) {
  const peers = rooms.get(room);
  if (!peers) return;
  const now = Date.now();
  for (const [id, p] of peers) {
    if (now - p.seen > PEER_TTL_MS) peers.delete(id);
  }
  if (peers.size === 0) rooms.delete(room);
}

setInterval(() => {
  for (const room of Array.from(rooms.keys())) pruneRoom(room);
  const sec = Math.floor(Date.now() / 1000);
  for (const [ip, h] of hits) if (h.sec < sec - 5) hits.delete(ip);
  const pcut = Date.now() - 120000;
  for (const [u, p] of pend) if (p.at < pcut) pend.delete(u);
  const cut = Date.now() - 60000;
  for (const [u, t] of lastSay) if (t < cut) lastSay.delete(u);
}, 10000).unref();

function handlePush(room, body, res) {
  const c = body.c;
  if (typeof c !== 'string' || !CLIENT_RE.test(c)) return send(res, 400, { error: 'client id invalido' });
  if (typeof body.name !== 'string' || body.name.length < 1 || body.name.length > 40) {
    return send(res, 400, { error: 'name invalido' });
  }
  if (typeof body.userId !== 'number' || !Number.isFinite(body.userId)) {
    return send(res, 400, { error: 'userId invalido' });
  }
  const data = body.data;
  if (data === null || typeof data !== 'object' || Array.isArray(data) || (data.__t !== 'T' && data.__t !== 'CHAT')) {
    return send(res, 400, { error: 'data invalido' });
  }
  pruneRoom(room);
  let peers = rooms.get(room);
  if (!peers) {
    if (rooms.size >= MAX_ROOMS) return send(res, 503, { error: 'servidor cheio' });
    peers = new Map();
    rooms.set(room, peers);
  }
  const existing = peers.get(c);
  const maxPeers = CHAT_ROOM_RE.test(room) ? Infinity : MAX_PEERS;
  if (!existing && peers.size >= maxPeers) return send(res, 403, { error: 'sala cheia' });
  const rev = (existing ? existing.rev : 0) + 1;
  peers.set(c, { name: body.name, userId: body.userId, rev, data, seen: Date.now() });
  return send(res, 200, { ok: true, rev });
}

async function handlePull(room, url, res) {
  const c = url.searchParams.get('c') || '';
  if (!CLIENT_RE.test(c)) return send(res, 400, { error: 'client id invalido' });
  const noData = url.searchParams.get('nodata') === '1';
  const known = new Map();
  const knownRaw = url.searchParams.get('known') || '';
  if (knownRaw.length <= 2000) {
    for (const part of knownRaw.split(',')) {
      const i = part.lastIndexOf(':');
      if (i > 0) known.set(part.slice(0, i), Number(part.slice(i + 1)));
    }
  }
  pruneRoom(room);
  const peers = rooms.get(room);
  const out = [];
  let registered = false;
  if (peers) {
    const me = peers.get(c);
    if (me) {
      me.seen = Date.now(); // quem envia tambem mantem presenca pelo poll
      registered = true;
    }
    for (const [id, p] of peers) {
      if (id === c) continue;
      const item = { c: id, name: p.name, userId: p.userId, rev: p.rev };
      if (!noData && known.get(id) !== p.rev) item.data = p.data;
      out.push(item);
    }
  }
  const resp = { peers: out, registered };
  const gRaw = url.searchParams.get('gafter');
  if (gRaw !== null) {
    const hs = histFor(room);
    if (hs) {
      if (!hs.ready && room !== GLOBAL_ROOM) await waitReady(hs);
      if (hs.ready) resp.g = buildG(hs, gRaw);
      else if (room !== GLOBAL_ROOM) return send(res, 503, { error: 'historico carregando, tente de novo' });
    }
  }
  return send(res, 200, resp);
}

function handleLeave(room, body, res) {
  const c = body.c;
  if (typeof c === 'string' && CLIENT_RE.test(c)) {
    const peers = rooms.get(room);
    if (peers) {
      peers.delete(c);
      if (peers.size === 0) rooms.delete(room);
    }
  }
  return send(res, 200, { ok: true });
}


function safeName(room) {
  return room.replace(/[^A-Za-z0-9_-]/g, (c) => '~' + c.charCodeAt(0).toString(16));
}

function makeMemoryStore() {
  let count = 0;
  return {
    kind: 'memoria (some ao reiniciar)',
    async init() { return { tail: [], total: 0 }; },
    async append() { count += 1; return count; },
  };
}

function makeFileStore(room) {
  const file = path.join(DATA_DIR, room === GLOBAL_ROOM ? 'chat-global.jsonl' : 'chat-' + safeName(room) + '.jsonl');
  let count = 0;
  let chain = Promise.resolve();
  return {
    kind: 'arquivo ' + file,
    async init(memMax) {
      fs.mkdirSync(DATA_DIR, { recursive: true });
      const tail = [];
      if (fs.existsSync(file)) {
        const lines = fs.readFileSync(file, 'utf8').split('\n').filter(Boolean);
        count = lines.length;
        for (let i = Math.max(0, lines.length - memMax); i < lines.length; i++) {
          try { tail.push(Object.assign({ s: i + 1 }, JSON.parse(lines[i]))); } catch (e) {}
        }
      }
      return { tail, total: count };
    },
    async append(m) {
      const s = ++count;
      chain = chain
        .then(() => fs.promises.appendFile(file, JSON.stringify(m) + '\n'))
        .catch((e) => console.error('erro ao gravar historico:', e.message));
      return s;
    },
  };
}

function makeUpstashStore(room) {
  const key = room === GLOBAL_ROOM ? (process.env.UPSTASH_KEY || 'hatsu:chat:global') : 'hatsu:chat:' + room;
  async function cmd(args) {
    const r = await fetch(UP_URL, {
      method: 'POST',
      headers: { Authorization: 'Bearer ' + UP_TOKEN, 'Content-Type': 'application/json' },
      body: JSON.stringify(args),
    });
    const j = await r.json();
    if (!r.ok || j.error) throw new Error(j.error || ('HTTP ' + r.status));
    return j.result;
  }
  return {
    kind: 'Upstash Redis',
    async init(memMax) {
      const total = Number(await cmd(['LLEN', key])) || 0;
      const from = Math.max(0, total - memMax);
      const items = total > 0 ? await cmd(['LRANGE', key, String(from), '-1']) : [];
      const tail = [];
      items.forEach((raw, i) => {
        try { tail.push(Object.assign({ s: from + i + 1 }, JSON.parse(raw))); } catch (e) {}
      });
      return { tail, total };
    },
    async append(m) { return Number(await cmd(['RPUSH', key, JSON.stringify(m)])); },
  };
}

function makeStore(room) {
  return (UP_URL && UP_TOKEN) ? makeUpstashStore(room) : makeFileStore(room);
}

const hrooms = new Map();
const lastSay = new Map();

function histFor(room) {
  let h = hrooms.get(room);
  if (h) return h;
  if (room !== GLOBAL_ROOM && !HIST_RE.test(room)) return null;
  if (hrooms.size >= MAX_HROOMS) return null;
  h = { room, hist: [], lastSeq: 0, ready: false, store: makeStore(room), memMax: room === GLOBAL_ROOM ? MEM_MAX : ROOM_MEM };
  hrooms.set(room, h);
  h.readyP = histInit(h);
  return h;
}

async function histInit(h) {
  for (;;) {
    try {
      const r = await h.store.init(h.memMax);
      h.hist = r.tail;
      h.lastSeq = Math.max(r.total, h.hist.length ? h.hist[h.hist.length - 1].s : 0);
      h.ready = true;
      if (h.room === GLOBAL_ROOM) console.log('historico do chat pronto: ' + h.lastSeq + ' mensagens, guardado em ' + h.store.kind);
      return;
    } catch (e) {
      console.error('falha ao carregar historico de ' + h.room + ' (' + e.message + '), tentando de novo em 5s');
      await new Promise((ok) => setTimeout(ok, 5000));
    }
  }
}

function waitReady(h) {
  return Promise.race([h.readyP, new Promise((ok) => setTimeout(ok, 6000))]);
}

function cleanText(v, max) {
  if (typeof v !== 'string') return '';
  const t = v.replace(/[\u0000-\u001f\u007f]/g, ' ').trim();
  return Array.from(t).slice(0, max).join('').trim();
}

function buildG(h, afterRaw) {
  let after = Number(afterRaw);
  if (!Number.isFinite(after)) after = -1;
  let reset = false;
  if (after > h.lastSeq) { reset = true; after = -1; }
  let msgs;
  if (after < 0) {
    msgs = h.hist.slice(-JOIN_HISTORY);
  } else {
    let i = h.hist.length;
    while (i > 0 && h.hist[i - 1].s > after) i--;
    msgs = h.hist.slice(i, i + PAGE_MAX);
  }
  const last = msgs.length ? msgs[msgs.length - 1].s : (after >= 0 ? after : h.lastSeq);
  const out = { msgs: msgs.map((m) => ({ s: m.s, u: m.u, n: m.n, t: m.t, x: m.x })), last };
  if (reset) out.reset = true;
  return out;
}

async function handleSay(room, body, res) {
  const h = histFor(room);
  if (!h) return send(res, 404, { error: 'sala sem historico' });
  if (!h.ready) await waitReady(h);
  if (!h.ready) return send(res, 503, { error: 'historico carregando, tente de novo' });
  if (typeof body.userId !== 'number' || !Number.isFinite(body.userId)) return send(res, 400, { error: 'userId invalido' });
  const text = cleanText(body.text, MAX_TEXT);
  if (!text) return send(res, 400, { error: 'mensagem vazia' });
  const name = cleanText(body.n, 40) || cleanText(body.name, 40) || '?';
  const now = Date.now();
  const gapKey = room + ':' + body.userId;
  const prev = lastSay.get(gapKey) || 0;
  if (now - prev < MIN_GAP_MS) return send(res, 429, { error: 'devagar' });
  lastSay.set(gapKey, now);
  const m = { u: body.userId, n: name, t: Math.floor(now / 1000), x: text };
  let s;
  try {
    s = await h.store.append(m);
  } catch (e) {
    console.error('erro ao gravar mensagem:', e.message);
    return send(res, 502, { error: 'falha ao gravar a mensagem' });
  }
  h.hist.push(Object.assign({ s }, m));
  if (h.hist.length > 1 && h.hist[h.hist.length - 2].s > s) h.hist.sort((x, y) => x.s - y.s);
  while (h.hist.length > h.memMax) h.hist.shift();
  if (s > h.lastSeq) h.lastSeq = s;
  return send(res, 200, { ok: true, s, t: m.t });
}

const avs = new Map();
const pend = new Map();

function avFile(uid) {
  return path.join(AV_DIR, uid + '.img');
}

function avLoad() {
  try {
    fs.mkdirSync(AV_DIR, { recursive: true });
    for (const f of fs.readdirSync(AV_DIR)) {
      const m = f.match(/^(\d{1,13})\.json$/);
      if (!m) continue;
      try {
        const meta = JSON.parse(fs.readFileSync(path.join(AV_DIR, f), 'utf8'));
        const st = fs.statSync(avFile(m[1]));
        if (typeof meta.tok === 'string' && typeof meta.h === 'string' && st.size <= AV_MAX) {
          avs.set(m[1], { tok: meta.tok, h: meta.h, e: meta.e === 'jpg' ? 'jpg' : 'png', size: st.size, at: Number(meta.at) || 0 });
        }
      } catch (e) {}
    }
    console.log('fotos de perfil carregadas: ' + avs.size);
  } catch (e) {
    console.warn('fotos de perfil: sem disco (' + e.message + ')');
  }
}

function avDrop(uid) {
  fs.promises.unlink(avFile(uid)).catch(() => {});
  fs.promises.unlink(path.join(AV_DIR, uid + '.json')).catch(() => {});
}

async function avGet(res, url, uid) {
  const a = avs.get(uid);
  if (!a) return send(res, 404, { error: 'sem foto' });
  const n = Math.ceil(a.size / AV_CHUNK);
  const iRaw = url.searchParams.get('i');
  if (iRaw === null) return send(res, 200, { h: a.h, e: a.e, n, z: a.size });
  const i = Number(iRaw);
  if (!Number.isInteger(i) || i < 0 || i >= n) return send(res, 400, { error: 'parte invalida' });
  let fh;
  try {
    fh = await fs.promises.open(avFile(uid), 'r');
    const buf = Buffer.alloc(Math.min(AV_CHUNK, a.size - i * AV_CHUNK));
    await fh.read(buf, 0, buf.length, i * AV_CHUNK);
    return send(res, 200, { h: a.h, i, d: buf.toString('base64') });
  } catch (e) {
    return send(res, 500, { error: 'falha ao ler a foto' });
  } finally {
    if (fh) await fh.close().catch(() => {});
  }
}

async function avPost(res, uid, del, b) {
  const tok = b.t;
  if (typeof tok !== 'string' || !TOK_RE.test(tok)) return send(res, 400, { error: 'token invalido' });
  const cur = avs.get(uid);
  if (cur && cur.tok !== tok) return send(res, 403, { error: 'esse perfil ja tem outro dono' });
  if (del) {
    pend.delete(uid);
    if (cur) { avs.delete(uid); avDrop(uid); }
    return send(res, 200, { ok: true });
  }
  const i = b.i;
  const n = b.n;
  if (!Number.isInteger(i) || !Number.isInteger(n) || n < 1 || n > Math.ceil(AV_MAX / AV_CHUNK) || i < 0 || i >= n) return send(res, 400, { error: 'parte invalida' });
  if (typeof b.d !== 'string' || b.d.length < 4) return send(res, 400, { error: 'imagem invalida' });
  const part = Buffer.from(b.d, 'base64');
  if (part.length > AV_CHUNK) return send(res, 413, { error: 'parte grande demais' });
  let p = pend.get(uid);
  if (i === 0) {
    if (!p && pend.size >= 10) return send(res, 503, { error: 'servidor ocupado, tente de novo' });
    p = { tok, n, parts: new Array(n), got: 0, at: Date.now() };
    pend.set(uid, p);
  } else if (!p || p.tok !== tok || p.n !== n) {
    return send(res, 409, { error: 'recomece o envio' });
  }
  if (!p.parts[i]) p.got += 1;
  p.parts[i] = part;
  p.at = Date.now();
  if (p.got < n) return send(res, 200, { ok: true, part: i });
  pend.delete(uid);
  const buf = Buffer.concat(p.parts);
  if (buf.length > AV_MAX) return send(res, 413, { error: 'imagem grande demais (max ' + Math.floor(AV_MAX / 1048576) + ' MB)' });
  let e = null;
  if (buf.length > 16 && buf[0] === 0x89 && buf[1] === 0x50 && buf[2] === 0x4e && buf[3] === 0x47) e = 'png';
  else if (buf.length > 16 && buf[0] === 0xff && buf[1] === 0xd8 && buf[2] === 0xff) e = 'jpg';
  if (!e) return send(res, 400, { error: 'so png ou jpg' });
  const h = crypto.createHash('sha1').update(buf).digest('hex').slice(0, 16);
  const a = { tok, h, e, size: buf.length, at: Date.now() };
  try {
    await fs.promises.mkdir(AV_DIR, { recursive: true });
    await fs.promises.writeFile(avFile(uid), buf);
    await fs.promises.writeFile(path.join(AV_DIR, uid + '.json'), JSON.stringify({ tok, h, e, at: a.at }));
  } catch (err) {
    console.error('erro ao gravar foto:', err.message);
    return send(res, 500, { error: 'falha ao gravar a foto' });
  }
  avs.set(uid, a);
  if (avs.size > MAX_AVS) {
    let oldK = null;
    let oldT = Infinity;
    for (const [k, v] of avs) if (k !== uid && v.at < oldT) { oldT = v.at; oldK = k; }
    if (oldK !== null) { avs.delete(oldK); avDrop(oldK); }
  }
  return send(res, 200, { ok: true, h });
}

function handleAv(req, res, url, uid, del) {
  const fail = (e) => { console.error(e); send(res, 500, { error: 'erro interno' }); };
  if (req.method === 'GET' && !del) return avGet(res, url, uid).catch(fail);
  if (req.method !== 'POST') return send(res, 405, { error: 'metodo nao permitido' });
  return readJson(req, res, (b) => { avPost(res, uid, del, b).catch(fail); });
}

const server = http.createServer((req, res) => {
  let url;
  try {
    url = new URL(req.url, 'http://localhost');
  } catch (e) {
    return send(res, 400, { error: 'url invalida' });
  }
  if (req.method === 'GET' && url.pathname === '/health') {
    const g = hrooms.get(GLOBAL_ROOM);
    return send(res, 200, { ok: true, chat: !!(g && g.ready), msgs: g ? g.lastSeq : 0, avs: avs.size });
  }
  if (limited(req)) return send(res, 429, { error: 'muitas requisicoes' });

  const am = url.pathname.match(/^\/a\/(\d{1,13})(?:\/(del))?$/);
  if (am) return handleAv(req, res, url, am[1], am[2] === 'del');

  const m = url.pathname.match(/^\/r\/([^/]+)(?:\/(push|leave|say))?$/);
  if (!m || !ROOM_RE.test(m[1])) return send(res, 404, { error: 'rota invalida' });
  const room = m[1];
  const action = m[2];

  if (req.method === 'GET' && !action) return handlePull(room, url, res).catch((e) => { console.error(e); send(res, 500, { error: 'erro interno' }); });
  if (req.method === 'POST' && action === 'push') return readJson(req, res, (b) => handlePush(room, b, res));
  if (req.method === 'POST' && action === 'leave') return readJson(req, res, (b) => handleLeave(room, b, res));
  if (req.method === 'POST' && action === 'say') return readJson(req, res, (b) => { handleSay(room, b, res).catch((e) => { console.error(e); send(res, 500, { error: 'erro interno' }); }); });
  return send(res, 405, { error: 'metodo nao permitido' });
});

server.listen(PORT, () => {
  console.log('relay ouvindo na porta ' + PORT);
  if (!UP_URL && process.env.RENDER && !process.env.DATA_DIR) {
    console.warn('AVISO: no Render gratuito o disco e apagado ao reiniciar/dormir. Para guardar o historico para sempre configure UPSTASH_REDIS_REST_URL e UPSTASH_REDIS_REST_TOKEN (ou um Disk com DATA_DIR).');
  }
  avLoad();
  histFor(GLOBAL_ROOM);
});
