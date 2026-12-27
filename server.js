'use strict';
// Relay em memoria: guarda o ultimo estado de cada cliente por sala e devolve o estado dos outros.
// Nada vai para disco. Reiniciar o processo apaga todas as salas.
const http = require('http');
const fs = require('fs');
const path = require('path');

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
const MAX_TEXT = 180;                                          // caracteres por mensagem
const MIN_GAP_MS = 700;                                        // intervalo minimo entre mensagens da mesma pessoa
const DATA_DIR = process.env.DATA_DIR || path.join(__dirname, 'data');
const UP_URL = process.env.UPSTASH_REDIS_REST_URL || '';
const UP_TOKEN = process.env.UPSTASH_REDIS_REST_TOKEN || '';

const ROOM_RE = /^[A-Za-z0-9_-]{6,32}$/;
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

function readJson(req, res, cb) {
  let size = 0;
  const chunks = [];
  let aborted = false;
  req.on('data', (c) => {
    if (aborted) return;
    size += c.length;
    if (size > MAX_BODY) {
      aborted = true;
      send(res, 413, { error: 'payload grande demais (limite ' + MAX_BODY + ' bytes)' });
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

function handlePull(room, url, res) {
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
  if (gRaw !== null && room === GLOBAL_ROOM && chatReady) resp.g = buildG(gRaw);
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


// ====================== HISTORICO DO CHAT GLOBAL ======================
// Cada mensagem recebe um numero (s) que so cresce. O cliente pede "tudo depois de s".
// Formato gravado: {u: userId, n: nome, t: segundos, x: texto}. O numero s e a posicao na lista.
function makeMemoryStore() {
  let count = 0;
  return {
    kind: 'memoria (some ao reiniciar)',
    async init() { return { tail: [], total: 0 }; },
    async append() { count += 1; return count; },
  };
}

function makeFileStore() {
  const file = path.join(DATA_DIR, 'chat-global.jsonl');
  let count = 0;
  let chain = Promise.resolve();
  return {
    kind: 'arquivo ' + file,
    async init() {
      fs.mkdirSync(DATA_DIR, { recursive: true });
      const tail = [];
      if (fs.existsSync(file)) {
        const lines = fs.readFileSync(file, 'utf8').split('\n').filter(Boolean);
        count = lines.length;
        for (let i = Math.max(0, lines.length - MEM_MAX); i < lines.length; i++) {
          try { tail.push(Object.assign({ s: i + 1 }, JSON.parse(lines[i]))); } catch (e) { /* linha ruim: ignora */ }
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

function makeUpstashStore() {
  const key = process.env.UPSTASH_KEY || 'hatsu:chat:global';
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
    async init() {
      const total = Number(await cmd(['LLEN', key])) || 0;
      const from = Math.max(0, total - MEM_MAX);
      const items = total > 0 ? await cmd(['LRANGE', key, String(from), '-1']) : [];
      const tail = [];
      items.forEach((raw, i) => {
        try { tail.push(Object.assign({ s: from + i + 1 }, JSON.parse(raw))); } catch (e) { /* ignora */ }
      });
      return { tail, total };
    },
    async append(m) { return Number(await cmd(['RPUSH', key, JSON.stringify(m)])); },
  };
}

const store = (UP_URL && UP_TOKEN) ? makeUpstashStore() : makeFileStore();
let chatReady = false;
let lastSeq = 0;
let hist = [];                 // ordenado por s
const lastSay = new Map();     // userId -> ultimo envio (ms)

async function chatInit() {
  for (;;) {
    try {
      const r = await store.init();
      hist = r.tail;
      lastSeq = Math.max(r.total, hist.length ? hist[hist.length - 1].s : 0);
      chatReady = true;
      console.log('historico do chat pronto: ' + lastSeq + ' mensagens, guardado em ' + store.kind);
      return;
    } catch (e) {
      console.error('falha ao carregar historico (' + e.message + '), tentando de novo em 5s');
      await new Promise((ok) => setTimeout(ok, 5000));
    }
  }
}

function cleanText(v, max) {
  if (typeof v !== 'string') return '';
  const t = v.replace(/[\u0000-\u001f\u007f]/g, ' ').trim();
  return Array.from(t).slice(0, max).join('').trim();
}

function buildG(afterRaw) {
  let after = Number(afterRaw);
  if (!Number.isFinite(after)) after = -1;
  let reset = false;
  if (after > lastSeq) { reset = true; after = -1; } // o historico do servidor foi apagado/recomecou
  let msgs;
  if (after < 0) {
    msgs = hist.slice(-JOIN_HISTORY);
  } else {
    let i = hist.length;
    while (i > 0 && hist[i - 1].s > after) i--;
    msgs = hist.slice(i, i + PAGE_MAX);
  }
  const last = msgs.length ? msgs[msgs.length - 1].s : (after >= 0 ? after : lastSeq);
  const out = { msgs: msgs.map((m) => ({ s: m.s, u: m.u, n: m.n, t: m.t, x: m.x })), last };
  if (reset) out.reset = true;
  return out;
}

async function handleSay(room, body, res) {
  if (room !== GLOBAL_ROOM) return send(res, 404, { error: 'sala sem historico' });
  if (!chatReady) return send(res, 503, { error: 'historico carregando, tente de novo' });
  if (typeof body.userId !== 'number' || !Number.isFinite(body.userId)) return send(res, 400, { error: 'userId invalido' });
  const text = cleanText(body.text, MAX_TEXT);
  if (!text) return send(res, 400, { error: 'mensagem vazia' });
  const name = cleanText(body.n, 40) || cleanText(body.name, 40) || '?';
  const now = Date.now();
  const prev = lastSay.get(body.userId) || 0;
  if (now - prev < MIN_GAP_MS) return send(res, 429, { error: 'devagar' });
  lastSay.set(body.userId, now);
  const m = { u: body.userId, n: name, t: Math.floor(now / 1000), x: text };
  let s;
  try {
    s = await store.append(m);
  } catch (e) {
    console.error('erro ao gravar mensagem:', e.message);
    return send(res, 502, { error: 'falha ao gravar a mensagem' });
  }
  hist.push(Object.assign({ s }, m));
  if (hist.length > 1 && hist[hist.length - 2].s > s) hist.sort((a, b) => a.s - b.s);
  while (hist.length > MEM_MAX) hist.shift();
  if (s > lastSeq) lastSeq = s;
  return send(res, 200, { ok: true, s, t: m.t });
}

const server = http.createServer((req, res) => {
  let url;
  try {
    url = new URL(req.url, 'http://localhost');
  } catch (e) {
    return send(res, 400, { error: 'url invalida' });
  }
  if (req.method === 'GET' && url.pathname === '/health') return send(res, 200, { ok: true, chat: chatReady, msgs: lastSeq });
  if (limited(req)) return send(res, 429, { error: 'muitas requisicoes' });

  const m = url.pathname.match(/^\/r\/([^/]+)(?:\/(push|leave|say))?$/);
  if (!m || !ROOM_RE.test(m[1])) return send(res, 404, { error: 'rota invalida' });
  const room = m[1];
  const action = m[2];

  if (req.method === 'GET' && !action) return handlePull(room, url, res);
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
  chatInit();
});
