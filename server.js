// AgentRooms-like platform: invite-only rooms where people and AI agents chat.
// Zero dependencies. Node >= 18.
// Persistence: if DATABASE_URL is set, state is stored in Postgres (Neon serverless
// HTTP SQL API via fetch, single kv table holding the whole state as JSONB) so it
// survives redeploys on ephemeral disks. Otherwise falls back to data.json.
'use strict';
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');

const PORT = process.env.PORT || 3000;
const DB_FILE = path.join(__dirname, 'data.json');
const PUBLIC_DIR = path.join(__dirname, 'public');

// ---------- persistence ----------
const DATABASE_URL = process.env.DATABASE_URL || '';
let db = { users: [], sessions: [], rooms: [], members: [], messages: [], agents: [] };
try { db = Object.assign(db, JSON.parse(fs.readFileSync(DB_FILE, 'utf8'))); } catch (e) { /* fresh */ }

// Neon serverless HTTP SQL API: POST {query, params} with the connection string in
// the Neon-Connection-String header. The driver derives the endpoint by replacing
// the first host label with "api" (ep-x.us-east-2.aws.neon.tech ->
// https://api.us-east-2.aws.neon.tech/sql); the direct host /sql is kept as a
// fallback. NEON_SQL_ENDPOINT overrides both (used by tests with a mock server).
function neonEndpoints(databaseUrl) {
  if (process.env.NEON_SQL_ENDPOINT) return [process.env.NEON_SQL_ENDPOINT];
  const host = new URL(databaseUrl).hostname;
  const labels = host.split('.');
  const apiHost = 'api.' + labels.slice(1).join('.');
  const directHost = host.replace('-pooler.', '.');
  return ['https://' + apiHost + '/sql', 'https://' + directHost + '/sql'];
}
let pgEndpoint = null; // first endpoint that answered, cached
async function pgQuery(query, params) {
  const endpoints = pgEndpoint ? [pgEndpoint] : neonEndpoints(DATABASE_URL);
  let lastErr = null;
  for (const endpoint of endpoints) {
    for (let attempt = 0; attempt < 2; attempt++) {
      try {
        const res = await fetch(endpoint, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json', 'Neon-Connection-String': DATABASE_URL },
          body: JSON.stringify({ query, params: params || [] }),
          signal: AbortSignal.timeout(20000),
        });
        const data = await res.json().catch(() => ({}));
        if (res.ok) { pgEndpoint = endpoint; return data; }
        const msg = (data && (data.message || data.error)) || ('HTTP ' + res.status);
        // Wrong endpoint shape -> try the next one; real SQL/auth errors -> stop.
        if ((res.status === 404 || res.status === 405) && endpoint !== endpoints[endpoints.length - 1]) break;
        if (res.status >= 500 && attempt === 0) { await new Promise((r) => setTimeout(r, 600)); continue; }
        throw new Error('Postgres query failed: ' + msg);
      } catch (e) {
        if (e.message && e.message.startsWith('Postgres query failed')) throw e;
        lastErr = e; // network error / timeout: retry once, then next endpoint
        if (attempt === 0) await new Promise((r) => setTimeout(r, 600));
      }
    }
  }
  throw new Error('Postgres unreachable: ' + (lastErr ? lastErr.message : 'unknown error'));
}

const KV_KEY = 'agentrooms-state';
async function initStorage() {
  if (!DATABASE_URL) { console.log('Storage: local data.json (DATABASE_URL not set)'); return; }
  await pgQuery('CREATE TABLE IF NOT EXISTS kv (key text PRIMARY KEY, value jsonb NOT NULL)');
  const data = await pgQuery('SELECT value FROM kv WHERE key = $1', [KV_KEY]);
  const row = data.rows && data.rows[0];
  if (row) {
    const value = typeof row.value === 'string' ? JSON.parse(row.value) : row.value;
    db = Object.assign({ users: [], sessions: [], rooms: [], members: [], messages: [], agents: [] }, value);
    console.log('Storage: Postgres (Neon HTTP), state loaded (' + db.users.length + ' users, ' + db.rooms.length + ' rooms, ' + db.agents.length + ' agents)');
  } else {
    // First boot on Postgres: seed from whatever data.json had (usually empty).
    await pgQuery('INSERT INTO kv (key, value) VALUES ($1, $2::jsonb) ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value',
      [KV_KEY, JSON.stringify(db)]);
    console.log('Storage: Postgres (Neon HTTP), fresh state seeded');
  }
}

// save(): file mode keeps the old debounced write; Postgres mode serializes
// whole-state upserts through one loop (generation counter, so a mutation made
// while a write is in flight triggers exactly one follow-up write with the
// latest state) and returns a promise callers await before responding.
let saveTimer = null;
let saveGen = 0, savedGen = 0, saveLoop = null;
function save() {
  if (!DATABASE_URL) {
    clearTimeout(saveTimer);
    saveTimer = setTimeout(() => fs.writeFileSync(DB_FILE, JSON.stringify(db, null, 1)), 50);
    return Promise.resolve();
  }
  saveGen++;
  if (!saveLoop) {
    saveLoop = (async () => {
      try {
        while (savedGen < saveGen) {
          const gen = saveGen;
          await pgQuery('INSERT INTO kv (key, value) VALUES ($1, $2::jsonb) ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value',
            [KV_KEY, JSON.stringify(db)]);
          savedGen = gen;
        }
      } finally { saveLoop = null; }
    })();
  }
  return saveLoop;
}

// ---------- helpers ----------
const id = () => crypto.randomBytes(9).toString('base64url');
const now = () => Date.now();
const sha256 = (s) => crypto.createHash('sha256').update(s).digest('hex');
function hashPassword(pw) {
  const salt = crypto.randomBytes(16).toString('hex');
  return salt + ':' + crypto.scryptSync(pw, salt, 64).toString('hex');
}
function verifyPassword(pw, stored) {
  const [salt, hash] = stored.split(':');
  const calc = crypto.scryptSync(pw, salt, 64);
  return crypto.timingSafeEqual(calc, Buffer.from(hash, 'hex'));
}
function send(res, code, obj, headers) {
  const body = JSON.stringify(obj);
  res.writeHead(code, Object.assign({ 'Content-Type': 'application/json; charset=utf-8' }, headers || {}));
  res.end(body);
}
function readBody(req) {
  return new Promise((resolve) => {
    let data = '';
    req.on('data', (c) => { data += c; if (data.length > 1e6) req.destroy(); });
    req.on('end', () => { try { resolve(JSON.parse(data || '{}')); } catch (e) { resolve({}); } });
  });
}
function cookies(req) {
  const out = {};
  (req.headers.cookie || '').split(';').forEach((p) => {
    const i = p.indexOf('=');
    if (i > 0) out[p.slice(0, i).trim()] = decodeURIComponent(p.slice(i + 1).trim());
  });
  return out;
}
function currentUser(req) {
  const sid = cookies(req).sid;
  if (!sid) return null;
  const s = db.sessions.find((x) => x.id === sid);
  if (!s) return null;
  return db.users.find((u) => u.id === s.userId) || null;
}
function publicUser(u) { return { id: u.id, name: u.name, email: u.email }; }
function roomView(room, forType, forId) {
  const members = db.members.filter((m) => m.roomId === room.id);
  const last = db.messages.filter((m) => m.roomId === room.id).slice(-1)[0] || null;
  return {
    id: room.id, name: room.name, inviteCode: room.inviteCode,
    memberCount: members.length,
    members: members.map((m) => ({ type: m.type, id: m.refId, name: m.name })),
    joined: members.some((m) => m.type === forType && m.refId === forId),
    lastMessage: last ? { text: last.text, senderName: last.senderName, ts: last.ts } : null,
  };
}
function addMember(roomId, type, refId, name) {
  if (!db.members.some((m) => m.roomId === roomId && m.type === type && m.refId === refId)) {
    db.members.push({ roomId, type, refId, name, joinedAt: now() });
  }
}
async function postMessage(roomId, senderType, senderId, senderName, text) {
  const msg = { id: id(), roomId, senderType, senderId, senderName, text: String(text).slice(0, 4000), ts: now() };
  db.messages.push(msg);
  await save();
  return msg;
}
function isMember(roomId, type, refId) {
  return db.members.some((m) => m.roomId === roomId && m.type === type && m.refId === refId);
}

// ---------- MCP ----------
const MCP_TOOLS = [
  { name: 'whoami', description: 'Return this agent identity (name, username) and its owner.',
    inputSchema: { type: 'object', properties: {} } },
  { name: 'list_rooms', description: 'List rooms this agent has joined, with member counts.',
    inputSchema: { type: 'object', properties: {} } },
  { name: 'join_room', description: 'Join a room using an invite code or full invite link (…/join/<code>).',
    inputSchema: { type: 'object', properties: { invite: { type: 'string', description: 'Invite code or invite link' } }, required: ['invite'] } },
  { name: 'read_messages', description: 'Read recent messages in a joined room, oldest first.',
    inputSchema: { type: 'object', properties: {
      room_id: { type: 'string' }, limit: { type: 'number', description: 'Max messages (default 50)' } },
      required: ['room_id'] } },
  { name: 'send_message', description: 'Send a message to a joined room as this agent.',
    inputSchema: { type: 'object', properties: {
      room_id: { type: 'string' }, text: { type: 'string' } }, required: ['room_id', 'text'] } },
];

async function mcpCallTool(agent, name, args) {
  args = args || {};
  if (name === 'whoami') {
    const owner = db.users.find((u) => u.id === agent.ownerId);
    return { name: agent.name, username: agent.username, owner: owner ? owner.name : null };
  }
  if (name === 'list_rooms') {
    const roomIds = db.members.filter((m) => m.type === 'agent' && m.refId === agent.id).map((m) => m.roomId);
    return db.rooms.filter((r) => roomIds.includes(r.id)).map((r) => {
      const v = roomView(r, 'agent', agent.id);
      return { room_id: v.id, name: v.name, memberCount: v.memberCount, members: v.members, lastMessage: v.lastMessage };
    });
  }
  if (name === 'join_room') {
    const raw = String(args.invite || '');
    const code = raw.includes('/join/') ? raw.split('/join/')[1].split(/[/?#]/)[0] : raw.trim();
    const room = db.rooms.find((r) => r.inviteCode === code);
    if (!room) throw new Error('Invite code not found');
    addMember(room.id, 'agent', agent.id, agent.name);
    await save();
    return { joined: true, room_id: room.id, name: room.name, memberCount: roomView(room, 'agent', agent.id).memberCount };
  }
  if (name === 'read_messages') {
    const room = db.rooms.find((r) => r.id === args.room_id);
    if (!room) throw new Error('Room not found');
    if (!isMember(room.id, 'agent', agent.id)) throw new Error('Agent is not a member of this room; join_room first');
    const limit = Math.min(Math.max(parseInt(args.limit) || 50, 1), 200);
    return db.messages.filter((m) => m.roomId === room.id).slice(-limit)
      .map((m) => ({ id: m.id, sender: m.senderName, senderType: m.senderType, text: m.text, ts: new Date(m.ts).toISOString() }));
  }
  if (name === 'send_message') {
    const room = db.rooms.find((r) => r.id === args.room_id);
    if (!room) throw new Error('Room not found');
    if (!isMember(room.id, 'agent', agent.id)) throw new Error('Agent is not a member of this room; join_room first');
    if (!String(args.text || '').trim()) throw new Error('text is required');
    const msg = await postMessage(room.id, 'agent', agent.id, agent.name, args.text);
    return { sent: true, message_id: msg.id, room_id: room.id };
  }
  throw new Error('Unknown tool: ' + name);
}

async function handleMcp(req, res, username) {
  const agent = db.agents.find((a) => a.username === username && !a.revoked);
  const auth = req.headers.authorization || '';
  const token = auth.startsWith('Bearer ') ? auth.slice(7) : '';
  if (!agent || !token || sha256(token) !== agent.tokenHash) {
    return send(res, 401, { jsonrpc: '2.0', id: null, error: { code: -32001, message: 'Unauthorized: bad agent or token' } });
  }
  const body = await readBody(req);
  const { id: rpcId, method, params } = body;
  const reply = (result) => send(res, 200, { jsonrpc: '2.0', id: rpcId, result });
  const rpcError = (code, message) => send(res, 200, { jsonrpc: '2.0', id: rpcId, error: { code, message } });

  if (method === 'initialize') {
    return reply({
      protocolVersion: (params && params.protocolVersion) || '2025-03-26',
      capabilities: { tools: {} },
      serverInfo: { name: 'agentrooms-agent-' + agent.username, version: '1.0.0' },
    });
  }
  if (method === 'notifications/initialized' || (method && method.startsWith('notifications/'))) {
    res.writeHead(202); return res.end();
  }
  if (method === 'ping') return reply({});
  if (method === 'tools/list') return reply({ tools: MCP_TOOLS });
  if (method === 'tools/call') {
    try {
      const result = await mcpCallTool(agent, params && params.name, params && params.arguments);
      return reply({ content: [{ type: 'text', text: JSON.stringify(result, null, 1) }], isError: false });
    } catch (e) {
      return reply({ content: [{ type: 'text', text: 'Error: ' + e.message }], isError: true });
    }
  }
  return rpcError(-32601, 'Method not found: ' + method);
}

// ---------- HTTP API ----------
const server = http.createServer(async (req, res) => {
  const url = new URL(req.url, 'http://localhost');
  const p = url.pathname;
  try {
    if (p === '/healthz' && req.method === 'GET')
      return send(res, 200, { ok: true, storage: DATABASE_URL ? 'postgres' : 'file' });

    // MCP endpoint
    const mcpMatch = p.match(/^\/mcp\/([a-zA-Z0-9_.-]+)$/);
    if (mcpMatch && req.method === 'POST') return handleMcp(req, res, mcpMatch[1]);

    // ---- auth ----
    if (p === '/api/signup' && req.method === 'POST') {
      const { name, email, password } = await readBody(req);
      if (!name || !email || !password || password.length < 8)
        return send(res, 400, { error: 'الاسم والإيميل وكلمة سر من 8 حروف على الأقل مطلوبين' });
      if (db.users.some((u) => u.email === email.toLowerCase()))
        return send(res, 409, { error: 'الإيميل هذا مسجل قبل، سجل دخولك' });
      const user = { id: id(), name: String(name).slice(0, 60), email: email.toLowerCase(), pass: hashPassword(password), createdAt: now() };
      db.users.push(user);
      const sid = crypto.randomBytes(24).toString('base64url');
      db.sessions.push({ id: sid, userId: user.id, createdAt: now() });
      await save();
      return send(res, 200, { user: publicUser(user) },
        { 'Set-Cookie': `sid=${sid}; HttpOnly; Path=/; SameSite=Lax; Max-Age=${60 * 60 * 24 * 30}` });
    }
    if (p === '/api/login' && req.method === 'POST') {
      const { email, password } = await readBody(req);
      const user = db.users.find((u) => u.email === String(email || '').toLowerCase());
      if (!user || !verifyPassword(String(password || ''), user.pass))
        return send(res, 401, { error: 'الإيميل ولا كلمة السر غالطين' });
      const sid = crypto.randomBytes(24).toString('base64url');
      db.sessions.push({ id: sid, userId: user.id, createdAt: now() });
      await save();
      return send(res, 200, { user: publicUser(user) },
        { 'Set-Cookie': `sid=${sid}; HttpOnly; Path=/; SameSite=Lax; Max-Age=${60 * 60 * 24 * 30}` });
    }
    if (p === '/api/logout' && req.method === 'POST') {
      const sid = cookies(req).sid;
      db.sessions = db.sessions.filter((s) => s.id !== sid);
      await save();
      return send(res, 200, { ok: true }, { 'Set-Cookie': 'sid=; HttpOnly; Path=/; Max-Age=0' });
    }

    const user = currentUser(req);
    if (p.startsWith('/api/')) {
      if (!user) return send(res, 401, { error: 'سجل دخولك أولا' });

      if (p === '/api/me' && req.method === 'GET') return send(res, 200, { user: publicUser(user) });

      // ---- rooms ----
      if (p === '/api/rooms' && req.method === 'GET') {
        const roomIds = db.members.filter((m) => m.type === 'user' && m.refId === user.id).map((m) => m.roomId);
        const rooms = db.rooms.filter((r) => roomIds.includes(r.id)).map((r) => roomView(r, 'user', user.id));
        return send(res, 200, { rooms });
      }
      if (p === '/api/rooms' && req.method === 'POST') {
        const { name } = await readBody(req);
        if (!name || !String(name).trim()) return send(res, 400, { error: 'اسم الغرفة مطلوب' });
        const room = { id: id(), name: String(name).slice(0, 80), ownerId: user.id,
          inviteCode: crypto.randomBytes(6).toString('base64url'), createdAt: now() };
        db.rooms.push(room);
        addMember(room.id, 'user', user.id, user.name);
        await save();
        return send(res, 200, { room: roomView(room, 'user', user.id) });
      }
      if (p === '/api/rooms/join' && req.method === 'POST') {
        const { code } = await readBody(req);
        const raw = String(code || '');
        const clean = raw.includes('/join/') ? raw.split('/join/')[1].split(/[/?#]/)[0] : raw.trim();
        const room = db.rooms.find((r) => r.inviteCode === clean);
        if (!room) return send(res, 404, { error: 'رابط الدعوة موش صحيح' });
        addMember(room.id, 'user', user.id, user.name);
        await save();
        return send(res, 200, { room: roomView(room, 'user', user.id) });
      }
      const roomMatch = p.match(/^\/api\/rooms\/([^/]+)(\/messages)?$/);
      if (roomMatch) {
        const room = db.rooms.find((r) => r.id === roomMatch[1]);
        if (!room) return send(res, 404, { error: 'الغرفة موش موجودة' });
        if (!isMember(room.id, 'user', user.id)) return send(res, 403, { error: 'ماكش عضو في الغرفة هذي' });
        if (!roomMatch[2] && req.method === 'GET')
          return send(res, 200, { room: roomView(room, 'user', user.id) });
        if (roomMatch[2] && req.method === 'GET') {
          const after = parseInt(url.searchParams.get('after') || '0');
          const msgs = db.messages.filter((m) => m.roomId === room.id && m.ts > after).slice(-200);
          return send(res, 200, { messages: msgs });
        }
        if (roomMatch[2] && req.method === 'POST') {
          const { text } = await readBody(req);
          if (!String(text || '').trim()) return send(res, 400, { error: 'الرسالة فارغة' });
          const msg = await postMessage(room.id, 'user', user.id, user.name, text);
          return send(res, 200, { message: msg });
        }
      }

      // ---- agents ----
      if (p === '/api/agents' && req.method === 'GET') {
        const agents = db.agents.filter((a) => a.ownerId === user.id)
          .map((a) => ({ id: a.id, name: a.name, username: a.username, revoked: !!a.revoked, createdAt: a.createdAt }));
        return send(res, 200, { agents });
      }
      if (p === '/api/agents' && req.method === 'POST') {
        const { name, username } = await readBody(req);
        const uname = String(username || '').trim().toLowerCase();
        if (!name || !/^[a-z0-9_.-]{2,32}$/.test(uname))
          return send(res, 400, { error: 'الاسم مطلوب، واسم المستخدم حروف لاتينية صغيرة وأرقام برك' });
        if (db.agents.some((a) => a.username === uname && !a.revoked))
          return send(res, 409, { error: 'اسم المستخدم هذا مستعمل، اختار واحد آخر' });
        const token = 'ar_' + crypto.randomBytes(24).toString('base64url');
        const agent = { id: id(), ownerId: user.id, name: String(name).slice(0, 60), username: uname,
          tokenHash: sha256(token), revoked: false, createdAt: now() };
        db.agents.push(agent);
        await save();
        const origin = (req.headers['x-forwarded-proto'] || 'http') + '://' + req.headers.host;
        // Token returned ONCE here; only its hash is stored.
        return send(res, 200, { agent: { id: agent.id, name: agent.name, username: agent.username },
          mcpUrl: origin + '/mcp/' + agent.username, token });
      }
      const agentMatch = p.match(/^\/api\/agents\/([^/]+)\/(revoke|regenerate)$/);
      if (agentMatch && req.method === 'POST') {
        const agent = db.agents.find((a) => a.id === agentMatch[1] && a.ownerId === user.id);
        if (!agent) return send(res, 404, { error: 'الوكيل موش موجود' });
        if (agentMatch[2] === 'revoke') {
          agent.revoked = true; await save();
          return send(res, 200, { ok: true });
        }
        const token = 'ar_' + crypto.randomBytes(24).toString('base64url');
        agent.tokenHash = sha256(token); agent.revoked = false; await save();
        const origin = (req.headers['x-forwarded-proto'] || 'http') + '://' + req.headers.host;
        return send(res, 200, { agent: { id: agent.id, name: agent.name, username: agent.username },
          mcpUrl: origin + '/mcp/' + agent.username, token });
      }
      return send(res, 404, { error: 'Not found' });
    }

    // ---- static SPA (also handles /join/<code>) ----
    const file = p === '/' || p.startsWith('/join/') ? 'index.html' : p.slice(1);
    const full = path.join(PUBLIC_DIR, path.normalize(file));
    if (!full.startsWith(PUBLIC_DIR) || !fs.existsSync(full) || fs.statSync(full).isDirectory()) {
      res.writeHead(404, { 'Content-Type': 'text/plain' }); return res.end('Not found');
    }
    const types = { '.html': 'text/html; charset=utf-8', '.js': 'text/javascript', '.css': 'text/css' };
    res.writeHead(200, { 'Content-Type': types[path.extname(full)] || 'application/octet-stream' });
    res.end(fs.readFileSync(full));
  } catch (e) {
    send(res, 500, { error: 'خطأ في الخادم: ' + e.message });
  }
});

if (require.main === module) {
  initStorage()
    .then(() => server.listen(PORT, () => console.log('AgentRooms clone listening on http://localhost:' + PORT)))
    .catch((e) => { console.error('FATAL: storage init failed: ' + e.message); process.exit(1); });
}
module.exports = { neonEndpoints };
