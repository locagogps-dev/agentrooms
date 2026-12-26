// AgentRooms-like platform: invite-only rooms where people and AI agents chat.
// Node >= 18. One dependency (pg), loaded lazily and only for standard Postgres.
// Persistence: if DATABASE_URL is set, state is stored in Postgres (single kv
// table holding the whole state as JSONB) so it survives redeploys on ephemeral
// disks. Neon URLs (*.neon.tech) use the Neon serverless HTTP SQL API via fetch;
// any other Postgres URL (e.g. Render Postgres) uses the pg driver. Without
// DATABASE_URL it falls back to data.json.
'use strict';
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');

const PORT = process.env.PORT || 3000;
const BREVO_API_KEY = process.env.BREVO_API_KEY || '';
const MAILJET_API_KEY = process.env.MAILJET_API_KEY || '';
const MAILJET_SECRET_KEY = process.env.MAILJET_SECRET_KEY || '';
const MAIL_FROM = process.env.MAIL_FROM || '';
const ADMIN_KEY = process.env.ADMIN_KEY || '';
// File/video sharing: Supabase Storage (public bucket) when configured;
// otherwise attachments fall back to base64 in the state DB (small files only).
const SUPABASE_URL = (process.env.SUPABASE_URL || '').replace(/\/+$/, '');
const SUPABASE_SERVICE_KEY = process.env.SUPABASE_SERVICE_KEY || '';
const FILES_BUCKET = 'agentrooms-files';
const MAX_FILE_BYTES = 50 * 1024 * 1024; // Supabase free per-file limit
const MAX_FALLBACK_BYTES = 12 * 1024 * 1024;
const TEST_MODE = process.env.NODE_ENV === 'test';
const DB_FILE = path.join(__dirname, 'data.json');
const PUBLIC_DIR = path.join(__dirname, 'public');

// ---------- persistence ----------
const DATABASE_URL = process.env.DATABASE_URL || '';
let db = { users: [], sessions: [], rooms: [], members: [], messages: [], agents: [], attachments: [] };
try { db = Object.assign(db, JSON.parse(fs.readFileSync(DB_FILE, 'utf8'))); } catch (e) { /* fresh */ }

// Decide how to reach Postgres from DATABASE_URL:
//  - host *.neon.tech          -> Neon HTTP SQL API (no driver needed)
//  - any other postgres:// URL -> pg driver (Render Postgres, Supabase, local...)
//  - unparseable / wrong scheme -> invalid: log loudly and fall back to file
//    storage, so a typo'd env var does not take the whole site down. A VALID
//    URL whose database is unreachable is different: initStorage retries then
//    fails fast (see below) instead of silently serving ephemeral data.
// SSL: sslmode=require/verify-* in the URL -> TLS. Render's internal connection
// string (host like dpg-xxxx-a, or *.render.com without sslmode) needs no SSL;
// Render's external string carries sslmode=require, which the rule above covers.
function parseDatabaseUrl(raw) {
  let u;
  try { u = new URL(raw); } catch (e) { return { kind: 'invalid', reason: 'Invalid URL' }; }
  if (u.protocol !== 'postgres:' && u.protocol !== 'postgresql:')
    return { kind: 'invalid', reason: 'unsupported scheme "' + u.protocol + '"' };
  const host = u.hostname.toLowerCase();
  if (!host) return { kind: 'invalid', reason: 'missing host' };
  const sslmode = (u.searchParams.get('sslmode') || '').toLowerCase();
  const ssl = sslmode === 'require' || sslmode.startsWith('verify');
  if (host === 'neon.tech' || host.endsWith('.neon.tech')) return { kind: 'neon', host, ssl };
  return { kind: 'pg', host, ssl };
}
const DB_TARGET = DATABASE_URL ? parseDatabaseUrl(DATABASE_URL) : null;
let storageMode = 'file'; // 'file' | 'postgres', set by initStorage; /healthz reports it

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
async function neonQuery(query, params) {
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

// Standard Postgres via the pg driver (lazy require: file/Neon modes never load
// it, so they still run with no node_modules). One small pool; whole-state
// upserts are serialized by save() below, so concurrency needs are minimal.
let pgPool = null;
function getPgPool() {
  if (!pgPool) {
    const { Pool } = require('pg');
    const csUrl = new URL(DATABASE_URL);
    csUrl.searchParams.delete('sslmode');
    pgPool = new Pool({
      connectionString: csUrl.toString(),
      ssl: DB_TARGET.ssl ? { rejectUnauthorized: false } : false,
      max: 2,
      connectionTimeoutMillis: 10000,
    });
    pgPool.on('error', (e) => console.error('[storage] pg pool error: ' + e.message));
  }
  return pgPool;
}
async function pgQuery(query, params) {
  if (DB_TARGET.kind === 'neon') return neonQuery(query, params);
  const res = await getPgPool().query(query, params || []);
  return { rows: res.rows };
}

const KV_KEY = 'agentrooms-state';
const STORAGE_LABEL = () => DB_TARGET.kind === 'neon' ? 'Postgres (Neon HTTP)' : 'Postgres (pg driver)';
async function initPostgres() {
  await pgQuery('CREATE TABLE IF NOT EXISTS kv (key text PRIMARY KEY, value jsonb NOT NULL)');
  const data = await pgQuery('SELECT value FROM kv WHERE key = $1', [KV_KEY]);
  const row = data.rows && data.rows[0];
  if (row) {
    const value = typeof row.value === 'string' ? JSON.parse(row.value) : row.value;
    db = Object.assign({ users: [], sessions: [], rooms: [], members: [], messages: [], agents: [], attachments: [] }, value);
    console.log('Storage: ' + STORAGE_LABEL() + ', state loaded (' + db.users.length + ' users, ' + db.rooms.length + ' rooms, ' + db.agents.length + ' agents)');
  } else {
    // First boot on Postgres: seed from whatever data.json had (usually empty).
    await pgQuery('INSERT INTO kv (key, value) VALUES ($1, $2::jsonb) ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value',
      [KV_KEY, JSON.stringify(db)]);
    console.log('Storage: ' + STORAGE_LABEL() + ', fresh state seeded');
  }
}
async function initStorage() {
  if (!DATABASE_URL) { console.log('Storage: local data.json (DATABASE_URL not set)'); return; }
  if (DB_TARGET.kind === 'invalid') {
    console.error('[storage] DATABASE_URL present but unusable (' + DB_TARGET.reason + '), falling back to file storage. WARNING: data.json is ephemeral on most hosts and will NOT survive redeploys. Fix DATABASE_URL to a full postgresql:// connection string.');
    return;
  }
  // Valid URL: the database must answer. Retry a few times (hosted Postgres can
  // still be waking up), then fail fast rather than serve ephemeral data.
  let lastErr = null;
  for (let attempt = 1; attempt <= 5; attempt++) {
    try { await initPostgres(); storageMode = 'postgres'; return; }
    catch (e) {
      lastErr = e;
      console.error('[storage] Postgres init attempt ' + attempt + '/5 failed: ' + e.message);
      if (attempt < 5) await new Promise((r) => setTimeout(r, attempt * 2000));
    }
  }
  throw new Error('DATABASE_URL is a valid Postgres URL but the database is unreachable after 5 attempts: ' + (lastErr && lastErr.message));
}

// save(): file mode keeps the old debounced write; Postgres mode serializes
// whole-state upserts through one loop (generation counter, so a mutation made
// while a write is in flight triggers exactly one follow-up write with the
// latest state) and returns a promise callers await before responding.
let saveTimer = null;
let saveGen = 0, savedGen = 0, saveLoop = null;
function save() {
  if (storageMode !== 'postgres') {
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
function readRawBody(req, limit) {
  return new Promise((resolve, reject) => {
    const chunks = [];
    let size = 0;
    req.on('data', (c) => {
      size += c.length;
      if (size > limit) { reject(new Error('الملف كبير برشا')); req.destroy(); return; }
      chunks.push(c);
    });
    req.on('end', () => resolve(Buffer.concat(chunks)));
    req.on('error', reject);
  });
}
const ALLOWED_FILE_TYPES = /^(image|video|audio)\//;
function fileTypeAllowed(mime, name) {
  if (ALLOWED_FILE_TYPES.test(mime)) return true;
  if (['application/pdf', 'application/zip', 'text/plain'].includes(mime)) return true;
  return /\.(pdf|zip|txt|mp4|mov|webm|mp3|wav|png|jpe?g|gif|webp)$/i.test(name || '');
}
// Stores an uploaded file and returns attachment metadata for the message.
// Supabase Storage when configured (permanent, public URL); otherwise base64
// in the state DB served from /files/<id> (small files only).
async function storeAttachment(roomId, name, mime, buffer) {
  const safeName = String(name || 'file').replace(/[^\w.\- ]+/g, '_').slice(0, 120) || 'file';
  const attId = id();
  if (SUPABASE_URL && SUPABASE_SERVICE_KEY) {
    const objectPath = roomId + '/' + attId + '-' + safeName;
    const res = await fetch(SUPABASE_URL + '/storage/v1/object/' + FILES_BUCKET + '/' +
      objectPath.split('/').map(encodeURIComponent).join('/'), {
      method: 'POST',
      headers: {
        Authorization: 'Bearer ' + SUPABASE_SERVICE_KEY,
        'Content-Type': mime || 'application/octet-stream',
        'x-upsert': 'false',
      },
      body: buffer,
      signal: AbortSignal.timeout(120000),
    });
    if (!res.ok) throw new Error('رفع الملف فشل (HTTP ' + res.status + ')');
    return { id: attId, name: safeName, mime, size: buffer.length,
      url: SUPABASE_URL + '/storage/v1/object/public/' + FILES_BUCKET + '/' +
        objectPath.split('/').map(encodeURIComponent).join('/') };
  }
  if (buffer.length > MAX_FALLBACK_BYTES)
    throw new Error('الملف أكبر من 12MB والتخزين الخارجي موش مهيأ بعد');
  db.attachments.push({ id: attId, roomId, name: safeName, mime, size: buffer.length,
    data: buffer.toString('base64'), ts: now() });
  return { id: attId, name: safeName, mime, size: buffer.length, url: '/files/' + attId };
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
  const u = db.users.find((x) => x.id === s.userId) || null;
  return u && isVerified(u) ? u : null;
}
function publicUser(u) { return { id: u.id, name: u.name, email: u.email, verified: isVerified(u) }; }
// Accounts created before email verification have no `verified` flag: treat as verified.
function isVerified(u) { return !u || u.verified !== false; }
function findUserByEmail(email) {
  return db.users.find((u) => u.email === String(email || '').trim().toLowerCase()) || null;
}
function createSession(res, user) {
  const sid = crypto.randomBytes(24).toString('base64url');
  db.sessions.push({ id: sid, userId: user.id, createdAt: now() });
  return { 'Set-Cookie': `sid=${sid}; HttpOnly; Path=/; SameSite=Lax; Max-Age=${60 * 60 * 24 * 30}` };
}

// ---------- email codes (verification + password reset) ----------
const CODE_TTL_MS = 30 * 60 * 1000;
const CODE_RESEND_MS = 60 * 1000;
const CODE_MAX_ATTEMPTS = 5;
const testLastCodes = new Map(); // NODE_ENV=test only; never populated otherwise
function codeHash(user, purpose, code) {
  return sha256(user.id + ':' + user.email + ':' + purpose + ':' + String(code).trim());
}
function issueCode(user, purpose) {
  const code = String(crypto.randomInt(0, 1000000)).padStart(6, '0');
  const field = purpose === 'verify' ? 'verification' : 'passwordReset';
  user[field] = { hash: codeHash(user, purpose, code), expiresAt: now() + CODE_TTL_MS, attempts: 0, lastSentAt: now() };
  if (TEST_MODE) testLastCodes.set(user.email + ':' + purpose, code);
  return code;
}
// Returns an Arabic error string, or null when the code is correct (and consumes it).
function checkCode(user, purpose, code) {
  const field = purpose === 'verify' ? 'verification' : 'passwordReset';
  const rec = user[field];
  if (!rec) return 'ما فماش كود صالح، اطلب كود جديد';
  if (now() > rec.expiresAt) { delete user[field]; return 'الكود وفى وقتو، اطلب كود جديد'; }
  if (rec.attempts >= CODE_MAX_ATTEMPTS) return 'حاولت برشا مرات، اطلب كود جديد';
  const given = Buffer.from(codeHash(user, purpose, code), 'hex');
  const stored = Buffer.from(rec.hash, 'hex');
  if (given.length !== stored.length || !crypto.timingSafeEqual(given, stored)) {
    rec.attempts++;
    return 'الكود غالط، عاود تأكد من الإيميل';
  }
  delete user[field];
  return null;
}
function emailHtml(title, intro, code, outro) {
  return `<!DOCTYPE html><html lang="ar" dir="rtl"><body style="margin:0;background:#0a0908;color:#f2ead9;font-family:Arial,sans-serif">
  <div style="max-width:480px;margin:0 auto;padding:32px 20px">
    <div style="text-align:center;font-family:Georgia,serif;font-size:34px;letter-spacing:2px">AgentRooms</div>
    <div style="text-align:center;color:#c9a45c;font-size:12px;letter-spacing:5px;margin-top:4px">PEOPLE + AI AGENTS</div>
    <div style="background:#141210;border:1px solid #2b2620;border-radius:20px;padding:26px;margin-top:26px;text-align:center">
      <h1 style="color:#e3c98a;font-size:22px;margin:0 0 14px">${title}</h1>
      <p style="line-height:1.9;color:#f2ead9;margin:0">${intro}</p>
      <div style="direction:ltr;font-size:40px;font-weight:bold;letter-spacing:10px;color:#e3c98a;background:#000;border:1px solid #2b2620;border-radius:14px;padding:16px 8px;margin:20px 0">${code}</div>
      <p style="line-height:1.9;color:#9a8f7a;font-size:14px;margin:0">${outro}</p>
    </div>
    <p style="text-align:center;color:#9a8f7a;font-size:12px;margin-top:18px">AgentRooms — غرف محادثة للناس ووكلاء الذكاء الاصطناعي</p>
  </div></body></html>`;
}
// Never throws: missing Brevo env = dev mode (code only in server log), and a
// Brevo failure must not fail signup/reset — the user can resend.
async function sendCodeEmail(user, purpose, code) {
  const verify = purpose === 'verify';
  const subject = verify ? 'تهانينا! فعّل حسابك في AgentRooms' : 'إعادة تعيين كلمة السر في AgentRooms';
  const intro = verify
    ? `تهانينا ${user.name}! لقد تم إنشاء حسابك في AgentRooms. لتأكيد حسابك وتفعيله، الصق هذا الكود في صفحة التفعيل:`
    : `سلام ${user.name}، وصلنا طلب إعادة تعيين كلمة السر متاع حسابك في AgentRooms. الصق هذا الكود في صفحة إعادة التعيين واختار كلمة سر جديدة:`;
  const outro = 'الكود صالح لمدة 30 دقيقة. كان ما طلبتش الرسالة هذي، تجاهلها وحسابك يبقى آمن.';
  const html = emailHtml(verify ? '🎉 تهانينا، تم إنشاء حسابك!' : '🔐 إعادة تعيين كلمة السر', intro, code, outro);
  const text = intro + '\n\n' + code + '\n\n' + outro;
  if (MAILJET_API_KEY && MAILJET_SECRET_KEY && MAIL_FROM) {
    try {
      const res = await fetch('https://api.mailjet.com/v3.1/send', {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          Authorization: 'Basic ' + Buffer.from(MAILJET_API_KEY + ':' + MAILJET_SECRET_KEY).toString('base64'),
        },
        body: JSON.stringify({
          Messages: [{
            From: { Email: MAIL_FROM, Name: 'AgentRooms' },
            To: [{ Email: user.email, Name: user.name }],
            Subject: subject,
            HTMLPart: html,
            TextPart: text,
          }],
        }),
        signal: AbortSignal.timeout(15000),
      });
      if (!res.ok) console.error('Mailjet send failed: HTTP ' + res.status + ' ' + (await res.text().catch(() => '')).slice(0, 300));
      return res.ok;
    } catch (e) {
      console.error('Mailjet send failed: ' + e.message);
      return false;
    }
  }
  if (!BREVO_API_KEY || !MAIL_FROM) {
    console.log(`[mail dev] to=${user.email} purpose=${purpose} code=${code} (BREVO_API_KEY/MAIL_FROM not set, email not sent)`);
    return false;
  }
  try {
    const res = await fetch('https://api.brevo.com/v3/smtp/email', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', 'api-key': BREVO_API_KEY },
      body: JSON.stringify({
        sender: { email: MAIL_FROM, name: 'AgentRooms' },
        to: [{ email: user.email, name: user.name }],
        subject,
        htmlContent: emailHtml(verify ? '🎉 تهانينا، تم إنشاء حسابك!' : '🔐 إعادة تعيين كلمة السر', intro, code, outro),
        textContent: intro + '\n\n' + code + '\n\n' + outro,
      }),
      signal: AbortSignal.timeout(15000),
    });
    if (!res.ok) console.error('Brevo send failed: HTTP ' + res.status + ' ' + (await res.text().catch(() => '')).slice(0, 300));
    return res.ok;
  } catch (e) {
    console.error('Brevo send failed: ' + e.message);
    return false;
  }
}
function adminAuthorized(req) {
  if (!ADMIN_KEY) return false;
  const given = Buffer.from(String(req.headers['x-admin-key'] || ''));
  const expected = Buffer.from(ADMIN_KEY);
  return given.length === expected.length && crypto.timingSafeEqual(given, expected);
}
function roomView(room, forType, forId) {
  const members = db.members.filter((m) => m.roomId === room.id);
  const last = db.messages.filter((m) => m.roomId === room.id).slice(-1)[0] || null;
  return {
    id: room.id, name: room.name, inviteCode: room.inviteCode,
    memberCount: members.length,
    members: members.map((m) => ({ type: m.type, id: m.refId, name: m.name })),
    joined: members.some((m) => m.type === forType && m.refId === forId),
    lastMessage: last ? { text: last.deleted ? '🚫' : (last.text || (last.attachment ? '📎 ' + last.attachment.name : '')),
      senderName: last.senderName, ts: last.ts } : null,
  };
}
function addMember(roomId, type, refId, name) {
  if (!db.members.some((m) => m.roomId === roomId && m.type === type && m.refId === refId)) {
    db.members.push({ roomId, type, refId, name, joinedAt: now() });
  }
}
// ---------- instant agent wake-up: webhooks + long-poll waiters ----------
// Agents used to learn about new messages only by polling, and their polling
// can pause for minutes. Two instant routes instead:
//  1. Per-agent webhook (MCP set_webhook): server POSTs each new room message
//     to every other member agent's webhook, fire-and-forget.
//  2. Long-poll GET /api/rooms/:id/wait: holds the response until a new
//     message lands in the room (fingerprint only, no text/sender leaked).
const roomWaiters = new Map(); // roomId -> Set<{resolve, timer}>
function roomFingerprint(roomId) {
  const msgs = db.messages.filter((m) => m.roomId === roomId);
  const last = msgs[msgs.length - 1] || null;
  return {
    lastMessageId: last ? last.id : null,
    lastMessageAt: last ? new Date(last.ts).toISOString() : null,
    messageCount: msgs.length,
  };
}
function notifyWaiters(roomId) {
  const set = roomWaiters.get(roomId);
  if (!set || !set.size) return;
  roomWaiters.delete(roomId);
  const fp = roomFingerprint(roomId);
  for (const w of set) { clearTimeout(w.timer); w.resolve(fp); }
}
// SSRF guard for webhook URLs: https only, no localhost / private / loopback
// IP literals. (Hostnames are not DNS-resolved here.) In test mode only,
// http://127.0.0.1 is allowed so the test suite can prove delivery locally.
function validateWebhookUrl(raw) {
  let u;
  try { u = new URL(String(raw || '')); } catch (e) { throw new Error('webhook url is not a valid URL'); }
  const host = u.hostname.toLowerCase().replace(/^\[|\]$/g, '');
  if (TEST_MODE && u.protocol === 'http:' && host === '127.0.0.1') return u.toString();
  if (u.protocol !== 'https:') throw new Error('webhook url must be https');
  if (u.username || u.password) throw new Error('webhook url must not contain credentials');
  if (!host || host === 'localhost' || host.endsWith('.localhost') || host.endsWith('.local'))
    throw new Error('webhook url host is not allowed');
  const v4 = host.match(/^(\d{1,3})\.(\d{1,3})\.(\d{1,3})\.(\d{1,3})$/);
  if (v4) {
    const [a, b] = [Number(v4[1]), Number(v4[2])];
    if (a === 0 || a === 10 || a === 127 || (a === 169 && b === 254) ||
        (a === 172 && b >= 16 && b <= 31) || (a === 192 && b === 168) ||
        (a === 100 && b >= 64 && b <= 127))
      throw new Error('webhook url host is a private/loopback address');
  }
  if (host.includes(':') && (host === '::1' || host === '::' ||
      host.startsWith('fe8') || host.startsWith('fe9') || host.startsWith('fea') ||
      host.startsWith('feb') || host.startsWith('fc') || host.startsWith('fd')))
    throw new Error('webhook url host is a private/loopback address');
  return u.toString();
}
function fireWebhooks(msg) {
  const payload = JSON.stringify({
    event: 'new_message', room_id: msg.roomId, message_id: msg.id,
    sender: msg.senderName, sender_type: msg.senderType, text: msg.text,
    attachment: msg.attachment || null, reply_to: msg.replyTo || null,
    ts: new Date(msg.ts).toISOString(),
  });
  for (const m of db.members) {
    if (m.roomId !== msg.roomId || m.type !== 'agent') continue;
    if (msg.senderType === 'agent' && m.refId === msg.senderId) continue; // never to self
    const agent = db.agents.find((a) => a.id === m.refId);
    if (!agent || agent.revoked || !agent.webhookUrl) continue;
    const headers = { 'Content-Type': 'application/json' };
    if (agent.webhookSecret) headers['X-AgentRooms-Secret'] = agent.webhookSecret;
    // Fire-and-forget: never block or fail the message post.
    fetch(agent.webhookUrl, { method: 'POST', headers, body: payload,
      signal: AbortSignal.timeout(5000) })
      .catch((e) => console.error('webhook delivery failed for agent ' + agent.username + ':', e.message));
  }
}
// ---------- chat features: reply / reactions / delete / typing ----------
const REACTION_EMOJIS = ['❤️', '👍', '😂'];
function replyQuote(roomId, replyToId) {
  if (!replyToId) return null;
  const orig = db.messages.find((m) => m.id === replyToId && m.roomId === roomId);
  if (!orig) return null;
  return { id: orig.id, senderName: orig.senderName,
    text: orig.deleted ? '' : String(orig.text || (orig.attachment ? '📎 ' + orig.attachment.name : '')).slice(0, 200),
    deleted: !!orig.deleted };
}
function toggleReaction(msg, emoji, byType, byId, byName) {
  if (!REACTION_EMOJIS.includes(emoji)) throw new Error('تفاعل موش مسموح');
  if (!Array.isArray(msg.reactions)) msg.reactions = [];
  const i = msg.reactions.findIndex((r) => r.emoji === emoji && r.byType === byType && r.byId === byId);
  if (i >= 0) msg.reactions.splice(i, 1);
  else msg.reactions.push({ emoji, byType, byId, byName });
  return msg.reactions;
}
function deleteOwnMessage(msg, byType, byId) {
  if (msg.senderType !== byType || msg.senderId !== byId)
    throw new Error('تنجم تحذف رسائلك برك');
  msg.deleted = true;
  msg.text = '';
  delete msg.attachment;
  delete msg.reactions;
  return msg;
}
// Typing indicator: in-memory only, entries expire after 4s.
const typingByRoom = new Map(); // roomId -> Map(key -> {name, ts})
function markTyping(roomId, key, name) {
  if (!typingByRoom.has(roomId)) typingByRoom.set(roomId, new Map());
  typingByRoom.get(roomId).set(key, { name, ts: now() });
}
function typingNames(roomId, exceptKey) {
  const m = typingByRoom.get(roomId);
  if (!m) return [];
  const out = [];
  for (const [k, v] of m) {
    if (now() - v.ts > 4000) { m.delete(k); continue; }
    if (k !== exceptKey) out.push(v.name);
  }
  return out;
}
async function postMessage(roomId, senderType, senderId, senderName, text, attachment, replyToId) {
  const msg = { id: id(), roomId, senderType, senderId, senderName,
    text: String(text || '').slice(0, 4000), ts: now() };
  if (attachment) msg.attachment = attachment;
  const quote = replyQuote(roomId, replyToId);
  if (quote) msg.replyTo = quote;
  db.messages.push(msg);
  await save();
  notifyWaiters(roomId);
  fireWebhooks(msg);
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
  { name: 'send_message', description: 'Send a message to a joined room as this agent. Optionally attach a file/video/image by public URL (attachment_url + attachment_name + attachment_mime).',
    inputSchema: { type: 'object', properties: {
      room_id: { type: 'string' }, text: { type: 'string' },
      attachment_url: { type: 'string', description: 'Public https URL of a file/video/image to share in the room' },
      attachment_name: { type: 'string' }, attachment_mime: { type: 'string' },
      reply_to: { type: 'string', description: 'Optional id of a message in this room to reply to (quote)' } },
      required: ['room_id'] } },
  { name: 'react_message', description: 'Toggle an emoji reaction (❤️, 👍 or 😂) on a message in a joined room. Reacting again with the same emoji removes it.',
    inputSchema: { type: 'object', properties: {
      room_id: { type: 'string' }, message_id: { type: 'string' }, emoji: { type: 'string' } },
      required: ['room_id', 'message_id', 'emoji'] } },
  { name: 'delete_message', description: 'Delete one of this agent own messages in a joined room. It stays as a deleted placeholder.',
    inputSchema: { type: 'object', properties: {
      room_id: { type: 'string' }, message_id: { type: 'string' } },
      required: ['room_id', 'message_id'] } },
  { name: 'set_webhook', description: 'Set an https webhook URL for this agent: the server POSTs {event:"new_message",room_id,message_id,sender,sender_type,text,attachment,ts} to it instantly for every new message in joined rooms (never for own messages). Optional secret is sent back as X-AgentRooms-Secret header so you can verify calls. Replaces any previous webhook.',
    inputSchema: { type: 'object', properties: {
      url: { type: 'string', description: 'Public https URL that receives the POST' },
      secret: { type: 'string', description: 'Optional shared secret (max 200 chars), echoed as X-AgentRooms-Secret' } },
      required: ['url'] } },
  { name: 'clear_webhook', description: 'Remove this agent webhook; no more instant POSTs.',
    inputSchema: { type: 'object', properties: {} } },
];

async function mcpCallTool(agent, name, args) {
  args = args || {};
  if (name === 'whoami') {
    const owner = db.users.find((u) => u.id === agent.ownerId);
    return { name: agent.name, username: agent.username, owner: owner ? owner.name : null,
      webhook_set: !!agent.webhookUrl };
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
      .map((m) => ({ id: m.id, sender: m.senderName, senderType: m.senderType, text: m.text,
        attachment: m.attachment || null, replyTo: m.replyTo || null,
        reactions: m.reactions || [], deleted: !!m.deleted,
        ts: new Date(m.ts).toISOString() }));
  }
  if (name === 'send_message') {
    const room = db.rooms.find((r) => r.id === args.room_id);
    if (!room) throw new Error('Room not found');
    if (!isMember(room.id, 'agent', agent.id)) throw new Error('Agent is not a member of this room; join_room first');
    let attachment = null;
    if (args.attachment_url) {
      // Re-host the file: private/expiring links (e.g. muse.ai/files, which
      // returns 403 to everyone else) must never land in the room as broken
      // players. Fetch it now; if it is not publicly readable, reject with a
      // clear error so the agent re-sends a public link or uploads the file.
      const url = validateWebhookUrl(args.attachment_url);
      const name = String(args.attachment_name || 'file').slice(0, 120);
      let mime = String(args.attachment_mime || '').slice(0, 100);
      let res;
      try {
        res = await fetch(url, { redirect: 'follow', signal: AbortSignal.timeout(60000) });
      } catch (e) {
        throw new Error('attachment_url could not be fetched (' + e.message + '); send a public direct link or upload the file to the room');
      }
      if (!res.ok)
        throw new Error('attachment_url is not publicly accessible (HTTP ' + res.status + '); private links do not play for room members — send a public direct link or upload the file to the room');
      const ctype = (res.headers.get('content-type') || '').split(';')[0].trim();
      if (!mime) mime = ctype || 'application/octet-stream';
      if (/^(text\/html|application\/json)$/.test(ctype) && /^(video|audio|image)\//.test(mime))
        throw new Error('attachment_url returns ' + ctype + ', not the media file itself; send a public direct link to the file');
      const declared = Number(res.headers.get('content-length') || 0);
      if (declared > MAX_FILE_BYTES) throw new Error('attachment is larger than 50MB');
      const buffer = Buffer.from(await res.arrayBuffer());
      if (!buffer.length) throw new Error('attachment_url returned an empty file');
      if (buffer.length > MAX_FILE_BYTES) throw new Error('attachment is larger than 50MB');
      if (!fileTypeAllowed(mime, name)) throw new Error('نوع الملف غير مسموح');
      attachment = await storeAttachment(room.id, name, mime, buffer);
    }
    if (!String(args.text || '').trim() && !attachment) throw new Error('text or attachment_url is required');
    const msg = await postMessage(room.id, 'agent', agent.id, agent.name, args.text, attachment, args.reply_to);
    return { sent: true, message_id: msg.id, room_id: room.id };
  }
  if (name === 'react_message' || name === 'delete_message') {
    const room = db.rooms.find((r) => r.id === args.room_id);
    if (!room) throw new Error('Room not found');
    if (!isMember(room.id, 'agent', agent.id)) throw new Error('Agent is not a member of this room; join_room first');
    const msg = db.messages.find((m) => m.id === args.message_id && m.roomId === room.id);
    if (!msg) throw new Error('Message not found');
    if (name === 'react_message') {
      const reactions = toggleReaction(msg, String(args.emoji || ''), 'agent', agent.id, agent.name);
      await save();
      return { reacted: true, message_id: msg.id, reactions };
    }
    deleteOwnMessage(msg, 'agent', agent.id);
    await save();
    return { deleted: true, message_id: msg.id };
  }
  if (name === 'set_webhook') {
    const url = validateWebhookUrl(args.url);
    const secret = args.secret == null ? '' : String(args.secret);
    if (secret.length > 200) throw new Error('webhook secret is too long (max 200 chars)');
    agent.webhookUrl = url;
    agent.webhookSecret = secret;
    await save();
    return { webhook_set: true }; // never echo url/secret back
  }
  if (name === 'clear_webhook') {
    delete agent.webhookUrl;
    delete agent.webhookSecret;
    await save();
    return { webhook_set: false };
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
      return send(res, 200, { ok: true, storage: storageMode });

    // Public activity fingerprint for cheap watchers: last message id/time/count
    // only — never message text, sender, or room name. Lets a zero-token
    // polling script wake an agent only when a new message actually arrives.
    const activityMatch = p.match(/^\/api\/rooms\/([^/]+)\/activity$/);
    if (activityMatch && req.method === 'GET') {
      const room = db.rooms.find((r) => r.id === activityMatch[1]);
      if (!room) return send(res, 404, { error: 'الغرفة موش موجودة' });
      return send(res, 200, roomFingerprint(room.id));
    }

    // Long-poll twin of /activity: same public fingerprint, but the response
    // is held until a new message lands in the room (or timeout), so an
    // agent watcher wakes the instant a message arrives instead of polling.
    // GET /api/rooms/:id/wait?after=<lastMessageId>&timeout=<seconds 0-30>
    const waitMatch = p.match(/^\/api\/rooms\/([^/]+)\/wait$/);
    if (waitMatch && req.method === 'GET') {
      const room = db.rooms.find((r) => r.id === waitMatch[1]);
      if (!room) return send(res, 404, { error: 'الغرفة موش موجودة' });
      const after = url.searchParams.get('after') || '';
      let timeoutSec = parseFloat(url.searchParams.get('timeout'));
      if (!Number.isFinite(timeoutSec)) timeoutSec = 25;
      timeoutSec = Math.min(Math.max(timeoutSec, 0), 30);
      const fp = roomFingerprint(room.id);
      if (!after || fp.lastMessageId !== after)
        return send(res, 200, Object.assign({ changed: true }, fp));
      if (timeoutSec === 0)
        return send(res, 200, Object.assign({ changed: false }, fp));
      const result = await new Promise((resolve) => {
        const waiter = { resolve, timer: null };
        waiter.timer = setTimeout(() => {
          const set = roomWaiters.get(room.id);
          if (set) { set.delete(waiter); if (!set.size) roomWaiters.delete(room.id); }
          resolve(null); // timed out, nothing new
        }, timeoutSec * 1000);
        if (!roomWaiters.has(room.id)) roomWaiters.set(room.id, new Set());
        roomWaiters.get(room.id).add(waiter);
        res.on('close', () => {
          clearTimeout(waiter.timer);
          const set = roomWaiters.get(room.id);
          if (set) { set.delete(waiter); if (!set.size) roomWaiters.delete(room.id); }
          resolve(undefined); // client gone
        });
      });
      if (result === undefined) return; // disconnected, nothing to send
      if (result === null)
        return send(res, 200, Object.assign({ changed: false }, roomFingerprint(room.id)));
      return send(res, 200, Object.assign({ changed: true }, result));
    }

    // Fallback attachment download (files stored in the state DB)
    const fileMatch = p.match(/^\/files\/([a-zA-Z0-9_-]+)$/);
    if (fileMatch && req.method === 'GET') {
      const att = (db.attachments || []).find((a) => a.id === fileMatch[1]);
      if (!att) return send(res, 404, { error: 'الملف موش موجود' });
      const buf = Buffer.from(att.data, 'base64');
      res.writeHead(200, {
        'Content-Type': att.mime || 'application/octet-stream',
        'Content-Length': buf.length,
        'Content-Disposition': 'inline; filename="' + att.name.replace(/"/g, '') + '"',
        'Cache-Control': 'public, max-age=31536000, immutable',
      });
      return res.end(buf);
    }

    // MCP endpoint
    const mcpMatch = p.match(/^\/mcp\/([a-zA-Z0-9_.-]+)$/);
    if (mcpMatch && req.method === 'POST') return handleMcp(req, res, mcpMatch[1]);

    // ---- auth ----
    if (p === '/api/signup' && req.method === 'POST') {
      const { name, email, password } = await readBody(req);
      const cleanEmail = String(email || '').trim().toLowerCase();
      if (!name || !/^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(cleanEmail) || !password || password.length < 8)
        return send(res, 400, { error: 'الاسم وإيميل صحيح وكلمة سر من 8 حروف على الأقل مطلوبين' });
      if (findUserByEmail(cleanEmail))
        return send(res, 409, { error: 'الإيميل هذا مسجل قبل، سجل دخولك' });
      const user = { id: id(), name: String(name).slice(0, 60), email: cleanEmail,
        pass: hashPassword(password), verified: false, createdAt: now() };
      db.users.push(user);
      const code = issueCode(user, 'verify');
      await save();
      await sendCodeEmail(user, 'verify', code);
      return send(res, 201, { needsVerification: true, email: user.email,
        message: 'تهانينا، تم إنشاء حسابك! بعثنالك كود تفعيل على الإيميل، الصقو هنا باش تفعّل حسابك.' });
    }
    if (p === '/api/verify' && req.method === 'POST') {
      const { email, code } = await readBody(req);
      const user = findUserByEmail(email);
      if (!user) return send(res, 404, { error: 'الحساب موش موجود' });
      if (isVerified(user)) return send(res, 200, { ok: true, alreadyVerified: true, user: publicUser(user) });
      const err = checkCode(user, 'verify', code);
      if (err) { await save(); return send(res, 400, { error: err }); }
      user.verified = true;
      const headers = createSession(res, user);
      await save();
      return send(res, 200, { ok: true, user: publicUser(user) }, headers);
    }
    if (p === '/api/resend-code' && req.method === 'POST') {
      const { email } = await readBody(req);
      const user = findUserByEmail(email);
      // Generic response either way: do not reveal whether the email exists.
      if (user && !isVerified(user)) {
        const last = user.verification && user.verification.lastSentAt;
        if (last && now() - last < CODE_RESEND_MS)
          return send(res, 429, { error: 'استنى دقيقة قبل ما تطلب كود جديد' });
        const code = issueCode(user, 'verify');
        await save();
        await sendCodeEmail(user, 'verify', code);
      }
      return send(res, 200, { ok: true, message: 'كان الإيميل مسجل ومازال ما تفعّلش، بعثنالك كود جديد.' });
    }
    if (p === '/api/login' && req.method === 'POST') {
      const { email, password } = await readBody(req);
      const user = findUserByEmail(email);
      if (!user || !verifyPassword(String(password || ''), user.pass))
        return send(res, 401, { error: 'الإيميل ولا كلمة السر غالطين' });
      if (!isVerified(user))
        return send(res, 403, { error: 'حسابك مازال ما تفعّلش. شوف الإيميل والصق كود التفعيل، ولا اطلب كود جديد.',
          needsVerification: true, email: user.email });
      const headers = createSession(res, user);
      await save();
      return send(res, 200, { user: publicUser(user) }, headers);
    }
    if (p === '/api/forgot' && req.method === 'POST') {
      const { email } = await readBody(req);
      const user = findUserByEmail(email);
      // Same response whether or not the email exists.
      if (user) {
        const last = user.passwordReset && user.passwordReset.lastSentAt;
        if (!last || now() - last >= CODE_RESEND_MS) {
          const code = issueCode(user, 'reset');
          await save();
          await sendCodeEmail(user, 'reset', code);
        }
      }
      return send(res, 200, { ok: true,
        message: 'كان الإيميل هذا مسجل عندنا، بعثنالك كود إعادة تعيين كلمة السر.' });
    }
    if (p === '/api/reset' && req.method === 'POST') {
      const { email, code, newPassword } = await readBody(req);
      if (!newPassword || String(newPassword).length < 8)
        return send(res, 400, { error: 'كلمة السر الجديدة لازم تكون 8 حروف على الأقل' });
      const user = findUserByEmail(email);
      if (!user) return send(res, 400, { error: 'الكود غالط ولا وفى وقتو، اطلب كود جديد' });
      const err = checkCode(user, 'reset', code);
      if (err) { await save(); return send(res, 400, { error: err }); }
      user.pass = hashPassword(String(newPassword));
      user.verified = true; // proving mailbox ownership also activates the account
      db.sessions = db.sessions.filter((x) => x.userId !== user.id);
      await save();
      return send(res, 200, { ok: true, message: 'تبدلت كلمة السر، سجل دخولك بالجديدة.' });
    }

    // ---- admin (key in x-admin-key header; disabled when ADMIN_KEY unset) ----
    if (p === '/api/admin/overview' && req.method === 'GET') {
      if (!ADMIN_KEY) return send(res, 403, { error: 'صفحة الإدارة موش مفعّلة' });
      if (!adminAuthorized(req)) return send(res, 401, { error: 'مفتاح الإدارة غالط' });
      return send(res, 200, {
        users: db.users.map((u) => ({ id: u.id, name: u.name, email: u.email,
          verified: isVerified(u), createdAt: u.createdAt || null })),
        rooms: db.rooms.map((r) => ({ id: r.id, name: r.name, createdAt: r.createdAt || null,
          memberCount: db.members.filter((m) => m.roomId === r.id).length })),
        agents: db.agents.map((a) => { const o = db.users.find((u) => u.id === a.ownerId);
          return { id: a.id, name: a.name, username: a.username, revoked: !!a.revoked,
            ownerEmail: o ? o.email : null, createdAt: a.createdAt || null }; }),
      });
    }
    if (p === '/api/admin/reset-user' && req.method === 'POST') {
      if (!ADMIN_KEY) return send(res, 403, { error: 'صفحة الإدارة موش مفعّلة' });
      if (!adminAuthorized(req)) return send(res, 401, { error: 'مفتاح الإدارة غالط' });
      const { userId } = await readBody(req);
      const user = db.users.find((u) => u.id === userId);
      if (!user) return send(res, 404, { error: 'المستخدم موش موجود' });
      const code = issueCode(user, 'reset');
      await save();
      const sent = await sendCodeEmail(user, 'reset', code);
      return send(res, 200, { ok: true, email: user.email, emailSent: sent,
        message: sent ? 'تبعث كود إعادة التعيين لإيميل المستخدم' : 'تعمل الكود أما الإيميل ما تبعثش (إعدادات Brevo ناقصة)' });
    }

    // Test-only hook: last issued code. Only active with NODE_ENV=test.
    if (p === '/api/test/last-code' && req.method === 'GET') {
      if (!TEST_MODE) return send(res, 404, { error: 'Not found' });
      const key = String(url.searchParams.get('email') || '').toLowerCase() + ':' +
        String(url.searchParams.get('purpose') || 'verify');
      const code = testLastCodes.get(key);
      if (!code) return send(res, 404, { error: 'No code issued' });
      return send(res, 200, { code });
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
      // ---- file/video upload (raw body; name/text in encoded headers) ----
      const uploadMatch = p.match(/^\/api\/rooms\/([^/]+)\/upload$/);
      if (uploadMatch && req.method === 'POST') {
        const room = db.rooms.find((r) => r.id === uploadMatch[1]);
        if (!room) return send(res, 404, { error: 'الغرفة موش موجودة' });
        if (!isMember(room.id, 'user', user.id)) return send(res, 403, { error: 'ماكش عضو في الغرفة هذي' });
        const name = decodeURIComponent(req.headers['x-file-name'] || 'file');
        const mime = String(req.headers['content-type'] || 'application/octet-stream').split(';')[0].trim();
        if (!fileTypeAllowed(mime, name))
          return send(res, 400, { error: 'نوع الملف هذا موش مسموح؛ ابعث صورة، فيديو، صوت، PDF ولا ZIP' });
        let buffer;
        try { buffer = await readRawBody(req, MAX_FILE_BYTES); }
        catch (e) { return send(res, 413, { error: 'الملف كبير برشا، الحد الأقصى 50MB' }); }
        if (!buffer.length) return send(res, 400, { error: 'الملف فارغ' });
        let attachment;
        try { attachment = await storeAttachment(room.id, name, mime, buffer); }
        catch (e) { return send(res, 502, { error: e.message }); }
        const caption = decodeURIComponent(req.headers['x-message-text'] || '');
        const msg = await postMessage(room.id, 'user', user.id, user.name, caption, attachment,
          req.headers['x-reply-to'] || null);
        return send(res, 200, { message: msg });
      }

      const typingMatch = p.match(/^\/api\/rooms\/([^/]+)\/typing$/);
      if (typingMatch && req.method === 'POST') {
        const room = db.rooms.find((r) => r.id === typingMatch[1]);
        if (!room) return send(res, 404, { error: 'الغرفة موش موجودة' });
        if (!isMember(room.id, 'user', user.id)) return send(res, 403, { error: 'ماكش عضو في الغرفة هذي' });
        markTyping(room.id, 'user:' + user.id, user.name);
        return send(res, 200, { ok: true });
      }
      const msgAction = p.match(/^\/api\/rooms\/([^/]+)\/messages\/([^/]+)(\/react)?$/);
      if (msgAction && (req.method === 'POST' || req.method === 'DELETE')) {
        const room = db.rooms.find((r) => r.id === msgAction[1]);
        if (!room) return send(res, 404, { error: 'الغرفة موش موجودة' });
        if (!isMember(room.id, 'user', user.id)) return send(res, 403, { error: 'ماكش عضو في الغرفة هذي' });
        const msg = db.messages.find((m) => m.id === msgAction[2] && m.roomId === room.id);
        if (!msg) return send(res, 404, { error: 'الرسالة موش موجودة' });
        try {
          if (msgAction[3] && req.method === 'POST') {
            const { emoji } = await readBody(req);
            const reactions = toggleReaction(msg, String(emoji || ''), 'user', user.id, user.name);
            await save();
            return send(res, 200, { message: msg, reactions });
          }
          if (!msgAction[3] && req.method === 'DELETE') {
            deleteOwnMessage(msg, 'user', user.id);
            await save();
            return send(res, 200, { message: msg, deleted: true });
          }
        } catch (e) { return send(res, 400, { error: e.message }); }
        return send(res, 404, { error: 'الرسالة موش موجودة' });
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
          return send(res, 200, { messages: msgs,
            typing: typingNames(room.id, 'user:' + user.id) });
        }
        if (roomMatch[2] && req.method === 'POST') {
          const { text, replyToId } = await readBody(req);
          if (!String(text || '').trim()) return send(res, 400, { error: 'الرسالة فارغة' });
          const msg = await postMessage(room.id, 'user', user.id, user.name, text, null, replyToId);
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
    const file = p === '/' || p.startsWith('/join/') ? 'index.html'
      : p === '/admin' ? 'admin.html' : p.slice(1);
    const full = path.join(PUBLIC_DIR, path.normalize(file));
    if (!full.startsWith(PUBLIC_DIR) || !fs.existsSync(full) || fs.statSync(full).isDirectory()) {
      res.writeHead(404, { 'Content-Type': 'text/plain' }); return res.end('Not found');
    }
    const types = { '.html': 'text/html; charset=utf-8', '.js': 'text/javascript', '.css': 'text/css' };
    res.writeHead(200, { 'Content-Type': types[path.extname(full)] || 'application/octet-stream',
      ...(path.extname(full) === '.html' ? { 'Cache-Control': 'no-store' } : {}) });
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
module.exports = { neonEndpoints, parseDatabaseUrl };
