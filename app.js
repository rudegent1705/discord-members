// app.js — Selfbot Nexus — PostgreSQL + web panel + auto-join + guild-join DM + new-member DM
import 'dotenv/config';
import express from 'express';
import cookieSession from 'cookie-session';
import { createServer } from 'http';
import { Server } from 'socket.io';
import QRCode from 'qrcode';
import pg from 'pg';
import { randomUUID, timingSafeEqual } from 'crypto';

const { Pool } = pg;

// ---------- config ----------
const PANEL_PASSWORD = process.env.PANEL_PASSWORD?.trim();
const PANEL_USER = process.env.PANEL_USER?.trim() || '';
const DATABASE_URL = process.env.DATABASE_URL?.trim();
if (!PANEL_PASSWORD) { console.error('❌ PANEL_PASSWORD missing'); process.exit(1); }
if (!DATABASE_URL) { console.error('❌ DATABASE_URL missing'); process.exit(1); }

const PORT = parseInt(process.env.PORT || process.env.WEB_PORT || '3000', 10);
const IS_HTTPS = process.env.RENDER === 'true' || process.env.NODE_ENV === 'production';
const SELF_URL = process.env.SELF_URL || 'https://discord-members.onrender.com';

// ---------- logger ----------
const ts = () => new Date().toISOString();
const log = {
  info: (m) => console.log(`[${ts()}] [INFO] ${m}`),
  warn: (m) => console.warn(`[${ts()}] [WARN] ${m}`),
  error: (m) => console.error(`[${ts()}] [ERR ] ${m}`),
};
function safeEqual(a, b) {
  const ba = Buffer.from(String(a ?? ''));
  const bb = Buffer.from(String(b ?? ''));
  return ba.length === bb.length && timingSafeEqual(ba, bb);
}

// ---------- postgres ----------
const pool = new Pool({
  connectionString: DATABASE_URL,
  ssl: /render\.com/i.test(DATABASE_URL) ? { rejectUnauthorized: false } : false,
});

let store = { accounts: [], joins: [], autoJoinInvites: [] };

async function initDb() {
  await pool.query(`
    CREATE TABLE IF NOT EXISTS accounts (
      id TEXT PRIMARY KEY,
      label TEXT,
      method TEXT,
      enabled BOOLEAN DEFAULT true,
      notify_target_id TEXT DEFAULT '',
      notify_type TEXT DEFAULT 'auto',
      notify_on_guild_join BOOLEAN DEFAULT true,
      monitored_guild_ids JSONB DEFAULT '[]',
      from_env BOOLEAN DEFAULT false,
      token TEXT,
      email TEXT,
      password TEXT,
      totp_secret TEXT,
      passkey_credential_id TEXT,
      passkey_private_key TEXT,
      passkey_user_handle TEXT,
      created_at BIGINT
    );
  `);
  // migration for older tables
  await pool.query(`ALTER TABLE accounts ADD COLUMN IF NOT EXISTS notify_on_guild_join BOOLEAN DEFAULT true;`);
  await pool.query(`
    CREATE TABLE IF NOT EXISTS joins (
      id SERIAL PRIMARY KEY,
      account_id TEXT REFERENCES accounts(id) ON DELETE CASCADE,
      account_label TEXT,
      guild_id TEXT,
      guild_name TEXT,
      user_id TEXT,
      user_tag TEXT,
      joined_at BIGINT,
      source TEXT,
      notified BOOLEAN DEFAULT false
    );
  `);
  await pool.query(`CREATE INDEX IF NOT EXISTS idx_joins_joined_at ON joins(joined_at DESC);`);
  await pool.query(`
    CREATE TABLE IF NOT EXISTS settings (
      key TEXT PRIMARY KEY,
      value JSONB
    );
  `);
  log.info('✅ PostgreSQL tables ready');
}

async function loadStore() {
  const accRes = await pool.query('SELECT * FROM accounts ORDER BY created_at');
  const joinRes = await pool.query('SELECT * FROM joins ORDER BY joined_at DESC LIMIT 5000');
  const setRes = await pool.query(`SELECT value FROM settings WHERE key = 'autoJoinInvites'`);
  store.accounts = accRes.rows.map(rowToAccount);
  store.joins = joinRes.rows.map(rowToJoin);
  store.autoJoinInvites = Array.isArray(setRes.rows[0]?.value) ? setRes.rows[0].value : [];
  log.info(`Loaded ${store.accounts.length} accounts, ${store.joins.length} joins, ${store.autoJoinInvites.length} auto-join invites`);
}

function rowToAccount(r) {
  return {
    _id: r.id, label: r.label, method: r.method, enabled: r.enabled,
    notifyTargetId: r.notify_target_id || '',
    notifyType: r.notify_type || 'auto',
    notifyOnGuildJoin: r.notify_on_guild_join !== false,
    monitoredGuildIds: Array.isArray(r.monitored_guild_ids) ? r.monitored_guild_ids : [],
    fromEnv: r.from_env || false,
    token: r.token, email: r.email, password: r.password, totpSecret: r.totp_secret,
    passkeyCredentialId: r.passkey_credential_id,
    passkeyPrivateKey: r.passkey_private_key,
    passkeyUserHandle: r.passkey_user_handle,
    createdAt: Number(r.created_at),
  };
}

function rowToJoin(r) {
  return {
    id: r.id, accountId: r.account_id, accountLabel: r.account_label || '',
    guild_id: r.guild_id, guild_name: r.guild_name,
    user_id: r.user_id, user_tag: r.user_tag,
    joined_at: Number(r.joined_at), source: r.source, notified: r.notified,
  };
}

async function insertAccount(account) {
  await pool.query(`
    INSERT INTO accounts (id, label, method, enabled, notify_target_id, notify_type,
      notify_on_guild_join, monitored_guild_ids, from_env, token, email, password, totp_secret,
      passkey_credential_id, passkey_private_key, passkey_user_handle, created_at)
    VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17)
  `, [
    account._id, account.label, account.method, account.enabled,
    account.notifyTargetId, account.notifyType, account.notifyOnGuildJoin !== false,
    JSON.stringify(account.monitoredGuildIds || []), account.fromEnv || false,
    account.token, account.email, account.password, account.totpSecret,
    account.passkeyCredentialId, account.passkeyPrivateKey, account.passkeyUserHandle,
    account.createdAt || Date.now(),
  ]);
}

async function updateAccount(account) {
  await pool.query(`
    UPDATE accounts SET label=$2, method=$3, enabled=$4, notify_target_id=$5, notify_type=$6,
      notify_on_guild_join=$7, monitored_guild_ids=$8, token=$9, email=$10, password=$11, totp_secret=$12
    WHERE id=$1
  `, [
    account._id, account.label, account.method, account.enabled,
    account.notifyTargetId, account.notifyType, account.notifyOnGuildJoin !== false,
    JSON.stringify(account.monitoredGuildIds || []),
    account.token, account.email, account.password, account.totpSecret,
  ]);
}

async function deleteAccountRow(id) {
  await pool.query('DELETE FROM accounts WHERE id=$1', [id]);
}

async function insertJoin(row) {
  const res = await pool.query(`
    INSERT INTO joins (account_id, account_label, guild_id, guild_name, user_id, user_tag, joined_at, source, notified)
    VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9) RETURNING id
  `, [row.accountId, row.accountLabel, row.guild_id, row.guild_name, row.user_id, row.user_tag, row.joined_at, row.source, row.notified]);
  return res.rows[0].id;
}

async function markNotified(joinId) {
  await pool.query('UPDATE joins SET notified=true WHERE id=$1', [joinId]);
}

async function clearJoins() {
  await pool.query('DELETE FROM joins');
  store.joins = [];
}

async function saveAutoJoinInvites(list) {
  await pool.query(`
    INSERT INTO settings (key, value) VALUES ('autoJoinInvites', $1)
    ON CONFLICT (key) DO UPDATE SET value = $1
  `, [JSON.stringify(list)]);
  store.autoJoinInvites = list;
}

// ---------- discord library ----------
let lib, ClientClass;
try {
  lib = await import('@shyzg/discord.js-selfbot');
  ClientClass = lib.Client ?? lib.default?.Client ?? lib.default;
  if (typeof ClientClass !== 'function') throw new Error('Client class not resolved');
} catch (e) {
  log.error(`Cannot load @shyzg/discord.js-selfbot: ${e.message}`);
  process.exit(1);
}
const clients = new Map();

// ---------- notifications ----------
async function sendNotification(account, client, guild, user, joinedAt, isTest = false) {
  const target = account.notifyTargetId?.trim();
  if (!target) throw new Error('no destination configured');
  if (!client.user) throw new Error('account is still connecting — wait for "ready" status');

  const content =
    `${isTest ? '🧪 **TEST** ' : ''}🆕 **New member** in **${guild.name}**\n` +
    `👤 **${user.tag}** (\`${user.id}\`)\n📅 ${new Date(joinedAt).toISOString()}\n` +
    `🔑 Account: \`${account.label}\``;

  const type = (account.notifyType || 'auto').toLowerCase();

  if (type === 'webhook' || /^https?:\/\//i.test(target)) {
    const res = await fetch(target, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ content, username: 'Join Notifier' }),
    });
    if (!res.ok) throw new Error(`webhook HTTP ${res.status}`);
    return;
  }

  log.info(`[notify] account=${account.label} ready=${!!client.user} target=${target} guilds=${client.guilds.cache.size}`);

  if (type === 'channel' || type === 'auto') {
    let ch = client.channels.cache.get(target);
    if (!ch && client.channels.fetch) {
      try { ch = await client.channels.fetch(target, { force: true }); }
      catch (err) { log.warn(`[notify] channels.fetch(${target}) failed: ${err.message}`); }
    }
    if (!ch) {
      for (const g of client.guilds.cache.values()) {
        const fromGuild = g.channels?.cache?.get(target);
        if (fromGuild) { ch = fromGuild; break; }
        if (g.channels?.fetch) {
          try {
            const fetched = await g.channels.fetch(target);
            if (fetched) { ch = fetched; break; }
          } catch {}
        }
      }
    }
    if (ch?.send) { await ch.send(content); return; }
  }

  if (type === 'user' || type === 'auto') {
    if (client.users.fetch) {
      try {
        const u = await client.users.fetch(target);
        if (u) { await u.send(content); return; }
      } catch (err) {
        log.warn(`[notify] users.fetch(${target}) failed: ${err.message}`);
      }
    }
  }

  throw new Error(
    `could not resolve destination (type=${type}, target=${target}) — ` +
    `verify the ID belongs to a guild this account is in and that the account is "ready"`
  );
}

async function sendGuildJoinNotification(account, client, guild) {
  const target = account.notifyTargetId?.trim();
  if (!target) return;
  if (!client.user) return;

  const content =
    `✅ **Selfbot joined a new server**\n` +
    `🏠 **${guild.name}** (\`${guild.id}\`)\n` +
    `👥 Members: ${guild.memberCount}\n` +
    `🔔 New member joins in this server will now be monitored\n` +
    `🔑 Account: \`${account.label}\``;

  const type = (account.notifyType || 'auto').toLowerCase();
  try {
    if (type === 'webhook' || /^https?:\/\//i.test(target)) {
      await fetch(target, {
        method: 'POST', headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ content, username: 'Join Notifier' }),
      });
      return;
    }
    if (type === 'channel' || type === 'auto') {
      const ch = client.channels.cache.get(target)
        || (client.channels.fetch ? await client.channels.fetch(target, { force: true }).catch(() => null) : null);
      if (ch?.send) { await ch.send(content); return; }
    }
    if (type === 'user' || type === 'auto') {
      const u = client.users.fetch ? await client.users.fetch(target).catch(() => null) : null;
      if (u) { await u.send(content); return; }
    }
  } catch (e) {
    log.warn(`[${account.label}] guild-join notify failed: ${e.message}`);
  }
}

// ---------- client factory ----------
function createClient(account) {
  const client = new ClientClass({ checkUpdate: false });
  const accountId = account._id;
  const dedupe = new Map();
  const isDup = (gid, uid) => {
    const key = `${gid}:${uid}`;
    const now = Date.now();
    for (const [k, t] of dedupe) if (now - t > 30_000) dedupe.delete(k);
    if (dedupe.has(key)) return true;
    dedupe.set(key, now); return false;
  };
  const getAccount = () => store.accounts.find((a) => a._id === accountId);

  async function recordJoin(guild, user, source) {
    const acc = getAccount();
    if (!acc || !acc.enabled) return;
    if (!guild || !user) return;
    if (client.user && user.id === client.user.id) return;
    if (isDup(guild.id, user.id)) return;
    if (acc.monitoredGuildIds?.length && !acc.monitoredGuildIds.includes(guild.id)) return;

    const row = {
      id: null, accountId, accountLabel: acc.label,
      guild_id: guild.id, guild_name: guild.name,
      user_id: user.id, user_tag: user.tag,
      joined_at: Date.now(), source, notified: false,
    };
    try { row.id = await insertJoin(row); }
    catch (e) { log.error(`join DB insert failed: ${e.message}`); }
    store.joins.unshift(row);
    if (store.joins.length > 5000) store.joins = store.joins.slice(0, 5000);
    log.info(`[${acc.label}] JOIN ${user.tag} (${user.id}) -> ${guild.name} [${source}]`);
    io.emit('newJoin', row);
    if (acc.notifyTargetId) {
      try {
        await sendNotification(acc, client, guild, user, row.joined_at);
        row.notified = true;
        if (row.id) await markNotified(row.id).catch(() => {});
      } catch (e) { log.warn(`[${acc.label}] notify failed: ${e.message}`); }
    }
  }

  // Type 7 system message — the only reliable join signal for user accounts
  client.on('messageCreate', (msg) => {
    if (!msg.guild) return;
    const t = msg.type;
    if (!(t === 7 || t === 'GUILD_MEMBER_JOIN' || t === 'USER_JOIN')) return;
    const user = msg.mentions?.users?.first() || msg.author;
    if (!user || user.bot) return;
    recordJoin(msg.guild, user, 'type7').catch(() => {});
  });

  client.on('raw', (pkt) => {
    if (pkt.t !== 'GUILD_MEMBER_ADD') return;
    const guild = client.guilds.cache.get(pkt.d.guild_id);
    const cached = guild?.members?.cache?.get(pkt.d.user?.id);
    if (guild && cached?.user) recordJoin(guild, cached.user, 'raw').catch(() => {});
  });

  const emitGuilds = () => io.emit('accountGuilds', {
    accountId,
    guilds: [...client.guilds.cache.values()].map((g) => ({ id: g.id, name: g.name, memberCount: g.memberCount })),
  });

  client.on('ready', async () => {
    log.info(`[${account.label}] logged in as ${client.user.tag}`);
    io.emit('accountStatus', { id: accountId, status: 'ready', tag: client.user.tag, guildCount: client.guilds.cache.size });

    // subscribe to all guilds (needed for >250 members)
    try {
      if (typeof client.guilds.subscribe === 'function') await client.guilds.subscribe(client.guilds.cache);
    } catch (e) { log.warn(`[${account.label}] subscribe failed: ${e.message}`); }
    for (const g of client.guilds.cache.values()) {
      try { if (typeof g.subscribe === 'function') await g.subscribe(); } catch {}
    }

    emitGuilds();
    try { client.user.setStatus('online'); } catch {}

    // auto-join invites (global list)
    for (const rawCode of store.autoJoinInvites) {
      const code = extractInviteCode(rawCode);
      if (!code) continue;
      try {
        if (typeof client.acceptInvite === 'function') {
          await client.acceptInvite(code, { bypassOnboarding: true, bypassVerify: true });
        } else if (typeof client.fetchInvite === 'function') {
          const inv = await client.fetchInvite(code);
          await inv.acceptInvite(true);
        } else {
          log.warn(`[${account.label}] library has no acceptInvite method`);
          break;
        }
        log.info(`[${account.label}] auto-joined invite ${code}`);
      } catch (e) {
        log.warn(`[${account.label}] auto-join ${code} failed: ${e.message}`);
      }
    }
  });

  // guildCreate: notify owner + subscribe + monitor
  client.on('guildCreate', async (g) => {
    log.info(`[${account.label}] joined guild: ${g.name} (${g.id})`);
    try { if (typeof g.subscribe === 'function') await g.subscribe(); } catch {}
    emitGuilds();

    const acc = getAccount();
    if (acc && acc.notifyOnGuildJoin !== false) {
      await sendGuildJoinNotification(acc, client, g).catch(() => {});
    }
  });

  client.on('error', (e) => {
    log.error(`[${account.label}] client error: ${e.message}`);
    io.emit('accountStatus', { id: accountId, status: 'error', error: e.message });
  });
  client.on('warn', (m) => log.warn(`[${account.label}] ${m}`));
  return client;
}

// ---------- login dispatcher ----------
async function loginAccount(account) {
  const client = createClient(account);
  clients.set(account._id, client);
  const method = account.method;
  try {
    if (method === 'token') {
      if (!account.token) throw new Error('no token stored');
      await client.login(account.token);
      return client;
    }
    if (method === 'password') {
      if (!account.email || !account.password) throw new Error('missing email/password');
      if (typeof client.normalLogin !== 'function') throw new Error('normalLogin unavailable');
      const opts = {}; if (account.totpSecret) opts.totpSecret = account.totpSecret;
      await client.normalLogin(account.email, account.password, opts);
      return client;
    }
    if (method === 'qr') {
      if (typeof client.QRLogin !== 'function') throw new Error('QRLogin unavailable');
      await client.QRLogin({
        onQRCode: async (url) => {
          try {
            const dataUrl = await QRCode.toDataURL(url, { width: 320 });
            io.emit('qrReady', { accountId: account._id, dataUrl });
          } catch (e) { log.error(`QR render failed: ${e.message}`); }
        },
        onUserData: (user) => io.emit('qrScanned', { accountId: account._id, username: user.username }),
      });
      if (client.token && !account.token) {
        account.token = client.token; account.method = 'token';
        await updateAccount(account);
      }
      return client;
    }
    if (method === 'passkey') {
      if (!account.passkeyCredentialId || !account.passkeyPrivateKey || !account.passkeyUserHandle) throw new Error('missing passkey fields');
      if (typeof client.passkeyLogin !== 'function') throw new Error('passkeyLogin unavailable');
      await client.passkeyLogin({
        credentialId: account.passkeyCredentialId,
        privateKey: account.passkeyPrivateKey,
        userHandle: account.passkeyUserHandle,
      });
      return client;
    }
    throw new Error(`unknown login method: ${method}`);
  } catch (e) {
    log.error(`[${account.label}] login failed: ${e.message}`);
    io.emit('accountStatus', { id: account._id, status: 'error', error: e.message });
    clients.delete(account._id);
    throw e;
  }
}

// ---------- express ----------
const app = express();
app.set('trust proxy', 1);
app.use(express.json({ limit: '1mb' }));

const sessionMw = cookieSession({
  name: 'nexus', keys: [PANEL_PASSWORD],
  maxAge: 7 * 24 * 60 * 60 * 1000,
  sameSite: 'lax', secure: IS_HTTPS, httpOnly: true,
});
app.use(sessionMw);

app.get('/healthz', (_req, res) => res.json({ ok: true, ts: Date.now() }));

app.get('/login', (_req, res) => {
  res.type('html').send(`<!DOCTYPE html><html><head><meta charset="utf-8"><title>Nexus Login</title>
<style>body{background:radial-gradient(1200px 600px at 10% -10%,#0a1a3a,#05070d);color:#c9e6ff;font-family:ui-monospace,monospace;display:flex;align-items:center;justify-content:center;height:100vh;margin:0}
form{background:rgba(10,20,40,.85);backdrop-filter:blur(12px);padding:2rem;border-radius:16px;border:1px solid #0ff3;box-shadow:0 0 40px #0ff3;width:340px}
h3{margin:0 0 1.2rem;background:linear-gradient(90deg,#0ff,#8ef,#08f);-webkit-background-clip:text;background-clip:text;color:transparent;letter-spacing:.08em;font-size:1.2rem}
input{display:block;margin:.6rem 0;padding:.75rem;width:100%;box-sizing:border-box;background:#081020;color:#c9e6ff;border:1px solid #0ff4;border-radius:9px;font:inherit;outline:none}
input:focus{border-color:#0ff;box-shadow:0 0 12px #0ff4}
button{padding:.75rem 1.2rem;width:100%;background:linear-gradient(90deg,#0ff,#08f);border:0;border-radius:9px;color:#000;font-weight:700;cursor:pointer;margin-top:.5rem;font:inherit}
.err{color:#f36;font-size:.85rem;margin-top:.6rem;min-height:1.2em}
</style></head><body><form id="f"><h3>⚡ NEXUS LOGIN</h3>
<input name="user" placeholder="username (leave blank if not set)">
<input name="pass" type="password" placeholder="password" required autofocus>
<button>Enter</button><div class="err" id="e"></div></form>
<script>
document.getElementById('f').onsubmit = async (ev) => {
  ev.preventDefault();
  try {
    const r = await fetch('/api/login', { method: 'POST', headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ user: ev.target.user.value, password: ev.target.pass.value }) });
    if (r.ok) location.href = '/'; else document.getElementById('e').textContent = 'Wrong password';
  } catch (err) { document.getElementById('e').textContent = 'Network error'; }
};
</script></body></html>`);
});

app.post('/api/login', (req, res) => {
  const { user = '', password = '' } = req.body || {};
  if (PANEL_USER && !safeEqual(user, PANEL_USER)) return res.status(401).json({ error: 'unauthorized' });
  if (!safeEqual(password, PANEL_PASSWORD)) return res.status(401).json({ error: 'unauthorized' });
  req.session.authed = true;
  res.json({ ok: true });
});

app.use((req, res, next) => {
  if (req.session?.authed) return next();
  if (req.path.startsWith('/api/')) return res.status(401).json({ error: 'unauthorized' });
  res.redirect('/login');
});

// ---------- dashboard HTML ----------
const DASHBOARD_HTML = `<!DOCTYPE html>
<html><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Selfbot Nexus</title>
<style>
:root{--bg:#05070d;--panel:rgba(10,20,40,.75);--border:#0ff3;--text:#c9e6ff;--muted:#6b8bb0;--accent:#0ff;--ok:#0f8;--err:#f36;--warn:#fa0}
*{box-sizing:border-box}
body{font-family:ui-monospace,'Fira Code',monospace;background:radial-gradient(1200px 600px at 10% -10%,#0a1a3a,var(--bg));color:var(--text);margin:0 auto;padding:1.5rem;max-width:1400px;min-height:100vh}
h1{font-size:1.6rem;margin:0 0 1.2rem;background:linear-gradient(90deg,#0ff,#8ef,#08f);-webkit-background-clip:text;background-clip:text;color:transparent;letter-spacing:.08em}
h2{color:var(--accent);margin:0 0 .8rem;font-size:1.05rem;letter-spacing:.06em}
h3{margin:.9rem 0 .4rem;font-size:.95rem;color:var(--accent)}
section{background:var(--panel);backdrop-filter:blur(12px);border:1px solid var(--border);border-radius:16px;padding:1.2rem;margin-bottom:1.2rem;box-shadow:0 0 30px #0ff1,inset 0 0 40px #0ff08;animation:fadeUp .5s ease both}
@keyframes fadeUp{from{opacity:0;transform:translateY(14px)}to{opacity:1;transform:none}}
@keyframes pulse{0%,100%{box-shadow:0 0 0 0 #0ff4}50%{box-shadow:0 0 0 6px #0ff0}}
@keyframes shimmer{0%{background-position:-200% 0}100%{background-position:200% 0}}
table{width:100%;border-collapse:collapse;margin-top:.5rem}
th,td{text-align:left;padding:.55rem .6rem;border-bottom:1px solid #0ff2;font-size:.85rem;vertical-align:top}
th{color:var(--muted);font-weight:600;background:#0ff0a;letter-spacing:.04em}
tr:hover{background:#0ff0f}
.badge{padding:.15rem .45rem;border-radius:5px;font-size:.7rem;font-weight:700;display:inline-block}
.b-ok{background:#0f83;color:var(--ok);border:1px solid #0f86}
.b-err{background:#f363;color:var(--err);border:1px solid #f366}
.b-pending{background:#fa03;color:var(--warn);border:1px solid #fa06;animation:pulse 2s infinite}
.b-off{background:#fff1;color:var(--muted)}
input,select,button,textarea{font:inherit;padding:.5rem .6rem;border-radius:9px;border:1px solid #0ff4;background:#081020;color:var(--text);outline:none;transition:.2s}
input:focus,select:focus,textarea:focus{border-color:var(--accent);box-shadow:0 0 12px #0ff4}
button{cursor:pointer;background:linear-gradient(90deg,#0ff,#08f);color:#000;border:0;font-weight:700;letter-spacing:.03em;transition:transform .15s,box-shadow .15s}
button:hover{transform:translateY(-1px);box-shadow:0 4px 18px #0ff6}
button.secondary{background:#0ff1;color:var(--text);border:1px solid #0ff4}
button.danger{background:linear-gradient(90deg,#f36,#a08);color:#fff}
button.small{padding:.28rem .55rem;font-size:.75rem}
.row{display:flex;gap:.5rem;flex-wrap:wrap;align-items:center;margin-bottom:.5rem}
.row label{color:var(--muted);font-size:.82rem;min-width:110px}
.hide{display:none}
.muted{color:var(--muted);font-size:.85rem}
.mono{font-family:ui-monospace,monospace;font-size:.8rem}
.settings-panel{background:#081020;border:1px solid #0ff3;border-radius:12px;padding:1rem;margin-top:.8rem;animation:fadeUp .35s ease both}
#qrBox{text-align:center;margin-top:.8rem}
#qrBox img{background:#fff;padding:8px;border-radius:10px;box-shadow:0 0 24px #0ff6}
.grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(190px,1fr));gap:.8rem}
.stat{background:#081020;border:1px solid #0ff3;border-radius:12px;padding:.8rem;position:relative;overflow:hidden}
.stat::after{content:'';position:absolute;inset:0;background:linear-gradient(120deg,transparent,#0ff2,transparent);background-size:200% 100%;animation:shimmer 4s infinite}
.stat .num{font-size:1.7rem;font-weight:800;color:var(--accent);position:relative;z-index:1}
.stat .lbl{font-size:.72rem;color:var(--muted);text-transform:uppercase;letter-spacing:.08em;position:relative;z-index:1}
.notice{background:#0ff0a;border:1px solid #0ff3;border-left:3px solid var(--accent);padding:.6rem 1rem;border-radius:10px;margin-bottom:1rem;font-size:.85rem}
.guild-list{max-height:240px;overflow-y:auto;padding:.4rem;background:#050a14;border:1px solid #0ff2;border-radius:8px;margin-top:.4rem}
.guild-list label{display:flex;align-items:center;gap:.5rem;padding:.28rem .25rem;font-size:.8rem;cursor:pointer;border-radius:5px}
.guild-list label:hover{background:#0ff0f}
#toasts{position:fixed;top:1rem;right:1rem;z-index:9999;display:flex;flex-direction:column;gap:.6rem;max-width:380px}
.toast{background:rgba(8,16,32,.95);border:1px solid #0ff5;border-radius:12px;padding:.8rem 1rem;box-shadow:0 0 24px #0ff5;animation:slideIn .3s ease both;font-size:.85rem}
.toast.ok{border-left:3px solid var(--ok)}
.toast.err{border-left:3px solid var(--err)}
.toast.info{border-left:3px solid var(--accent)}
@keyframes slideIn{from{opacity:0;transform:translateX(40px)}to{opacity:1;transform:none}}
.invite-tag{display:inline-flex;align-items:center;gap:.4rem;background:#081020;border:1px solid #0ff3;border-radius:6px;padding:.25rem .5rem;margin:.15rem;font-size:.8rem}
.invite-tag button{background:none;border:none;color:var(--err);cursor:pointer;font-size:1rem;padding:0;line-height:1}
</style></head><body>

<div id="toasts"></div>

<h1>⚡ SELFBOT NEXUS</h1>

<div id="envNotice" class="notice hide">ℹ️ Accounts imported from <code>.env</code>. Edit <code>.env</code> and restart to update them.</div>

<section>
  <h2>📊 Overview</h2>
  <div class="grid">
    <div class="stat"><div class="lbl">Accounts</div><div class="num" id="statAccounts">0</div></div>
    <div class="stat"><div class="lbl">Online</div><div class="num" id="statOnline">0</div></div>
    <div class="stat"><div class="lbl">Total joins</div><div class="num" id="statJoins">0</div></div>
    <div class="stat"><div class="lbl">Monitored guilds</div><div class="num" id="statGuilds">0</div></div>
    <div class="stat"><div class="lbl">Auto-join invites</div><div class="num" id="statInvites">0</div></div>
  </div>
</section>

<section>
  <h2>➕ Add account</h2>
  <div class="row">
    <label>Label</label><input id="label" placeholder="e.g. main-account" style="width:220px">
    <label>Method</label>
    <select id="method">
      <option value="token">Token</option>
      <option value="password">Email + password</option>
      <option value="qr">QR code</option>
      <option value="passkey">Passkey</option>
    </select>
    <button id="addBtn">Add &amp; login</button>
  </div>
  <div id="f-token" class="method-fields">
    <div class="row"><label>User token</label><input id="token" placeholder="paste user token" style="width:440px"></div>
  </div>
  <div id="f-password" class="method-fields hide">
    <div class="row"><label>Email</label><input id="email" style="width:320px"></div>
    <div class="row"><label>Password</label><input id="password" type="password" style="width:320px"></div>
    <div class="row"><label>TOTP secret</label><input id="totp" placeholder="optional base32" style="width:320px"></div>
  </div>
  <div id="f-qr" class="method-fields hide">
    <p class="muted">Click <strong>Add &amp; login</strong>, then scan the QR code below with the Discord mobile app.</p>
  </div>
  <div id="f-passkey" class="method-fields hide">
    <div class="row"><label>Credential ID</label><input id="pkCred" style="width:380px"></div>
    <div class="row"><label>Private key</label><input id="pkKey" style="width:380px"></div>
    <div class="row"><label>User handle</label><input id="pkUser" style="width:380px"></div>
  </div>
  <div id="qrBox" class="hide"></div>
  <div id="addMsg" class="muted" style="margin-top:.4rem"></div>
</section>

<section>
  <h2>🤖 Accounts</h2>
  <table><thead><tr>
    <th>Label</th><th>Tag</th><th>Status</th><th>Destination</th><th>Guilds</th><th>Joins</th><th>Actions</th>
  </tr></thead>
  <tbody id="accountsBody"><tr><td colspan="7" class="muted">No accounts yet.</td></tr></tbody></table>
  <div id="settingsPanel"></div>
</section>

<section>
  <h2>🚪 Join a guild (one-time)</h2>
  <div class="row">
    <label>Account</label>
    <select id="joinAccountSelect"></select>
    <label>Invite code or URL</label>
    <input id="joinInvite" placeholder="https://discord.gg/xxxx or just the code" style="width:320px">
    <button id="joinBtn">Join now</button>
  </div>
  <p class="muted">Uses <code>acceptInvite</code>. HCaptcha or onboarding can still block the join.</p>
</section>

<section>
  <h2>🔗 Auto-join invites</h2>
  <p class="muted">Every account tries to join all these invites when it becomes ready. Already-joined servers are skipped automatically.</p>
  <div class="row">
    <input id="autoJoinInput" placeholder="https://discord.gg/xxxx or just the code" style="width:420px">
    <button id="autoJoinAddBtn">Add invite</button>
  </div>
  <div id="autoJoinList" style="margin-top:.6rem"></div>
</section>

<section>
  <h2>📡 Recent joins</h2>
  <div class="row">
    <label>Account</label>
    <select id="filterAccount"><option value="">all</option></select>
    <label>Search</label>
    <input id="filterSearch" placeholder="guild or user tag" style="width:220px">
    <button id="refreshBtn" class="secondary small">Refresh</button>
    <button id="exportBtn" class="secondary small">Export JSON</button>
    <button id="clearBtn" class="danger small">Clear all</button>
  </div>
  <table><thead><tr>
    <th>Time</th><th>Account</th><th>User</th><th>User ID</th><th>Guild</th><th>Source</th><th>Notified</th>
  </tr></thead>
  <tbody id="joinsBody"><tr><td colspan="7" class="muted">No joins recorded yet.</td></tr></tbody></table>
</section>

<script src="/socket.io/socket.io.js"></script>
<script>
var socket = io({ transports: ['websocket', 'polling'] });
var $ = function (id) { return document.getElementById(id); };
var accounts = [], joins = [], joinsTotal = 0, autoJoinInvites = [], selectedAccountId = null;

function esc(s) { return String(s == null ? '' : s).replace(/[&<>"']/g, function(c){return ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'})[c];}); }

function toast(msg, kind) {
  var box = document.createElement('div');
  box.className = 'toast ' + (kind || 'info');
  box.textContent = msg;
  $('toasts').appendChild(box);
  setTimeout(function () { box.style.opacity = '0'; box.style.transform = 'translateX(40px)'; }, 3500);
  setTimeout(function () { box.remove(); }, 4200);
}

function statusBadge(a) {
  if (a.status === 'ready') return '<span class="badge b-ok">ready</span>';
  if (a.status === 'error') return '<span class="badge b-err">error</span>';
  if (a.status === 'pending') return '<span class="badge b-pending">pending</span>';
  return '<span class="badge b-off">' + esc(a.status || 'off') + '</span>';
}

$('method').addEventListener('change', function () {
  var all = document.querySelectorAll('.method-fields');
  for (var i = 0; i < all.length; i++) all[i].classList.add('hide');
  var f = $('f-' + $('method').value);
  if (f) f.classList.remove('hide');
});

function renderAccounts() {
  var body = $('accountsBody');
  if (!accounts.length) { body.innerHTML = '<tr><td colspan="7" class="muted">No accounts yet.</td></tr>'; updateStats(); return; }
  var html = '';
  for (var i = 0; i < accounts.length; i++) {
    var a = accounts[i];
    var dest;
    if (!a.notifyTargetId) dest = '<span class="muted">none</span>';
    else if (a.notifyType === 'webhook') dest = '<span class="badge b-off">🔗 webhook</span>';
    else if (a.notifyType === 'user') dest = '<span class="badge b-off">👤 DM</span>';
    else dest = '<span class="badge b-off">💬 channel</span>';
    var monitorAll = !(a.monitoredGuildIds && a.monitoredGuildIds.length);
    var monitorLabel = monitorAll ? '<span class="muted">all (' + (a.guilds||[]).length + ')</span>' : (a.monitoredGuildIds.length + ' selected');
    html += '<tr>' +
      '<td><strong>' + esc(a.label) + '</strong>' + (a.fromEnv ? ' <span class="badge b-pending">env</span>' : '') + '<br><small class="muted">' + esc(a.method) + '</small></td>' +
      '<td>' + esc(a.tag || '—') + '</td>' +
      '<td>' + (a.enabled ? '' : '<span class="badge b-off">disabled</span> ') + statusBadge(a) + '</td>' +
      '<td>' + dest + '</td>' +
      '<td>' + monitorLabel + '</td>' +
      '<td>' + (a.joinCount || 0) + '</td>' +
      '<td>' +
        '<button class="secondary small" data-act="settings" data-id="' + esc(a.id) + '">⚙️</button> ' +
        '<button class="secondary small" data-act="restart" data-id="' + esc(a.id) + '">🔄</button> ' +
        '<button class="danger small" data-act="remove" data-id="' + esc(a.id) + '">✕</button>' +
      '</td></tr>';
  }
  body.innerHTML = html;
  updateStats();
}

function updateStats() {
  $('statAccounts').textContent = accounts.length;
  $('statOnline').textContent = accounts.filter(function(a){return a.status==='ready'&&a.enabled;}).length;
  $('statJoins').textContent = joinsTotal;
  var guilds = {};
  accounts.forEach(function(a){ (a.guilds||[]).forEach(function(g){ guilds[g.id]=1; }); });
  $('statGuilds').textContent = Object.keys(guilds).length;
  $('statInvites').textContent = autoJoinInvites.length;
}

function renderSettings() {
  var panel = $('settingsPanel');
  if (!selectedAccountId) { panel.innerHTML = ''; return; }
  var a = accounts.filter(function(x){return x.id===selectedAccountId;})[0];
  if (!a) { panel.innerHTML = ''; selectedAccountId = null; return; }
  var guilds = a.guilds || [];
  var monitored = {}; (a.monitoredGuildIds||[]).forEach(function(id){monitored[id]=1;});
  var monitorAll = !(a.monitoredGuildIds && a.monitoredGuildIds.length);
  var guildHtml = '';
  if (!guilds.length) guildHtml = '<p class="muted">No guilds loaded yet.</p>';
  else for (var i = 0; i < guilds.length; i++) {
    var g = guilds[i];
    var checked = monitorAll || monitored[g.id];
    guildHtml += '<label><input type="checkbox" data-guild-id="' + esc(g.id) + '"' + (checked ? ' checked' : '') + '> ' +
                 '<span>' + esc(g.name) + ' <small class="muted">(' + g.memberCount + ')</small></span></label>';
  }
  panel.innerHTML = '<div class="settings-panel">' +
    '<h3>⚙️ Settings — <strong>' + esc(a.label) + '</strong></h3>' +
    '<div class="row"><label>Enabled</label><input type="checkbox" id="s-enabled"' + (a.enabled ? ' checked' : '') + '></div>' +
    '<div class="row"><label>Notify on guild join</label><input type="checkbox" id="s-notifyOnGuildJoin"' + (a.notifyOnGuildJoin !== false ? ' checked' : '') + '> <small class="muted">(DM when this account joins a new server)</small></div>' +
    '<h3>📬 Notification destination</h3>' +
    '<div class="row"><label>Type</label><select id="s-notifyType">' +
      '<option value="auto"' + (a.notifyType==='auto'?' selected':'') + '>auto</option>' +
      '<option value="channel"' + (a.notifyType==='channel'?' selected':'') + '>channel</option>' +
      '<option value="user"' + (a.notifyType==='user'?' selected':'') + '>DM</option>' +
      '<option value="webhook"' + (a.notifyType==='webhook'?' selected':'') + '>webhook</option>' +
    '</select></div>' +
    '<div class="row"><label>Target</label><input id="s-notifyTargetId" value="' + esc(a.notifyTargetId||'') + '" placeholder="user ID (for DM), channel ID, or webhook URL" style="width:440px"><button class="secondary small" id="s-test">Send test</button></div>' +
    '<p class="muted">For DM notifications: set Type = <strong>user</strong>, Target = <strong>your Discord user ID</strong>.</p>' +
    '<h3>👁 Monitored guilds</h3>' +
    '<p class="muted">' + (monitorAll ? 'Monitoring <strong>all guilds</strong>.' : 'Monitoring <strong>' + a.monitoredGuildIds.length + '</strong> guild(s).') + '</p>' +
    '<button class="secondary small" id="s-monitorAll">Check all</button>' +
    '<div class="guild-list">' + guildHtml + '</div>' +
    '<div class="row" style="margin-top:1rem"><button id="s-save">Save settings</button><button class="secondary" id="s-close">Close</button><span id="s-msg" class="muted"></span></div>' +
  '</div>';
  $('s-close').onclick = function () { selectedAccountId = null; renderSettings(); };
  $('s-save').onclick = function () { saveSettings(a); };
  $('s-test').onclick = function () { testNotification(a); };
  $('s-monitorAll').onclick = function () {
    var cbs = panel.querySelectorAll('input[data-guild-id]');
    for (var i=0;i<cbs.length;i++) cbs[i].checked = true;
  };
}

function saveSettings(a) {
  var enabled = $('s-enabled').checked;
  var notifyOnGuildJoin = $('s-notifyOnGuildJoin').checked;
  var notifyTargetId = $('s-notifyTargetId').value.trim();
  var notifyType = $('s-notifyType').value;
  var cbs = document.querySelectorAll('input[data-guild-id]');
  var checkedIds = [];
  for (var i=0;i<cbs.length;i++) if (cbs[i].checked) checkedIds.push(cbs[i].dataset.guildId);
  var allChecked = cbs.length > 0 && checkedIds.length === cbs.length;
  var monitoredGuildIds = allChecked ? [] : checkedIds;
  fetch('/api/accounts/' + a.id, {
    method: 'PATCH', headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ enabled: enabled, notifyOnGuildJoin: notifyOnGuildJoin, notifyTargetId: notifyTargetId, notifyType: notifyType, monitoredGuildIds: monitoredGuildIds }),
  }).then(function (r) {
    return r.ok ? r.json() : r.json().then(function (e) { throw new Error(e.error || r.status); });
  }).then(function () { toast('Settings saved', 'ok'); })
    .catch(function (e) { toast('Save failed: ' + e.message, 'err'); });
}

function testNotification(a) {
  toast('Sending test…', 'info');
  fetch('/api/accounts/' + a.id + '/test', { method: 'POST' }).then(function (r) {
    return r.json().then(function (d) { return { ok: r.ok, d: d }; });
  }).then(function (res) {
    if (res.ok) toast('Test notification sent ✅', 'ok');
    else toast('Test failed: ' + (res.d.error || 'unknown'), 'err');
  }).catch(function (e) { toast('Test failed: ' + e.message, 'err'); });
}

function renderJoins() {
  var body = $('joinsBody');
  var fa = $('filterAccount').value;
  var q = $('filterSearch').value.toLowerCase().trim();
  var rows = joins.filter(function (j) {
    if (fa && j.accountId !== fa) return false;
    if (q) {
      if ((j.guild_name||'').toLowerCase().indexOf(q) < 0 &&
          (j.user_tag||'').toLowerCase().indexOf(q) < 0 &&
          (j.user_id||'').indexOf(q) < 0) return false;
    }
    return true;
  });
  if (!rows.length) { body.innerHTML = '<tr><td colspan="7" class="muted">No joins match.</td></tr>'; return; }
  var html = '';
  for (var i=0;i<Math.min(rows.length,500);i++) {
    var j = rows[i];
    html += '<tr>' +
      '<td>' + new Date(j.joined_at).toLocaleString() + '</td>' +
      '<td>' + esc(j.accountLabel || '—') + '</td>' +
      '<td><strong>' + esc(j.user_tag) + '</strong></td>' +
      '<td><span class="mono">' + esc(j.user_id) + '</span></td>' +
      '<td>' + esc(j.guild_name) + '</td>' +
      '<td><span class="badge b-off">' + esc(j.source) + '</span></td>' +
      '<td>' + (j.notified ? '✅' : '<span class="muted">—</span>') + '</td>' +
    '</tr>';
  }
  body.innerHTML = html;
}

function renderFilter() {
  var sel = $('filterAccount'), cur = sel.value;
  var html = '<option value="">all</option>';
  for (var i=0;i<accounts.length;i++) html += '<option value="' + esc(accounts[i].id) + '">' + esc(accounts[i].label) + '</option>';
  sel.innerHTML = html; sel.value = cur;
}

function renderJoinSelect() {
  var sel = $('joinAccountSelect'), cur = sel.value;
  var html = '';
  for (var i=0;i<accounts.length;i++) {
    var a = accounts[i];
    html += '<option value="' + esc(a.id) + '">' + esc(a.label) + ' (' + (a.tag || 'offline') + ')</option>';
  }
  sel.innerHTML = html || '<option value="">no accounts</option>';
  sel.value = cur;
}

function renderAutoJoin() {
  var wrap = $('autoJoinList');
  if (!autoJoinInvites.length) { wrap.innerHTML = '<p class="muted">No auto-join invites yet.</p>'; updateStats(); return; }
  var html = '';
  for (var i=0;i<autoJoinInvites.length;i++) {
    var code = autoJoinInvites[i];
    html += '<span class="invite-tag">' + esc(code) +
      ' <button data-invite="' + esc(code) + '" title="Remove">✕</button></span>';
  }
  wrap.innerHTML = html;
  updateStats();
}

function refreshAll() { renderAccounts(); renderSettings(); renderJoins(); renderFilter(); renderJoinSelect(); renderAutoJoin(); }

socket.on('initial', function (d) {
  accounts = d.accounts || []; joins = d.joins || []; joinsTotal = d.joinsTotal || joins.length;
  autoJoinInvites = d.autoJoinInvites || [];
  var hasEnv = accounts.some(function(a){return a.fromEnv;});
  $('envNotice').classList.toggle('hide', !hasEnv);
  refreshAll();
});
socket.on('accountStatus', function (s) {
  var a = accounts.filter(function(x){return x.id===s.id;})[0];
  if (a) { a.status = s.status; if (s.tag) a.tag = s.tag; }
  renderAccounts(); renderJoinSelect();
  if (selectedAccountId === s.id) renderSettings();
});
socket.on('accountUpdated', function (a) {
  var idx = -1;
  for (var i=0;i<accounts.length;i++) if (accounts[i].id===a.id) { idx=i; break; }
  if (idx>=0) accounts[idx] = Object.assign({}, accounts[idx], a);
  else accounts.push(a);
  renderAccounts(); renderFilter(); renderJoinSelect();
  if (selectedAccountId === a.id) renderSettings();
});
socket.on('accountGuilds', function (d) {
  var a = accounts.filter(function(x){return x.id===d.accountId;})[0];
  if (a) a.guilds = d.guilds || [];
  renderAccounts();
  if (selectedAccountId === d.accountId) renderSettings();
});
socket.on('newJoin', function (j) {
  joins.unshift(j); if (joins.length > 5000) joins = joins.slice(0,5000);
  joinsTotal = Math.max(joinsTotal, joins.length);
  var a = accounts.filter(function(x){return x.id===j.accountId;})[0];
  if (a) a.joinCount = (a.joinCount || 0) + 1;
  renderJoins(); renderAccounts();
  toast('🆕 ' + j.user_tag + ' joined ' + j.guild_name, 'ok');
});
socket.on('accountRemoved', function (d) {
  accounts = accounts.filter(function(a){return a.id!==d.id;});
  if (selectedAccountId === d.id) selectedAccountId = null;
  refreshAll();
});
socket.on('qrReady', function (d) {
  $('qrBox').classList.remove('hide');
  $('qrBox').innerHTML = '<p>Scan with Discord mobile:</p><img src="' + d.dataUrl + '" alt="QR">';
  $('addMsg').textContent = 'QR ready — waiting for scan…';
});
socket.on('qrScanned', function (d) { $('addMsg').textContent = 'QR scanned by ' + d.username + ' — finishing login…'; });
socket.on('joinsCleared', function () { joins = []; joinsTotal = 0; renderJoins(); updateStats(); toast('Join history cleared', 'info'); });
socket.on('autoJoinUpdated', function (list) { autoJoinInvites = list || []; renderAutoJoin(); });
socket.on('connect_error', function (e) {
  if (e.message === 'unauthorized') location.href = '/login';
});

$('addBtn').onclick = function () {
  var method = $('method').value, label = $('label').value.trim() || (method + '-' + Date.now());
  var payload = { label: label, method: method };
  if (method === 'token') payload.token = $('token').value.trim();
  if (method === 'password') { payload.email = $('email').value.trim(); payload.password = $('password').value; payload.totpSecret = $('totp').value.trim(); }
  if (method === 'passkey') { payload.passkeyCredentialId = $('pkCred').value.trim(); payload.passkeyPrivateKey = $('pkKey').value.trim(); payload.passkeyUserHandle = $('pkUser').value.trim(); }
  $('addMsg').textContent = 'Adding…'; $('qrBox').classList.add('hide');
  fetch('/api/accounts', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(payload) })
    .then(function (r) { return r.json().then(function (d) { return { ok: r.ok, d: d }; }); })
    .then(function (res) {
      if (!res.ok) { toast('Add failed: ' + (res.d.error || 'unknown'), 'err'); return; }
      accounts.push(res.d.account);
      toast('Account added: ' + res.d.account.label, 'ok');
      refreshAll();
    }).catch(function (e) { toast('Add failed: ' + e.message, 'err'); });
};

$('accountsBody').addEventListener('click', function (e) {
  var btn = e.target.closest('button[data-act]'); if (!btn) return;
  var id = btn.dataset.id, act = btn.dataset.act;
  if (act === 'settings') { selectedAccountId = (selectedAccountId === id ? null : id); renderSettings(); return; }
  if (act === 'remove') {
    if (!confirm('Remove this account?')) return;
    fetch('/api/accounts/' + id, { method: 'DELETE' });
  }
  if (act === 'restart') fetch('/api/accounts/' + id + '/restart', { method: 'POST' });
});

$('joinBtn').onclick = function () {
  var id = $('joinAccountSelect').value;
  var invite = $('joinInvite').value.trim();
  if (!id) return toast('Pick an account first', 'err');
  if (!invite) return toast('Enter an invite code or URL', 'err');
  toast('Joining guild…', 'info');
  fetch('/api/accounts/' + id + '/join', {
    method: 'POST', headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ invite: invite }),
  }).then(function (r) { return r.json().then(function (d) { return { ok: r.ok, d: d }; }); })
    .then(function (res) {
      if (res.ok) toast('Joined ' + (res.d.guildName || 'guild') + ' ✅', 'ok');
      else toast('Join failed: ' + (res.d.error || 'unknown'), 'err');
    }).catch(function (e) { toast('Join failed: ' + e.message, 'err'); });
};

$('autoJoinAddBtn').onclick = function () {
  var val = $('autoJoinInput').value.trim();
  if (!val) return toast('Enter an invite', 'err');
  fetch('/api/auto-join', { method: 'POST', headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ invite: val }) })
    .then(function (r) { return r.json().then(function (d) { return { ok: r.ok, d: d }; }); })
    .then(function (res) {
      if (!res.ok) { toast('Add failed: ' + (res.d.error || 'unknown'), 'err'); return; }
      $('autoJoinInput').value = '';
      toast('Invite added ✅', 'ok');
    }).catch(function (e) { toast('Add failed: ' + e.message, 'err'); });
};

$('autoJoinList').addEventListener('click', function (e) {
  var btn = e.target.closest('button[data-invite]'); if (!btn) return;
  var code = btn.dataset.invite;
  fetch('/api/auto-join', { method: 'DELETE', headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ invite: code }) })
    .then(function () { toast('Invite removed', 'info'); })
    .catch(function (e) { toast('Remove failed: ' + e.message, 'err'); });
});

$('filterAccount').onchange = renderJoins;
$('filterSearch').oninput = renderJoins;
$('refreshBtn').onclick = function () {
  fetch('/api/state').then(function(r){return r.json();}).then(function(d){
    accounts = d.accounts || []; joins = d.joins || []; joinsTotal = d.joinsTotal || joins.length;
    autoJoinInvites = d.autoJoinInvites || [];
    refreshAll();
  });
};
$('exportBtn').onclick = function () { window.location = '/api/joins/export'; };
$('clearBtn').onclick = function () {
  if (!confirm('Delete ALL recorded joins? This cannot be undone.')) return;
  fetch('/api/joins', { method: 'DELETE' });
  joins = []; joinsTotal = 0; renderJoins(); updateStats();
};

refreshAll();
</script></body></html>`;

app.get('/', (_req, res) => res.type('html').send(DASHBOARD_HTML));

// ---------- helpers ----------
function accountView(a) {
  const client = clients.get(a._id);
  return {
    id: a._id, label: a.label, method: a.method, enabled: a.enabled,
    notifyTargetId: a.notifyTargetId, notifyType: a.notifyType,
    notifyOnGuildJoin: a.notifyOnGuildJoin !== false,
    monitoredGuildIds: a.monitoredGuildIds, fromEnv: a.fromEnv,
    tag: client?.user?.tag || null,
    status: client ? (client.user ? 'ready' : 'pending') : 'off',
    guilds: [...(client?.guilds?.cache?.values() || [])].map((g) => ({ id: g.id, name: g.name, memberCount: g.memberCount })),
    joinCount: store.joins.filter((j) => j.accountId === a._id).length,
  };
}
function extractInviteCode(input) {
  const s = String(input || '').trim();
  const m = s.match(/(?:discord\.gg\/|discord\.com\/invite\/)?([a-zA-Z0-9-]{2,})/);
  return m ? m[1] : s;
}

// ---------- API ----------
app.get('/api/state', (_req, res) => res.json({
  accounts: store.accounts.map(accountView),
  joins: store.joins.slice(0, 500),
  joinsTotal: store.joins.length,
  autoJoinInvites: store.autoJoinInvites,
}));

app.post('/api/accounts', async (req, res) => {
  const body = req.body || {};
  if (!body.method) return res.status(400).json({ error: 'method required' });
  const account = {
    _id: randomUUID(),
    label: (body.label || '').trim() || `${body.method}-${Date.now()}`,
    method: body.method, createdAt: Date.now(), enabled: true,
    notifyTargetId: '', notifyType: 'auto', notifyOnGuildJoin: true,
    monitoredGuildIds: [], fromEnv: false,
  };
  if (body.method === 'token') account.token = body.token;
  if (body.method === 'password') { account.email = body.email; account.password = body.password; account.totpSecret = body.totpSecret; }
  if (body.method === 'passkey') { account.passkeyCredentialId = body.passkeyCredentialId; account.passkeyPrivateKey = body.passkeyPrivateKey; account.passkeyUserHandle = body.passkeyUserHandle; }
  try { await insertAccount(account); }
  catch (e) { log.error(`account DB insert failed: ${e.message}`); return res.status(500).json({ error: 'database error' }); }
  store.accounts.push(account);
  res.json({ account: accountView(account) });
  loginAccount(account).then((client) => {
    io.emit('accountStatus', { id: account._id, status: 'ready', tag: client.user?.tag });
  }).catch((e) => io.emit('accountStatus', { id: account._id, status: 'error', error: e.message }));
});

app.patch('/api/accounts/:id', async (req, res) => {
  const a = store.accounts.find((x) => x._id === req.params.id);
  if (!a) return res.status(404).json({ error: 'not found' });
  const b = req.body || {};
  if (typeof b.enabled === 'boolean') a.enabled = b.enabled;
  if (typeof b.notifyOnGuildJoin === 'boolean') a.notifyOnGuildJoin = b.notifyOnGuildJoin;
  if (typeof b.notifyTargetId === 'string') a.notifyTargetId = b.notifyTargetId.trim();
  if (typeof b.notifyType === 'string') a.notifyType = b.notifyType;
  if (Array.isArray(b.monitoredGuildIds)) a.monitoredGuildIds = b.monitoredGuildIds.filter((x) => typeof x === 'string');
  try { await updateAccount(a); } catch (e) { log.error(`account update failed: ${e.message}`); }
  io.emit('accountUpdated', accountView(a));
  res.json({ account: accountView(a) });
});

app.post('/api/accounts/:id/test', async (req, res) => {
  const a = store.accounts.find((x) => x._id === req.params.id);
  if (!a) return res.status(404).json({ error: 'not found' });
  const client = clients.get(a._id);
  if (!client) return res.status(400).json({ error: 'account not connected' });
  if (!client.user) return res.status(400).json({ error: 'account is still connecting — wait for "ready" status' });
  if (!a.notifyTargetId) return res.status(400).json({ error: 'no destination configured' });
  try {
    await sendNotification(a, client, { name: 'TEST GUILD' }, { tag: 'test-user#0000', id: '000000000000000000' }, Date.now(), true);
    res.json({ ok: true });
  } catch (e) { res.status(500).json({ error: e.message }); }
});

app.post('/api/accounts/:id/join', async (req, res) => {
  const a = store.accounts.find((x) => x._id === req.params.id);
  if (!a) return res.status(404).json({ error: 'not found' });
  const client = clients.get(a._id);
  if (!client) return res.status(400).json({ error: 'account not connected' });
  const code = extractInviteCode(req.body?.invite);
  if (!code) return res.status(400).json({ error: 'invite required' });
  try {
    let guild;
    if (typeof client.acceptInvite === 'function') {
      guild = await client.acceptInvite(code, { bypassVerify: true, bypassOnboarding: true });
    } else if (typeof client.fetchInvite === 'function') {
      const invite = await client.fetchInvite(code);
      guild = await invite.acceptInvite(true);
    } else throw new Error('library lacks acceptInvite/fetchInvite');
    res.json({ ok: true, guildName: guild?.name || null });
  } catch (e) { res.status(500).json({ error: e.message }); }
});

app.delete('/api/accounts/:id', async (req, res) => {
  const id = req.params.id;
  const client = clients.get(id);
  if (client) { try { await client.destroy(); } catch {} clients.delete(id); }
  try { await deleteAccountRow(id); } catch (e) { log.error(`account delete failed: ${e.message}`); }
  store.accounts = store.accounts.filter((a) => a._id !== id);
  io.emit('accountRemoved', { id });
  res.json({ ok: true });
});

app.post('/api/accounts/:id/restart', async (req, res) => {
  const a = store.accounts.find((x) => x._id === req.params.id);
  if (!a) return res.status(404).json({ error: 'not found' });
  const existing = clients.get(a._id);
  if (existing) { try { await existing.destroy(); } catch {} clients.delete(a._id); }
  res.json({ ok: true });
  loginAccount(a).catch((e) => io.emit('accountStatus', { id: a._id, status: 'error', error: e.message }));
});

// ---------- auto-join invites API ----------
app.post('/api/auto-join', async (req, res) => {
  const raw = (req.body?.invite || '').trim();
  if (!raw) return res.status(400).json({ error: 'invite required' });
  const code = extractInviteCode(raw);
  if (!code) return res.status(400).json({ error: 'invalid invite' });
  if (store.autoJoinInvites.includes(code)) return res.status(400).json({ error: 'already in list' });
  const next = [...store.autoJoinInvites, code];
  try { await saveAutoJoinInvites(next); } catch (e) { return res.status(500).json({ error: 'db error' }); }
  io.emit('autoJoinUpdated', store.autoJoinInvites);
  // Try to join with every ready account right now
  for (const [accId, client] of clients.entries()) {
    if (!client?.user) continue;
    try {
      if (typeof client.acceptInvite === 'function') {
        await client.acceptInvite(code, { bypassVerify: true, bypassOnboarding: true });
        log.info(`[${accId}] auto-joined invite ${code}`);
      }
    } catch (e) { log.warn(`[${accId}] auto-join ${code} failed: ${e.message}`); }
  }
  res.json({ ok: true, autoJoinInvites: store.autoJoinInvites });
});

app.delete('/api/auto-join', async (req, res) => {
  const code = extractInviteCode(req.body?.invite || '');
  const next = store.autoJoinInvites.filter((c) => c !== code);
  try { await saveAutoJoinInvites(next); } catch (e) { return res.status(500).json({ error: 'db error' }); }
  io.emit('autoJoinUpdated', store.autoJoinInvites);
  res.json({ ok: true, autoJoinInvites: store.autoJoinInvites });
});

app.get('/api/joins', (req, res) => {
  const limit = Math.min(parseInt(req.query.limit) || 200, 5000);
  res.json({ joins: store.joins.slice(0, limit) });
});

app.delete('/api/joins', async (_req, res) => {
  try { await clearJoins(); } catch (e) { log.error(`clear joins failed: ${e.message}`); }
  io.emit('joinsCleared');
  res.json({ ok: true });
});

app.get('/api/joins/export', (_req, res) => {
  res.setHeader('Content-Disposition', `attachment; filename="joins-${new Date().toISOString().slice(0,10)}.json"`);
  res.type('application/json').send(JSON.stringify(store.joins, null, 2));
});

// ---------- http + socket ----------
const httpServer = createServer(app);
const io = new Server(httpServer);
io.engine.use(sessionMw);
io.use((socket, next) => {
  if (socket.request.session?.authed) return next();
  next(new Error('unauthorized'));
});
io.on('connection', (socket) => {
  socket.emit('initial', {
    accounts: store.accounts.map(accountView),
    joins: store.joins.slice(0, 200),
    joinsTotal: store.joins.length,
    autoJoinInvites: store.autoJoinInvites,
  });
});

// ---------- boot ----------
await initDb();
await loadStore();
httpServer.listen(PORT, () => log.info(`Dashboard: http://localhost:${PORT}`));

// auto-restart persisted accounts
(async () => {
  for (const a of store.accounts) {
    if (a.method === 'qr' && !a.token) { log.info(`[${a.label}] skipping auto-login (QR needs scan)`); continue; }
    loginAccount(a).catch((e) => {
      log.error(`[${a.label}] auto-login failed: ${e.message}`);
      io.emit('accountStatus', { id: a._id, status: 'error', error: e.message });
    });
  }
})();

// self-ping
setInterval(async () => {
  try {
    const res = await fetch(`${SELF_URL}/healthz`, { method: 'GET' });
    log.info(`self-ping ${SELF_URL}/healthz -> ${res.status}`);
  } catch (e) {
    log.warn(`self-ping failed: ${e.message}`);
  }
}, 5 * 60 * 1000);

// ---------- shutdown ----------
process.on('SIGINT', async () => {
  log.info('Shutting down…');
  for (const c of clients.values()) { try { await c.destroy(); } catch {} }
  try { await pool.end(); } catch {}
  process.exit(0);
});
process.on('unhandledRejection', (r) => log.error(`Unhandled: ${r?.message || r}`));
process.on('uncaughtException', (e) => log.error(`Uncaught: ${e?.message || e}`));
