'use strict';
const http = require('node:http');
const crypto = require('node:crypto');
const path = require('node:path');

let DatabaseSync;
try {
  ({ DatabaseSync } = require('node:sqlite'));
} catch (err) {
  console.error('FATAL: node:sqlite unavailable on this runtime. Requires Node 22.5+ with --experimental-sqlite, or Node 24+. Check your platform\'s Node version.');
  process.exit(1);
}

const SCHEMA = `
CREATE TABLE IF NOT EXISTS webhook_events (
  id            INTEGER PRIMARY KEY AUTOINCREMENT,
  stripe_event_id TEXT UNIQUE NOT NULL,
  event_type    TEXT NOT NULL,
  status        TEXT NOT NULL,
  claim_token   TEXT,
  claimed_at    INTEGER,
  attempts      INTEGER NOT NULL DEFAULT 0,
  last_error    TEXT,
  payload       TEXT NOT NULL,
  result        TEXT,
  created_at    INTEGER NOT NULL,
  updated_at    INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS access_grants (
  id          INTEGER PRIMARY KEY AUTOINCREMENT,
  buyer_ref   TEXT NOT NULL,
  product_id  TEXT NOT NULL,
  session_id  TEXT UNIQUE NOT NULL,
  granted_at  INTEGER NOT NULL,
  UNIQUE(buyer_ref, product_id)
);
CREATE TABLE IF NOT EXISTS accounting_entries (
  id              INTEGER PRIMARY KEY AUTOINCREMENT,
  stripe_event_id TEXT UNIQUE NOT NULL,
  session_id      TEXT UNIQUE NOT NULL,
  amount_cents    INTEGER NOT NULL,
  currency        TEXT NOT NULL,
  product_id      TEXT NOT NULL,
  buyer_ref       TEXT NOT NULL,
  recorded_at     INTEGER NOT NULL
);
`;

function isUniqueViolation(err) {
  return err && (err.code === 'ERR_SQLITE_ERROR') && /UNIQUE constraint failed/.test(err.message);
}

class Store {
  constructor(dbPath = ':memory:') {
    this.db = new DatabaseSync(dbPath);
    this.db.exec('PRAGMA journal_mode = WAL;');
    this.db.exec(SCHEMA);
  }
  close() { this.db.close(); }
  transaction(fn) {
    this.db.exec('BEGIN IMMEDIATE');
    try {
      const result = fn();
      this.db.exec('COMMIT');
      return result;
    } catch (err) {
      this.db.exec('ROLLBACK');
      throw err;
    }
  }
  insertEventReceived(stripeEventId, eventType, payloadRaw) {
    const now = Date.now();
    try {
      this.db.prepare(
        `INSERT INTO webhook_events
         (stripe_event_id, event_type, status, attempts, payload, created_at, updated_at)
         VALUES (?, ?, 'RECEIVED', 0, ?, ?, ?)`
      ).run(stripeEventId, eventType, payloadRaw, now, now);
    } catch (err) {
      if (isUniqueViolation(err)) return { inserted: false, row: this.getEvent(stripeEventId) };
      throw err;
    }
    return { inserted: true, row: this.getEvent(stripeEventId) };
  }
  getEvent(stripeEventId) {
    return this.db.prepare(`SELECT * FROM webhook_events WHERE stripe_event_id = ?`).get(stripeEventId);
  }
  claimEvent(stripeEventId) {
    const claimToken = crypto.randomUUID();
    const now = Date.now();
    const result = this.db.prepare(
      `UPDATE webhook_events
       SET status = 'PROCESSING', claim_token = ?, claimed_at = ?, attempts = attempts + 1, updated_at = ?
       WHERE stripe_event_id = ? AND status IN ('RECEIVED', 'FAILED_RETRYABLE')`
    ).run(claimToken, now, now, stripeEventId);
    if (result.changes === 1) return claimToken;
    return null;
  }
  commitEvent(stripeEventId, claimToken, resultObj) {
    const now = Date.now();
    const result = this.db.prepare(
      `UPDATE webhook_events
       SET status = 'PROCESSED', result = ?, updated_at = ?
       WHERE stripe_event_id = ? AND claim_token = ? AND status = 'PROCESSING'`
    ).run(JSON.stringify(resultObj), now, stripeEventId, claimToken);
    return result.changes === 1;
  }
  failEvent(stripeEventId, claimToken, errorMsg, retryable) {
    const now = Date.now();
    const status = retryable ? 'FAILED_RETRYABLE' : 'FAILED_PERMANENT';
    const result = this.db.prepare(
      `UPDATE webhook_events
       SET status = ?, last_error = ?, updated_at = ?
       WHERE stripe_event_id = ? AND claim_token = ? AND status = 'PROCESSING'`
    ).run(status, String(errorMsg).slice(0, 2000), now, stripeEventId, claimToken);
    return result.changes === 1;
  }
  reclaimZombies(timeoutMs) {
    const cutoff = Date.now() - timeoutMs;
    const now = Date.now();
    const result = this.db.prepare(
      `UPDATE webhook_events SET status = 'FAILED_RETRYABLE', updated_at = ?
       WHERE status = 'PROCESSING' AND claimed_at < ?`
    ).run(now, cutoff);
    return result.changes;
  }
  upsertAccessGrant(buyerRef, productId, sessionId) {
    const now = Date.now();
    const existing = this.db.prepare(
      `SELECT * FROM access_grants WHERE session_id = ? OR (buyer_ref = ? AND product_id = ?)`
    ).get(sessionId, buyerRef, productId);
    if (existing) return { created: false, row: existing };
    try {
      this.db.prepare(
        `INSERT INTO access_grants (buyer_ref, product_id, session_id, granted_at) VALUES (?, ?, ?, ?)`
      ).run(buyerRef, productId, sessionId, now);
    } catch (err) {
      if (isUniqueViolation(err)) {
        const row = this.db.prepare(
          `SELECT * FROM access_grants WHERE session_id = ? OR (buyer_ref = ? AND product_id = ?)`
        ).get(sessionId, buyerRef, productId);
        return { created: false, row };
      }
      throw err;
    }
    const row = this.db.prepare(`SELECT * FROM access_grants WHERE session_id = ?`).get(sessionId);
    return { created: true, row };
  }
  upsertAccountingEntry(stripeEventId, sessionId, amountCents, currency, productId, buyerRef) {
    const now = Date.now();
    const existing = this.db.prepare(
      `SELECT * FROM accounting_entries WHERE stripe_event_id = ? OR session_id = ?`
    ).get(stripeEventId, sessionId);
    if (existing) return { created: false, row: existing };
    try {
      this.db.prepare(
        `INSERT INTO accounting_entries
         (stripe_event_id, session_id, amount_cents, currency, product_id, buyer_ref, recorded_at)
         VALUES (?, ?, ?, ?, ?, ?, ?)`
      ).run(stripeEventId, sessionId, amountCents, currency, productId, buyerRef, now);
    } catch (err) {
      if (isUniqueViolation(err)) {
        const row = this.db.prepare(
          `SELECT * FROM accounting_entries WHERE stripe_event_id = ? OR session_id = ?`
        ).get(stripeEventId, sessionId);
        return { created: false, row };
      }
      throw err;
    }
    const row = this.db.prepare(`SELECT * FROM accounting_entries WHERE stripe_event_id = ?`).get(stripeEventId);
    return { created: true, row };
  }
  revenueByCurrency() {
    return this.db.prepare(
      `SELECT currency, SUM(amount_cents) AS total_cents, COUNT(*) AS entries
       FROM accounting_entries GROUP BY currency`
    ).all();
  }
  countsByStatus() {
    return this.db.prepare(`SELECT status, COUNT(*) AS n FROM webhook_events GROUP BY status`).all();
  }
  accessGrantCount() {
    return this.db.prepare(`SELECT COUNT(*) AS n FROM access_grants`).get().n;
  }
  deadLetterEvents() {
    return this.db.prepare(
      `SELECT stripe_event_id, event_type, last_error, updated_at FROM webhook_events WHERE status = 'FAILED_PERMANENT'`
    ).all();
  }
  recentEvents(limit = 25) {
    return this.db.prepare(
      `SELECT stripe_event_id, event_type, status, attempts, updated_at FROM webhook_events ORDER BY updated_at DESC LIMIT ?`
    ).all(limit);
  }
}

class SignatureVerificationError extends Error {}

function parseSigHeader(header) {
  const parts = {};
  for (const kv of String(header || '').split(',')) {
    const [k, v] = kv.split('=');
    if (k && v) {
      if (k === 'v1') { parts.v1 = parts.v1 || []; parts.v1.push(v); }
      else parts[k] = v;
    }
  }
  return parts;
}

function verifyStripeSignature(rawBody, sigHeader, secret, { toleranceSeconds = 300, now = Date.now() } = {}) {
  const parsed = parseSigHeader(sigHeader);
  if (!parsed.t || !parsed.v1 || parsed.v1.length === 0) {
    throw new SignatureVerificationError('Malformed Stripe-Signature header');
  }
  const signedPayload = `${parsed.t}.${rawBody}`;
  const expected = crypto.createHmac('sha256', secret).update(signedPayload, 'utf8').digest('hex');
  const expectedBuf = Buffer.from(expected, 'utf8');
  const matched = parsed.v1.some(candidate => {
    const candidateBuf = Buffer.from(candidate, 'utf8');
    if (candidateBuf.length !== expectedBuf.length) return false;
    return crypto.timingSafeEqual(candidateBuf, expectedBuf);
  });
  if (!matched) throw new SignatureVerificationError('Signature mismatch');
  const ageSeconds = Math.abs((now / 1000) - Number(parsed.t));
  if (!Number.isFinite(ageSeconds) || ageSeconds > toleranceSeconds) {
    throw new SignatureVerificationError('Timestamp outside tolerance (possible replay)');
  }
  return true;
}

const CLIENT_REF_RE = /^([a-zA-Z0-9_-]{1,64}):([a-zA-Z0-9_-]{1,64}):([a-zA-Z0-9_-]{1,64})$/;

class PermanentEventError extends Error {}

function parseClientReferenceId(raw) {
  if (!raw || typeof raw !== 'string') throw new PermanentEventError('client_reference_id missing');
  const m = CLIENT_REF_RE.exec(raw.trim());
  if (!m) throw new PermanentEventError(`client_reference_id malformed: "${raw}"`);
  const [, productId, buyerRef, cohort] = m;
  return { productId, buyerRef, cohort };
}

function handleCheckoutSessionCompleted(store, eventObj) {
  const session = eventObj.data && eventObj.data.object;
  if (!session || !session.id) throw new PermanentEventError('event.data.object missing or has no session id');

  if (session.payment_status !== 'paid') {
    return {
      action: 'skipped',
      reason: `payment_status=${session.payment_status}, awaiting checkout.session.async_payment_succeeded`,
      sessionId: session.id,
    };
  }

  const { productId, buyerRef, cohort } = parseClientReferenceId(session.client_reference_id);

  if (typeof session.amount_total !== 'number' || session.amount_total < 0) {
    throw new PermanentEventError(`amount_total invalid: ${session.amount_total}`);
  }

  const { grant, entry } = store.transaction(() => {
    const g = store.upsertAccessGrant(buyerRef, productId, session.id);
    const e = store.upsertAccountingEntry(
      eventObj.id, session.id, session.amount_total, session.currency || 'usd', productId, buyerRef
    );
    return { grant: g, entry: e };
  });

  return {
    action: 'granted', sessionId: session.id, productId, buyerRef, cohort,
    amountCents: session.amount_total, currency: session.currency || 'usd',
    grantCreated: grant.created, accountingCreated: entry.created,
  };
}

// Registered under both keys: async_payment_succeeded carries the same
// Checkout Session shape, and by the time it fires payment_status will
// already be 'paid', so it flows through the same grant+ledger logic.
const HANDLERS = {
  'checkout.session.completed': handleCheckoutSessionCompleted,
  'checkout.session.async_payment_succeeded': handleCheckoutSessionCompleted,
};

function processWebhookEvent(store, { rawBody, sigHeader, secret, zombieTimeoutMs = 60_000 }) {
  store.reclaimZombies(zombieTimeoutMs);

  try {
    verifyStripeSignature(rawBody, sigHeader, secret);
  } catch (err) {
    if (err instanceof SignatureVerificationError) {
      return { httpStatus: 400, body: { error: 'signature_verification_failed', message: err.message } };
    }
    throw err;
  }

  let eventObj;
  try { eventObj = JSON.parse(rawBody); }
  catch { return { httpStatus: 400, body: { error: 'invalid_json' } }; }
  if (!eventObj.id || !eventObj.type) return { httpStatus: 400, body: { error: 'missing_event_id_or_type' } };

  const { inserted, row } = store.insertEventReceived(eventObj.id, eventObj.type, rawBody);

  if (!inserted) {
    if (row.status === 'PROCESSED') {
      return { httpStatus: 200, body: { idempotent: true, result: JSON.parse(row.result || 'null') } };
    }
    if (row.status === 'PROCESSING') return { httpStatus: 200, body: { idempotent: true, inFlight: true } };
    if (row.status === 'FAILED_PERMANENT') return { httpStatus: 200, body: { idempotent: true, deadLettered: true } };
  }

  const claimToken = store.claimEvent(eventObj.id);
  if (!claimToken) return { httpStatus: 200, body: { idempotent: true, inFlight: true } };

  const handler = HANDLERS[eventObj.type];
  if (!handler) {
    store.commitEvent(eventObj.id, claimToken, { action: 'ignored_event_type' });
    return { httpStatus: 200, body: { ignored: true, type: eventObj.type } };
  }

  try {
    const result = handler(store, eventObj);
    store.commitEvent(eventObj.id, claimToken, result);
    return { httpStatus: 200, body: { ok: true, result } };
  } catch (err) {
    if (err instanceof PermanentEventError) {
      store.failEvent(eventObj.id, claimToken, err.message, false);
      console.error(`[DEAD-LETTER] event=${eventObj.id} type=${eventObj.type} reason="${err.message}" -- a customer may have paid without receiving access. Check /events.`);
      return { httpStatus: 200, body: { error: 'permanent_failure', message: err.message } };
    }
    store.failEvent(eventObj.id, claimToken, err.message, true);
    return { httpStatus: 500, body: { error: 'retryable_failure', message: err.message } };
  }
}

const PORT = process.env.PORT || 3000;
const STRIPE_WEBHOOK_SECRET = process.env.STRIPE_WEBHOOK_SECRET;
const ADMIN_API_KEY = process.env.ADMIN_API_KEY;

if (!ADMIN_API_KEY) {
  console.error('FATAL: ADMIN_API_KEY is not set.');
  process.exit(1);
}
if (!STRIPE_WEBHOOK_SECRET) {
  console.error('FATAL: STRIPE_WEBHOOK_SECRET is not set.');
  process.exit(1);
}

// DB_PATH must live on a mounted Railway volume, or the ledger is wiped
// on every redeploy. Railway auto-injects RAILWAY_VOLUME_MOUNT_PATH the
// moment a volume is actually attached, so check against that directly
// instead of just checking for an absolute path (an absolute path can
// still point at ephemeral disk if no volume is attached at all).
const DB_PATH = path.resolve(process.env.DB_PATH || 'wilforge.sqlite');
const RAILWAY_VOLUME_MOUNT_PATH = process.env.RAILWAY_VOLUME_MOUNT_PATH;

if (!RAILWAY_VOLUME_MOUNT_PATH) {
  console.warn(`WARNING: No Railway volume detected (RAILWAY_VOLUME_MOUNT_PATH is not set). DB_PATH="${DB_PATH}" is on ephemeral disk and will be wiped on every redeploy.`);
} else if (DB_PATH !== RAILWAY_VOLUME_MOUNT_PATH && !DB_PATH.startsWith(RAILWAY_VOLUME_MOUNT_PATH + path.sep)) {
  console.warn(`WARNING: A volume is mounted at "${RAILWAY_VOLUME_MOUNT_PATH}" but DB_PATH="${DB_PATH}" is outside it. Data will not persist across redeploys.`);
}

function requireAdminKey(req) {
  const provided = req.headers['x-admin-key'];
  if (!provided || provided.length !== ADMIN_API_KEY.length) return false;
  return crypto.timingSafeEqual(Buffer.from(provided), Buffer.from(ADMIN_API_KEY));
}

const store = new Store(DB_PATH);
const ZOMBIE_TIMEOUT_MS = Number(process.env.ZOMBIE_TIMEOUT_MS || 60_000);
const reaperHandle = setInterval(() => {
  const n = store.reclaimZombies(ZOMBIE_TIMEOUT_MS);
  if (n > 0) console.log(`[reaper] reclaimed ${n} stuck PROCESSING row(s)`);
}, Math.min(ZOMBIE_TIMEOUT_MS, 30_000));
reaperHandle.unref();

function readRawBody(req) {
  return new Promise((resolve, reject) => {
    const chunks = [];
    let size = 0;
    req.on('data', (c) => {
      size += c.length;
      if (size > 1_000_000) { reject(new Error('payload_too_large')); req.destroy(); return; }
      chunks.push(c);
    });
    req.on('end', () => resolve(Buffer.concat(chunks).toString('utf8')));
    req.on('error', reject);
  });
}

function sendJson(res, status, body) {
  const buf = Buffer.from(JSON.stringify(body));
  res.writeHead(status, { 'Content-Type': 'application/json', 'Content-Length': buf.length });
  res.end(buf);
}

const server = http.createServer(async (req, res) => {
  try {
    if (req.method === 'POST' && req.url === '/webhook') {
      const rawBody = await readRawBody(req);
      const sigHeader = req.headers['stripe-signature'];
      const { httpStatus, body } = processWebhookEvent(store, { rawBody, sigHeader, secret: STRIPE_WEBHOOK_SECRET });
      return sendJson(res, httpStatus, body);
    }
    if (req.method === 'GET' && req.url === '/health') {
      store.countsByStatus();
      return sendJson(res, 200, {
        ok: true,
        uptimeSec: process.uptime(),
        dbPath: DB_PATH,
        volumeMounted: Boolean(RAILWAY_VOLUME_MOUNT_PATH),
      });
    }
    if (req.method === 'GET' && req.url === '/revenue') {
      if (!requireAdminKey(req)) return sendJson(res, 401, { error: 'unauthorized' });
      return sendJson(res, 200, {
        revenueByCurrency: store.revenueByCurrency(),
        accessGrants: store.accessGrantCount(),
        eventsByStatus: store.countsByStatus(),
        deadLetter: store.deadLetterEvents(),
      });
    }
    if (req.method === 'GET' && req.url === '/events') {
      if (!requireAdminKey(req)) return sendJson(res, 401, { error: 'unauthorized' });
      return sendJson(res, 200, { recent: store.recentEvents(50) });
    }
    sendJson(res, 404, { error: 'not_found' });
  } catch (err) {
    console.error('Unhandled server error:', err);
    sendJson(res, 500, { error: 'internal_error' });
  }
});

server.listen(PORT, () => {
  console.log(`WILFORGE revenue webhook listening on :${PORT} (db=${DB_PATH})`);
});

function shutdown(signal) {
  server.close(() => {
    clearInterval(reaperHandle);
    store.close();
    process.exit(0);
  });
  setTimeout(() => process.exit(1), 10_000).unref();
}
process.on('SIGTERM', () => shutdown('SIGTERM'));
process.on('SIGINT', () => shutdown('SIGINT'));
