'use strict';
// Nx self-hosted remote cache (GET/PUT /v1/cache/{hash}) backed by the GitHub
// Actions cache service (Twirp v2 API). One cache entry per Nx hash, key nx-<hash>;
// the blob is Nx's tarball as-is. Prototype for benchmarking only.

const http = require('http');
const https = require('https');
const fs = require('fs');
const fsp = require('fs/promises');
const path = require('path');
const crypto = require('crypto');

const PORT = Number(process.env.NXRC_PORT || 37371);
const DIR = process.env.NXRC_DIR || path.join(process.env.RUNNER_TEMP || '/tmp', 'nxrc');
const TMP = path.join(DIR, 'tmp');
const BASE = process.env.ACTIONS_RESULTS_URL || process.env.ACTIONS_CACHE_URL || '';
const TOKEN = process.env.ACTIONS_RUNTIME_TOKEN || '';
const KEY_PREFIX = process.env.NXRC_KEY_PREFIX || 'nx-';
const VERSION = crypto.createHash('sha256').update('nx-remote-cache/v1').digest('hex');
const UPLOAD_CONCURRENCY = Number(process.env.NXRC_UPLOAD_CONCURRENCY || 8);
const MAX_UPLOAD_BYTES = Number(process.env.NXRC_MAX_UPLOAD_MB || 1024) * 1024 * 1024;
const TWIRP = '/twirp/github.actions.results.api.v1.CacheService/';

const agents = {
  'http:': new http.Agent({ keepAlive: true, maxSockets: 32 }),
  'https:': new https.Agent({ keepAlive: true, maxSockets: 32 }),
};

const known = new Set(); // hashes known to exist remotely (hit or uploaded by us)
const inflight = new Set(); // hashes accepted by PUT whose upload has not finished
const queue = [];
let active = 0;
const idleWaiters = [];

const stats = {
  get_hit: [], get_miss: [], get_error: [],
  put_accepted: 0, put_conflict_local: 0, put_conflict_remote: 0, put_bad_length: 0, put_too_large: 0, put_aborted: 0,
  upload_ok: [], upload_reserve_conflict: [], upload_error: [],
};

const now = () => Number(process.hrtime.bigint() / 1000000n);
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const log = (msg) => process.stdout.write(`${new Date().toISOString()} ${msg}\n`);
const tmpFile = (hash, kind) => path.join(TMP, `${hash}.${kind}.${process.pid}.${crypto.randomBytes(4).toString('hex')}`);

function request(urlStr, opts = {}) {
  const { method = 'GET', headers = {}, body, bodyFile, toFile, timeoutMs = 60000 } = opts;
  return new Promise((resolve, reject) => {
    const u = new URL(urlStr);
    const mod = u.protocol === 'https:' ? https : http;
    const req = mod.request(u, { method, headers, agent: agents[u.protocol], timeout: timeoutMs }, (res) => {
      if (toFile && res.statusCode === 200) {
        const out = fs.createWriteStream(toFile);
        let bytes = 0;
        res.on('data', (c) => { bytes += c.length; });
        res.on('error', reject);
        out.on('error', reject);
        out.on('finish', () => resolve({ status: res.statusCode, headers: res.headers, bytes, complete: res.complete }));
        res.pipe(out);
        return;
      }
      const chunks = [];
      res.on('data', (c) => chunks.push(c));
      res.on('error', reject);
      res.on('end', () => resolve({ status: res.statusCode, headers: res.headers, body: Buffer.concat(chunks) }));
    });
    req.on('timeout', () => req.destroy(new Error(`timeout after ${timeoutMs}ms`)));
    req.on('error', reject);
    if (bodyFile) {
      fs.createReadStream(bodyFile).on('error', reject).pipe(req);
    } else {
      req.end(body);
    }
  });
}

async function twirp(method, payload, attempts = 3) {
  const url = new URL(TWIRP + method, BASE).href;
  const body = Buffer.from(JSON.stringify(payload));
  let lastErr;
  for (let i = 1; i <= attempts; i++) {
    try {
      const r = await request(url, {
        method: 'POST',
        body,
        timeoutMs: 15000,
        headers: {
          'Content-Type': 'application/json',
          Accept: 'application/json',
          Authorization: `Bearer ${TOKEN}`,
          'Content-Length': body.length,
          'User-Agent': 'nx-remote-cache-prototype',
        },
      });
      const text = r.body.toString();
      if (r.status >= 500 || r.status === 429) throw new Error(`HTTP ${r.status}: ${text.slice(0, 200)}`);
      if (r.status !== 200) return { ok: false, httpStatus: r.status, message: text.slice(0, 300) };
      return { httpStatus: 200, ...JSON.parse(text) };
    } catch (e) {
      lastErr = e;
      if (i < attempts) await sleep(250 * i);
    }
  }
  throw new Error(`twirp ${method} failed after ${attempts} attempts: ${lastErr && lastErr.message}`);
}

async function lookup(hash) {
  const key = KEY_PREFIX + hash;
  const r = await twirp('GetCacheEntryDownloadURL', { key, version: VERSION, restore_keys: [] });
  const url = r.signed_download_url || r.signedDownloadUrl;
  const matched = r.matched_key || r.matchedKey || key;
  if (!r.ok || !url || matched !== key) return null;
  return url;
}

async function handleGet(hash, res) {
  const t0 = now();
  let url;
  try {
    url = await lookup(hash);
  } catch (e) {
    stats.get_error.push({ hash, ms: now() - t0, err: e.message });
    log(`GET ${hash} error lookup: ${e.message}`);
    res.writeHead(503).end();
    return;
  }
  const tLookup = now() - t0;
  if (!url) {
    stats.get_miss.push({ hash, lookup_ms: tLookup });
    log(`GET ${hash} miss lookup=${tLookup}ms`);
    res.writeHead(404).end();
    return;
  }
  const file = tmpFile(hash, 'get');
  try {
    const d = await request(url, { toFile: file, timeoutMs: 120000 });
    if (d.status !== 200) throw new Error(`download HTTP ${d.status}`);
    const expected = d.headers['content-length'];
    if (!d.complete || (expected !== undefined && Number(expected) !== d.bytes)) {
      throw new Error(`truncated download ${d.bytes}/${expected}`);
    }
    const tXfer = now() - t0 - tLookup;
    known.add(hash);
    res.writeHead(200, { 'Content-Type': 'application/octet-stream', 'Content-Length': d.bytes });
    await new Promise((resolve) => {
      const rs = fs.createReadStream(file);
      rs.on('error', () => { res.destroy(); resolve(); });
      res.on('close', resolve);
      rs.pipe(res);
    });
    const total = now() - t0;
    stats.get_hit.push({ hash, lookup_ms: tLookup, xfer_ms: tXfer, total_ms: total, bytes: d.bytes });
    log(`GET ${hash} hit lookup=${tLookup}ms download=${tXfer}ms total=${total}ms bytes=${d.bytes}`);
  } catch (e) {
    stats.get_error.push({ hash, ms: now() - t0, err: e.message });
    log(`GET ${hash} error download: ${e.message}`);
    if (!res.headersSent) res.writeHead(503).end();
    else res.destroy();
  } finally {
    fsp.rm(file, { force: true }).catch(() => {});
  }
}

function receiveBody(req, file) {
  return new Promise((resolve) => {
    const out = fs.createWriteStream(file);
    let bytes = 0;
    let failed = false;
    const fail = () => { if (!failed) { failed = true; out.destroy(); resolve({ bytes, ok: false }); } };
    req.on('data', (c) => { bytes += c.length; });
    req.on('aborted', fail);
    req.on('error', fail);
    out.on('error', fail);
    out.on('finish', () => { if (!failed) resolve({ bytes, ok: req.complete }); });
    req.pipe(out);
  });
}

async function handlePut(hash, req, res) {
  const t0 = now();
  const expected = Number(req.headers['content-length']);
  if (!Number.isFinite(expected)) {
    res.writeHead(411).end('Content-Length required');
    return;
  }
  if (known.has(hash) || inflight.has(hash)) {
    stats.put_conflict_local++;
    req.resume();
    log(`PUT ${hash} 409 (already known locally)`);
    res.writeHead(409).end();
    return;
  }
  const file = tmpFile(hash, 'put');
  const body = await receiveBody(req, file);
  if (!body.ok || body.bytes !== expected) {
    await fsp.rm(file, { force: true });
    if (!body.ok) stats.put_aborted++;
    else stats.put_bad_length++;
    log(`PUT ${hash} rejected: received ${body.bytes}/${expected} bytes ok=${body.ok}`);
    if (!res.destroyed) res.writeHead(400).end('incomplete body');
    return;
  }
  if (body.bytes > MAX_UPLOAD_BYTES) {
    await fsp.rm(file, { force: true });
    stats.put_too_large++;
    log(`PUT ${hash} 403 too large (${body.bytes} bytes)`);
    res.writeHead(403).end('artifact larger than prototype limit');
    return;
  }
  let exists = false;
  try {
    exists = !!(await lookup(hash));
  } catch (e) {
    log(`PUT ${hash} lookup error (continuing): ${e.message}`);
  }
  if (exists) {
    known.add(hash);
    stats.put_conflict_remote++;
    await fsp.rm(file, { force: true });
    log(`PUT ${hash} 409 (exists remotely) lookup=${now() - t0}ms`);
    res.writeHead(409).end();
    return;
  }
  inflight.add(hash);
  stats.put_accepted++;
  res.writeHead(200).end();
  log(`PUT ${hash} accepted bytes=${body.bytes} recv+lookup=${now() - t0}ms`);
  enqueue(() => upload(hash, file, body.bytes));
}

async function upload(hash, file, size) {
  const key = KEY_PREFIX + hash;
  const t0 = now();
  const rec = { hash, bytes: size };
  try {
    const c = await twirp('CreateCacheEntry', { key, version: VERSION });
    rec.create_ms = now() - t0;
    const signed = c.signed_upload_url || c.signedUploadUrl;
    if (!c.ok || !signed) {
      rec.message = c.message || `ok=${c.ok} http=${c.httpStatus}`;
      stats.upload_reserve_conflict.push(rec);
      log(`UPLOAD ${hash} reserve rejected create=${rec.create_ms}ms: ${rec.message}`);
      return;
    }
    const t1 = now();
    const u = await request(signed, {
      method: 'PUT',
      bodyFile: file,
      timeoutMs: 600000,
      headers: { 'Content-Type': 'application/octet-stream', 'Content-Length': size, 'x-ms-blob-type': 'BlockBlob' },
    });
    rec.put_ms = now() - t1;
    if (u.status < 200 || u.status >= 300) throw new Error(`blob PUT HTTP ${u.status}: ${u.body.toString().slice(0, 200)}`);
    const t2 = now();
    const f = await twirp('FinalizeCacheEntryUpload', { key, version: VERSION, size_bytes: String(size) });
    rec.finalize_ms = now() - t2;
    if (!f.ok) throw new Error(`finalize not ok: http=${f.httpStatus} ${f.message || ''}`);
    rec.total_ms = now() - t0;
    known.add(hash);
    stats.upload_ok.push(rec);
    log(`UPLOAD ${hash} ok create=${rec.create_ms}ms put=${rec.put_ms}ms finalize=${rec.finalize_ms}ms bytes=${size}`);
  } catch (e) {
    rec.err = e.message;
    rec.total_ms = now() - t0;
    stats.upload_error.push(rec);
    log(`UPLOAD ${hash} error after ${rec.total_ms}ms: ${e.message}`);
  } finally {
    inflight.delete(hash);
    fsp.rm(file, { force: true }).catch(() => {});
  }
}

function enqueue(job) {
  queue.push(job);
  pump();
}

function pump() {
  while (active < UPLOAD_CONCURRENCY && queue.length) {
    const job = queue.shift();
    active++;
    job().finally(() => {
      active--;
      pump();
      if (!active && !queue.length) idleWaiters.splice(0).forEach((w) => w());
    });
  }
}

function pct(values, p) {
  if (!values.length) return null;
  const s = [...values].sort((a, b) => a - b);
  return s[Math.min(s.length - 1, Math.ceil((p / 100) * s.length) - 1)];
}

function dist(values) {
  return { n: values.length, p50: pct(values, 50), p95: pct(values, 95), max: values.length ? Math.max(...values) : null };
}

function summary() {
  const sum = (a, f) => a.reduce((t, x) => t + (x[f] || 0), 0);
  return {
    get_hit: stats.get_hit.length,
    get_miss: stats.get_miss.length,
    get_error: stats.get_error.length,
    get_hit_total_ms: dist(stats.get_hit.map((x) => x.total_ms)),
    get_hit_lookup_ms: dist(stats.get_hit.map((x) => x.lookup_ms)),
    get_hit_download_ms: dist(stats.get_hit.map((x) => x.xfer_ms)),
    get_miss_lookup_ms: dist(stats.get_miss.map((x) => x.lookup_ms)),
    get_hit_bytes: sum(stats.get_hit, 'bytes'),
    put_accepted: stats.put_accepted,
    put_conflict_local: stats.put_conflict_local,
    put_conflict_remote: stats.put_conflict_remote,
    put_bad_length: stats.put_bad_length,
    put_aborted: stats.put_aborted,
    put_too_large: stats.put_too_large,
    upload_ok: stats.upload_ok.length,
    upload_reserve_conflict: stats.upload_reserve_conflict.length,
    upload_error: stats.upload_error.length,
    upload_total_ms: dist(stats.upload_ok.map((x) => x.total_ms)),
    upload_bytes: sum(stats.upload_ok, 'bytes'),
    pending: active + queue.length,
    errors: [...stats.get_error, ...stats.upload_error].slice(0, 10),
  };
}

async function drain(timeoutMs) {
  const t0 = now();
  if (active || queue.length) {
    await Promise.race([new Promise((r) => idleWaiters.push(r)), sleep(timeoutMs)]);
  }
  return { drain_ms: now() - t0, ...summary() };
}

async function probe() {
  const t0 = now();
  try {
    const r = await twirp('GetCacheEntryDownloadURL', { key: `${KEY_PREFIX}probe-${crypto.randomUUID()}`, version: VERSION, restore_keys: [] }, 1);
    return { ok: r.httpStatus === 200, http: r.httpStatus, ms: now() - t0, message: r.message };
  } catch (e) {
    return { ok: false, ms: now() - t0, error: e.message };
  }
}

const server = http.createServer(async (req, res) => {
  try {
    const url = new URL(req.url, 'http://localhost');
    const m = /^\/v1\/cache\/([A-Za-z0-9_.-]+)$/.exec(url.pathname);
    if (m && req.method === 'GET') return await handleGet(m[1], res);
    if (m && req.method === 'PUT') return await handlePut(m[1], req, res);
    if (url.pathname === '/_nxrc/health') {
      const p = await probe();
      res.writeHead(p.ok ? 200 : 503, { 'Content-Type': 'application/json' });
      return res.end(JSON.stringify({ base: BASE ? new URL(BASE).origin : '', token: TOKEN ? 'set' : 'missing', probe: p }));
    }
    if (url.pathname === '/_nxrc/drain') {
      const out = await drain(Number(url.searchParams.get('timeout') || 240) * 1000);
      res.writeHead(200, { 'Content-Type': 'application/json' });
      return res.end(JSON.stringify(out));
    }
    res.writeHead(404).end();
  } catch (e) {
    log(`handler error ${req.method} ${req.url}: ${e.stack || e.message}`);
    if (!res.headersSent) res.writeHead(500).end();
  }
});

fs.mkdirSync(TMP, { recursive: true });
server.keepAliveTimeout = 65000;
server.listen(PORT, '127.0.0.1', () => {
  log(`nx remote cache listening on 127.0.0.1:${PORT} base=${BASE ? new URL(BASE).origin : '(unset)'} token=${TOKEN ? 'set' : 'missing'} version=${VERSION.slice(0, 12)}`);
});
