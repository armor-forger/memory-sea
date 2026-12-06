#!/usr/bin/env node
'use strict';
/*
 * sync.cjs — 插件内置的增量同步器：把本机 DSH 新会话/新增事件同步到记忆中心。
 *
 * 这是 APCA/tools/sync_dsh_sessions.cjs 的插件内版本（同一套解码/映射/契约/重试），
 * 由 apca-memory-inject 插件在 turn 收尾后静默 spawn，用户无需配置脚本路径：
 *   - 默认 node = process.execPath（DSH 跑在 Electron 下，配合 ELECTRON_RUN_AS_NODE=1）；
 *   - 默认脚本 = 本文件（插件目录下 sync.cjs，开发树与 profile 安装副本通用）。
 *
 * 运行位置无关的路径推导（全部可用 CLI/env 覆盖）：
 *   - 令牌：%LOCALAPPDATA%\apca\ingest.token
 *   - 状态：%LOCALAPPDATA%\apca\sync_state.json（原子写；旧版在 APCA/tmp/ 下）
 *   - 播种：$APCA_APP_ROOT/APCA/tmp/import_state.json →
 *           %LOCALAPPDATA%\apca\import_state.json；都找不到时不重放历史：
 *           新会话从 0 开始，已有会话先查服务端 /ingest/v2/state 兜底水位。
 *   - DSH_HOME：env.DSH_HOME 或 %USERPROFILE%\.dsh；会话根 <DSH_HOME>/sessions。
 *   - APP 根：env.APCA_APP_ROOT；开发树（插件目录的父目录名 APCA）可自动推导。
 *
 * 目标：默认 http://127.0.0.1:8080（Bearer），source_id 固定 dsh:local。
 *   POST /ingest/v2/batch   {schema, source, sid, from_seq, through_seq, expected_through, events[]}
 *   POST /ingest/v2/flush?sid=...   把尾窗投影成 L2 切片
 *   GET  /ingest/v2/state?source_id=&sid=   服务端水位（唯一权威）
 *   GET  /health                    免令牌探活
 *
 * 增量规则：
 *   - 每会话只发 through_seq 之后的事件；新会话从 0 开始（seq 必须从 0 连续）。
 *   - 每批 ≤100 事件且 seq 连续；尽量切在 turn/end 后面（利于切片闭合）。
 *   - 本地出现 seq 缺口时：只发连续前缀，然后停止该会话并记 failed（GAP at N）。
 *   - 会话有新事件才发；有发送才 flush；单会话失败记录后继续跑其它会话。
 *
 * 状态：schema apca.sync.dsh/1，记录每会话 file/file_bytes/file_mtime/last_seq/
 *   through_seq/计数/status，外加 runs 最近若干次运行摘要（只有计数，不落正文）。
 *
 * 令牌只读进内存，绝不出现在日志/错误里；日志只有 sid 短哈希/计数/状态码。
 * 安全：只把数据发往部署的 ingest 地址，不涉及任何外部服务。
 *
 * 用法（插件会自动调用；手动调试见下）：
 *   node sync.cjs                          # --once（默认）真实同步一次
 *   node sync.cjs --dry-run                # 只解码+算增量，不联网、不改状态
 *   node sync.cjs --max-seconds=100
 *   （可选覆盖）--base=... --state=... --token-file=... --root=... --import-state=...
 */
const fs = require('fs');
const path = require('path');
const os = require('os');
const zlib = require('zlib');
const http = require('http');
const crypto = require('crypto');

const ZSTD_MAGIC = 0xFD2FB528;
const API_SCHEMA = 'apca.ingest.v2/1';
const STATE_SCHEMA = 'apca.sync.dsh/1';
const IMPORT_STATE_SCHEMA = 'apca.import.dsh/1';
const SOURCE_ID = 'dsh:local';
const SOURCE = {
  source_id: SOURCE_ID,
  framework: 'dsh',
  version: '0.1.0',
  format_version: 'session.v4',
  adapter: 'apca-memory-inject/sync.cjs/1',
};
const SCOPE_ID = 'private';
const LEVEL = 'fact';
const MAX_BATCH_EVENTS = 100;            // 硬约束：每批 ≤100 事件
const MAX_BATCH_BYTES = 1.0 * 1024 * 1024;
const HTTP_TIMEOUT_MS = 20000;           // 单请求别拖太久
const DEFAULT_MAX_SECONDS = 100;         // 单次运行时间预算，0 = 不限
const MAX_RUNS_KEPT = 200;

// ---------------------------------------------------------------- path 推导
const SCRIPT_DIR = __dirname;
const LOCALAPPDATA = (process.env.LOCALAPPDATA || '').trim()
  || path.join(os.homedir(), 'AppData', 'Local');
const APCA_LOCAL_DIR = path.join(LOCALAPPDATA, 'apca');

/** APP 根（含 APCA/ 子目录）：env.APCA_APP_ROOT 优先；开发树可自动推导。 */
function resolveAppRoot() {
  const envRoot = (process.env.APCA_APP_ROOT || '').trim();
  if (envRoot) return path.resolve(envRoot);
  const parent = path.resolve(SCRIPT_DIR, '..');
  if (path.basename(parent).toLowerCase() === 'apca') return path.resolve(parent, '..');
  return '';
}
const APP_ROOT = resolveAppRoot();
const DEFAULT_STATE = path.join(APCA_LOCAL_DIR, 'sync_state.json');
const IMPORT_STATE_CANDIDATES = [
  ...(APP_ROOT ? [path.join(APP_ROOT, 'APCA', 'tmp', 'import_state.json')] : []),
  path.join(APCA_LOCAL_DIR, 'import_state.json'),
];
const DEFAULT_IMPORT_STATE = IMPORT_STATE_CANDIDATES.find((p) => fs.existsSync(p))
  || IMPORT_STATE_CANDIDATES[0];
const DEFAULT_DSH_HOME = (process.env.DSH_HOME || '').trim()
  || path.join(os.homedir(), '.dsh');
const DEFAULT_ROOT = path.join(DEFAULT_DSH_HOME, 'sessions');
const DEFAULT_BASE = 'http://127.0.0.1:8080';
const DEFAULT_TOKEN_FILE = path.join(APCA_LOCAL_DIR, 'ingest.token');

let ACTIVE_LOCK = null; // 当前进程持有的锁文件路径（异常退出时清掉）

// ---------------------------------------------------------------- utils
function log(msg) { process.stdout.write(msg + '\n'); }
function logErr(msg) { process.stderr.write(msg + '\n'); }
function sleep(ms) { return new Promise((r) => setTimeout(r, ms)); }
function nowIso() { return new Date().toISOString(); }
function sha1(s) { return crypto.createHash('sha1').update(s).digest('hex'); }
function shortSid(sid) { return sha1(String(sid)).slice(0, 8); } // 日志只用短哈希，不落 sid 全量
function isObj(v) { return v !== null && typeof v === 'object'; }
function asArray(v) { return Array.isArray(v) ? v : null; }
function normPath(p) { return String(p).replace(/\\/g, '/'); }
function pathKey(p) { return normPath(p).toLowerCase(); }

// ---------------------------------------------------------------- zstd frame scan（与 import 工具同实现）
/** 返回到第一个错误/截断为止的帧表；不抛错（活动会话尾部常见半帧）。 */
function scanFrames(buffer) {
  const frames = [];
  let offset = 0;
  let error = null;
  try {
    while (offset < buffer.length) {
      const start = offset;
      if (buffer.length - offset < 4) throw new Error('torn header');
      if (buffer.readUInt32LE(offset) !== ZSTD_MAGIC) throw new Error('bad magic');
      offset += 4;
      if (offset === buffer.length) throw new Error('torn descriptor');
      const descriptor = buffer.readUInt8(offset);
      offset += 1;
      if ((descriptor & 0x18) !== 0) throw new Error('reserved frame-header bit');
      const contentSizeFlag = descriptor >>> 6;
      const singleSegment = (descriptor & 0x20) !== 0;
      const checksum = (descriptor & 0x04) !== 0;
      const dictionaryFlag = descriptor & 0x03;
      const dictionaryBytes = dictionaryFlag === 3 ? 4 : dictionaryFlag;
      const contentSizeBytes = contentSizeFlag === 0 ? (singleSegment ? 1 : 0) : 1 << contentSizeFlag;
      const remainingHeaderBytes = (singleSegment ? 0 : 1) + dictionaryBytes + contentSizeBytes;
      if (buffer.length - offset < remainingHeaderBytes) throw new Error('torn frame header');
      offset += remainingHeaderBytes;
      for (;;) {
        if (buffer.length - offset < 3) throw new Error('torn block header');
        const blockHeader = buffer.readUIntLE(offset, 3);
        offset += 3;
        const lastBlock = (blockHeader & 1) !== 0;
        const blockType = (blockHeader >>> 1) & 0x03;
        const blockSize = blockHeader >>> 3;
        if (blockType === 0x03) throw new Error('reserved block type');
        const payloadBytes = blockType === 0x01 ? 1 : blockSize;
        if (buffer.length - offset < payloadBytes) throw new Error('torn block');
        offset += payloadBytes;
        if (lastBlock) break;
      }
      if (checksum) {
        if (buffer.length - offset < 4) throw new Error('torn checksum');
        offset += 4;
      }
      frames.push({ start, end: offset });
    }
  } catch (e) {
    error = e.message;
  }
  return { frames, error, truncated: Boolean(error) };
}

/** 解码一个会话文件 → {header, events(连续前缀), gapAt, ...}，不保留任何正文日志。 */
function decodeSession(file) {
  const buf = fs.readFileSync(file);
  const scan = scanFrames(buf);
  const parts = [];
  let badFrames = 0;
  for (const f of scan.frames) {
    try {
      parts.push(zlib.zstdDecompressSync(buf.subarray(f.start, f.end)));
    } catch (e) {
      badFrames += 1;
    }
  }
  const text = Buffer.concat(parts).toString('utf8');
  const lines = text.split('\n');
  const parsed = [];
  let badLines = 0;
  for (let i = 0; i < lines.length; i++) {
    const line = lines[i].trim();
    if (!line) continue;
    try {
      parsed.push(JSON.parse(line));
    } catch (e) {
      badLines += 1; // 活动文件尾部半行/半帧是常态，只计数
    }
  }
  let header = null;
  for (const ev of parsed) {
    if (ev && ev.type === 'session' && typeof ev.id === 'string') { header = ev; break; }
  }
  const events = parsed.filter((e) => e && Number.isInteger(e.seq) && e.seq >= 0);
  const bySeq = new Map();
  for (const ev of events) if (!bySeq.has(ev.seq)) bySeq.set(ev.seq, ev);
  const sorted = [...bySeq.values()].sort((a, b) => a.seq - b.seq);
  let prefixLen = 0;
  let gapAt = null;
  while (prefixLen < sorted.length && sorted[prefixLen].seq === prefixLen) prefixLen += 1;
  if (prefixLen < sorted.length) gapAt = sorted[prefixLen].seq;
  return {
    file,
    header,
    eventCount: sorted.length,
    events: sorted.slice(0, prefixLen),
    gapAt,
    badLines,
    badFrames,
    truncated: scan.truncated,
    bytes: buf.length,
  };
}

// ---------------------------------------------------------------- mapping（与 import 工具一致：只入 L1，不保留工具/思考正文）
const CONTENT_BLOCK_KINDS = {
  text: 'text',
  reasoning: 'reasoning',
  'tool-call': 'tool_call',
  image: 'other',
  file: 'other',
  'tool-addition': 'other',
  'tool-removal': 'other',
};

function textOf(block) {
  if (typeof block.text === 'string') return block.text;
  if (typeof block.content === 'string') return block.content;
  if (typeof block.value === 'string') return block.value;
  return '';
}

function nameOf(block) {
  if (typeof block.name === 'string') return block.name;
  if (typeof block.toolName === 'string') return block.toolName;
  if (block.tool && typeof block.tool.name === 'string') return block.tool.name;
  return null;
}

function mapEvent(ev) {
  const type = ev.type;
  const data = isObj(ev.data) ? ev.data : {};
  const out = {
    seq: ev.seq,
    ts_ms: Number.isInteger(ev.time) ? ev.time : 0,
    type,
    blocks: [],
    scope_id: SCOPE_ID,
    level: LEVEL,
  };

  if (type === 'tool/call') {
    const name = typeof data.name === 'string' ? data.name : null;
    out.blocks = [name ? { kind: 'tool_call', name } : { kind: 'tool_call' }];
    if (name) out.tool_name = name;
  } else if (type === 'tool/result') {
    out.blocks = [{ kind: 'tool_result' }];
  } else {
    let content = asArray(data.content);
    if (!content && isObj(data.message)) content = asArray(data.message.content);
    if (!content && isObj(data.summary) && asArray(data.summary.content)) content = asArray(data.summary.content);
    if (!content && typeof data.summary === 'string') content = [{ type: 'text', text: data.summary }];
    if (content) {
      for (const block of content) {
        if (!isObj(block)) continue;
        const kind = CONTENT_BLOCK_KINDS[block.type] || 'other';
        if (kind === 'text') {
          out.blocks.push({ kind: 'text', text: textOf(block) });
        } else if (kind === 'tool_call') {
          const name = nameOf(block);
          out.blocks.push(name ? { kind: 'tool_call', name } : { kind: 'tool_call' });
        } else {
          out.blocks.push({ kind });
        }
      }
    }
    if (type === 'user/message' && isObj(data.source) && typeof data.source.kind === 'string') {
      out.source_kind = data.source.kind;
    }
    if (type === 'turn/end' && isObj(data.reason) && typeof data.reason.kind === 'string') {
      out.reason_kind = data.reason.kind;
    }
  }

  if (typeof ev.surfaceOp === 'string' || isObj(ev.surfaceOp)) out.surface_op = ev.surfaceOp;
  if (Array.isArray(ev.sourceEventSeqs) && ev.sourceEventSeqs.every((n) => Number.isInteger(n))) {
    out.source_seqs = ev.sourceEventSeqs;
  }
  return out;
}

// ---------------------------------------------------------------- HTTP
function makeHttp(baseUrl) {
  const u = new URL(baseUrl);
  const agent = new http.Agent({ keepAlive: true, maxSockets: 1 });
  function request(method, urlPath, bodyObj, token, timeoutMs = HTTP_TIMEOUT_MS) {
    return new Promise((resolve, reject) => {
      const body = bodyObj === undefined ? null : Buffer.from(JSON.stringify(bodyObj), 'utf8');
      const headers = {};
      if (token) headers.Authorization = 'Bearer ' + token;
      if (body) { headers['Content-Type'] = 'application/json'; headers['Content-Length'] = body.length; }
      const req = http.request(
        { host: u.hostname, port: u.port || 80, method, path: urlPath, headers, agent, timeout: timeoutMs },
        (res) => {
          const chunks = [];
          res.on('data', (c) => chunks.push(c));
          res.on('end', () => {
            const raw = Buffer.concat(chunks).toString('utf8');
            let json = null;
            try { json = raw ? JSON.parse(raw) : null; } catch (e) { /* keep raw */ }
            resolve({ status: res.statusCode, json, rawBytes: raw.length });
          });
        }
      );
      req.on('timeout', () => req.destroy(new Error('timeout')));
      req.on('error', (e) => reject(e));
      if (body) req.write(body);
      req.end();
    });
  }
  return { request, close: () => agent.destroy() };
}

/** 网络错误 / 429 / 503 重试 3 次（共 4 次尝试），退避 0.6s/1.8s/4.0s。 */
async function callWithRetry(fn, attempts = 4) {
  const backoff = [0, 600, 1800, 4000];
  let last = null;
  for (let i = 0; i < attempts; i++) {
    if (backoff[i]) await sleep(backoff[i]);
    try {
      const res = await fn();
      if (res.status === 429 || res.status === 503) { last = res; continue; }
      return res;
    } catch (e) {
      last = e;
    }
  }
  if (last instanceof Error) throw last;
  return last;
}

function enc(s) { return encodeURIComponent(s); }

// ---------------------------------------------------------------- state
function emptyState() {
  return { schema: STATE_SCHEMA, seeded_at: null, seeded_from: null, updated_at: null, sessions: {}, runs: [] };
}

function loadState(file) {
  if (!fs.existsSync(file)) return emptyState();
  const st = JSON.parse(fs.readFileSync(file, 'utf8'));
  if (!st.sessions || typeof st.sessions !== 'object') st.sessions = {};
  if (!Array.isArray(st.runs)) st.runs = [];
  st.schema = STATE_SCHEMA;
  return st;
}

function saveState(file, state) {
  state.updated_at = nowIso();
  if (state.runs.length > MAX_RUNS_KEPT) state.runs = state.runs.slice(-MAX_RUNS_KEPT);
  const dir = path.dirname(file);
  fs.mkdirSync(dir, { recursive: true });
  const tmp = path.join(dir, '.sync_state.' + process.pid + '.tmp');
  const fd = fs.openSync(tmp, 'w');
  try {
    fs.writeSync(fd, JSON.stringify(state, null, 2), null, 'utf8');
    fs.fsyncSync(fd);
  } finally {
    fs.closeSync(fd);
  }
  fs.renameSync(tmp, file);
}

/** 首次运行：从 import_state.json 的 sessions 按 sid 取 through_seq 做水位种子。 */
function seedFromImport(state, importFile) {
  const imp = JSON.parse(fs.readFileSync(importFile, 'utf8'));
  if (imp.schema !== IMPORT_STATE_SCHEMA) throw new Error('import state schema mismatch: ' + imp.schema);
  const sessions = imp.sessions && typeof imp.sessions === 'object' ? imp.sessions : {};
  let seeded = 0;
  for (const [sid, rec] of Object.entries(sessions)) {
    if (!rec || typeof rec !== 'object') continue;
    state.sessions[sid] = {
      file: normPath(rec.file || ''),
      file_bytes: Number.isInteger(rec.file_bytes) ? rec.file_bytes : 0,
      file_mtime: 0,
      last_seq: Number.isInteger(rec.last_seq) ? rec.last_seq : 0,
      through_seq: Number.isInteger(rec.through_seq) ? rec.through_seq : -1,
      accepted: rec.accepted || 0,
      duplicates: rec.duplicates || 0,
      slices: rec.slices || 0,
      turns_projected: rec.turns_projected || 0,
      status: 'seeded:' + String(rec.status || 'unknown'),
      error: null,
      updated_at: nowIso(),
    };
    seeded += 1;
  }
  state.seeded_at = nowIso();
  state.seeded_from = normPath(importFile);
  log(`[seed] from import_state sessions=${seeded} seeded_at=${state.seeded_at}`);
  return seeded;
}

// ---------------------------------------------------------------- discovery / sid
function findSessionFiles(root) {
  const out = [];
  (function walk(dir) {
    let entries;
    try { entries = fs.readdirSync(dir, { withFileTypes: true }); } catch (e) { return; }
    for (const ent of entries) {
      const p = path.join(dir, ent.name);
      if (ent.isDirectory()) walk(p);
      else if (ent.name === 'session.v4.jsonl.zstd') out.push(p);
    }
  })(root);
  out.sort();
  return out;
}

/** 与 import 工具同规则：header.id 优先、其次目录名；冲突加路径短哈希。 */
function computeSid(decoded, usedSids, fileSidMap) {
  const key = pathKey(decoded.file);
  const known = fileSidMap.get(key);
  if (known) return known;
  const id = decoded.header && typeof decoded.header.id === 'string' ? decoded.header.id : null;
  const dirName = path.basename(path.dirname(decoded.file));
  const rel = normPath(path.relative(DEFAULT_ROOT, decoded.file));
  let base = 'dsh:' + (id || dirName);
  if (!id) base = 'dsh:file:' + sha1(rel).slice(0, 12); // 空/无 header 的会话
  if (usedSids.has(base)) base = base + ':' + sha1(rel).slice(0, 8);
  return base;
}

function evBytes(ev) { return Buffer.byteLength(JSON.stringify(ev), 'utf8'); }

/**
 * 从 idx 起选一批（≤maxBatchEvents），并尽量切在 turn/end 之后。
 * 严格不突破 100 事件上限（增量同步以稳为先）。
 */
function pickBatch(apiEvents, idx, maxBatchEvents) {
  const n = apiEvents.length;
  let bytes = 0;
  let limit = idx;
  for (let i = idx; i < n && i - idx < maxBatchEvents; i++) {
    const size = evBytes(apiEvents[i]);
    if (i > idx && bytes + size > MAX_BATCH_BYTES) break;
    bytes += size;
    limit = i + 1;
  }
  if (limit === idx) { limit = idx + 1; bytes = evBytes(apiEvents[idx]); }
  let cut = limit;
  for (let i = limit - 1; i > idx; i--) {
    if (apiEvents[i].type === 'turn/end') { cut = i + 1; break; }
  }
  return { batch: apiEvents.slice(idx, cut), bytes };
}

// ---------------------------------------------------------------- run lock（插件按 turn/end 触发时防并发重叠）
function lockPathFor(stateFile) { return stateFile + '.lock'; }

function pidAlive(pid) {
  if (!Number.isInteger(pid)) return false;
  try { process.kill(pid, 0); return true; } catch (e) { return e.code === 'EPERM'; }
}

/** 拿不到锁返回 false（另一个 run 正在跑）；陈旧锁（>300s 或 pid 不在）自动清理后重试一次。 */
function acquireLock(lockFile, retried) {
  try {
    const fd = fs.openSync(lockFile, 'wx');
    try { fs.writeSync(fd, JSON.stringify({ pid: process.pid, at: nowIso() })); } finally { fs.closeSync(fd); }
    return true;
  } catch (e) {
    if (e.code !== 'EEXIST') return true; // 权限等异常：不阻塞主流程
  }
  let stale = false;
  try {
    const st = fs.statSync(lockFile);
    const ageS = (Date.now() - st.mtimeMs) / 1000;
    let info = null;
    try { info = JSON.parse(fs.readFileSync(lockFile, 'utf8')); } catch (e2) { info = null; }
    stale = ageS > 300 || !info || !pidAlive(Number(info.pid));
  } catch (e) {
    stale = true;
  }
  if (!stale || retried) return false;
  try { fs.unlinkSync(lockFile); } catch (e) { return false; }
  return acquireLock(lockFile, true);
}

function releaseLock(lockFile) {
  try { fs.unlinkSync(lockFile); } catch (e) { /* ignore */ }
}

// ---------------------------------------------------------------- server watermark
async function getServerThrough(ctx, sid) {
  const res = await callWithRetry(
    () => ctx.http.request('GET', '/ingest/v2/state?source_id=' + enc(SOURCE_ID) + '&sid=' + enc(sid), undefined, ctx.token)
  );
  if (res.status === 200 && res.json && res.json.ok && Number.isInteger(res.json.through_seq)) return res.json.through_seq;
  throw new Error('STATE_HTTP_' + res.status);
}

// ---------------------------------------------------------------- sync one session
/**
 * 返回 {sent, accepted, duplicates, slices, through, status, error, flushOk}
 * fatal 单会话错误不影响其它会话。
 */
async function syncSession(ctx, sid, rec, decoded) {
  const srec = rec;
  const apiEvents = decoded.events.map(mapEvent);
  const lastSeq = apiEvents.length ? apiEvents[apiEvents.length - 1].seq : -1;
  let through = Number.isInteger(srec.through_seq) ? srec.through_seq : -1;
  let sent = 0;
  let accepted = 0;
  let duplicates = 0;
  let slices = 0;
  let fatal = null;
  let resyncs = 0;
  let batches = 0;

  while (through + 1 < apiEvents.length) {
    let idx = through + 1; // events 是 0..N 连续前缀，idx === seq
    if (apiEvents[idx].seq !== through + 1) { // 理论上不可能，兜底查服务端
      resyncs += 1;
      if (resyncs > 3) { fatal = 'LOCAL_GAP'; break; }
      try { through = await getServerThrough(ctx, sid); } catch (e) { fatal = 'STATE_UNREACHABLE'; break; }
      srec.through_seq = through;
      continue;
    }
    const picked = pickBatch(apiEvents, idx, ctx.maxBatchEvents);
    const batch = picked.batch;
    const fromSeq = batch[0].seq;
    const throughSeq = batch[batch.length - 1].seq;
    if (fromSeq !== through + 1) { fatal = 'LOCAL_GAP'; break; }
    const payload = {
      schema: API_SCHEMA,
      source: SOURCE,
      sid,
      from_seq: fromSeq,
      through_seq: throughSeq,
      expected_through: through,
      events: batch,
    };
    let res;
    try {
      res = await callWithRetry(() => ctx.http.request('POST', '/ingest/v2/batch', payload, ctx.token));
    } catch (e) {
      fatal = 'HTTP_ERROR';
      break;
    }
    if (res.status === 200 && res.json && res.json.ok) {
      accepted += Number(res.json.accepted || 0);
      duplicates += Number(res.json.duplicates || 0);
      slices += Number(res.json.slices || 0);
      through = Number(res.json.through_seq);
      sent += batch.length;
      batches += 1;
      srec.through_seq = through;
      saveState(ctx.stateFile, ctx.state); // 每批落盘，进程被杀也能续
      continue;
    }
    const code = (res.json && (res.json.error || res.json.code)) || ('HTTP_' + res.status);
    if (code === 'GAP' || code === 'STALE_WATERMARK') {
      resyncs += 1;
      if (resyncs > 3) { fatal = code + '_RESYNC_EXCEEDED'; break; }
      try { through = await getServerThrough(ctx, sid); } catch (e) { fatal = 'STATE_UNREACHABLE'; break; }
      srec.through_seq = through;
      continue;
    }
    fatal = String(code);
    break;
  }

  // 有发送才 flush（尾窗投影成 L2 切片）；没发送时 flush 无意义且浪费
  let flushOk = true;
  let flushSlices = 0;
  let flushTurns = 0;
  if (!fatal && sent > 0) {
    flushOk = false;
    for (let attempt = 0; attempt < 3; attempt++) {
      try {
        const res = await ctx.http.request('POST', '/ingest/v2/flush?sid=' + enc(sid), undefined, ctx.token);
        if (res.status === 200 && res.json && res.json.ok) {
          flushSlices = Number(res.json.slices || 0);
          flushTurns = Number(res.json.turns_projected || 0);
          flushOk = true;
          break;
        }
      } catch (e) { /* retry */ }
      await sleep(800 * (attempt + 1));
    }
  }

  srec.through_seq = through;
  srec.last_seq = lastSeq;
  // 延迟观测：最后一个已同步事件的发生时间（ms），配合 updated_at 量端到端延迟
  const lastSynced = through >= 0 && through < apiEvents.length ? apiEvents[through] : null;
  if (lastSynced && Number.isInteger(lastSynced.ts_ms) && lastSynced.ts_ms > 0) srec.last_event_ts_ms = lastSynced.ts_ms;
  if (fatal) {
    srec.status = 'failed';
    srec.error = fatal + (decoded.gapAt !== null ? ' (local gap at ' + decoded.gapAt + ')' : '');
  } else if (decoded.gapAt !== null) {
    srec.status = 'failed';
    srec.error = 'GAP at seq ' + decoded.gapAt;
  } else if (!flushOk) {
    srec.status = 'failed';
    srec.error = 'FLUSH_FAILED';
  } else {
    srec.status = 'done';
    srec.error = null;
  }
  srec.accepted += accepted;
  srec.duplicates += duplicates;
  srec.slices += slices + flushSlices;
  srec.turns_projected += flushTurns;
  srec.file_bytes = decoded.bytes;
  srec.file_mtime = decoded.mtime;
  srec.updated_at = nowIso();
  return { sent, batches, accepted, duplicates, slices: slices + flushSlices, through, lastSeq, status: srec.status, error: srec.error, flushOk };
}

// ---------------------------------------------------------------- CLI
/** 允许 `--state FILE` 与 `--state=FILE` 两种写法（保持旧参数全部可用）。 */
function normalizeArgs(argv) {
  const flags = new Set(['--once', '--dry-run', '--help', '-h']);
  const out = [];
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    if (a.startsWith('--') && !a.includes('=') && !flags.has(a)
      && i + 1 < argv.length && !argv[i + 1].startsWith('--')) {
      out.push(a + '=' + argv[++i]);
    } else {
      out.push(a);
    }
  }
  return out;
}

function parseArgs(argv) {
  argv = normalizeArgs(argv);
  const args = {
    mode: 'once', maxSeconds: DEFAULT_MAX_SECONDS,
    root: DEFAULT_ROOT, stateFile: DEFAULT_STATE, importState: DEFAULT_IMPORT_STATE,
    base: DEFAULT_BASE, tokenFile: DEFAULT_TOKEN_FILE,
    maxBatchEvents: MAX_BATCH_EVENTS, limitSessions: 0,
  };
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    if (a === '--once') args.mode = 'once';
    else if (a === '--dry-run') args.mode = 'dry';
    else if (a.startsWith('--max-seconds=')) args.maxSeconds = Number(a.split('=')[1]) || 0;
    else if (a === '--max-seconds') args.maxSeconds = Number(argv[++i]) || 0;
    else if (a.startsWith('--base=')) args.base = a.split('=')[1];
    else if (a.startsWith('--state=')) args.stateFile = a.split('=')[1];
    else if (a.startsWith('--import-state=')) args.importState = a.split('=')[1];
    else if (a.startsWith('--token-file=')) args.tokenFile = a.split('=')[1];
    else if (a.startsWith('--root=')) args.root = a.split('=')[1];
    else if (a.startsWith('--max-batch-events=')) args.maxBatchEvents = Math.min(MAX_BATCH_EVENTS, Number(a.split('=')[1]) || MAX_BATCH_EVENTS);
    else if (a.startsWith('--limit-sessions=')) args.limitSessions = Number(a.split('=')[1]) || 0;
    else if (a === '--help' || a === '-h') { args.mode = 'help'; }
    else { logErr('unknown arg: ' + a); process.exit(2); }
  }
  return args;
}

function readToken(file) {
  if (!file || !fs.existsSync(file)) throw Object.assign(new Error('TOKEN_MISSING'), { code: 2 });
  const tok = fs.readFileSync(file, 'utf8').trim();
  if (!tok) throw Object.assign(new Error('TOKEN_EMPTY'), { code: 2 });
  return tok;
}

async function main() {
  const t0 = Date.now();
  const args = parseArgs(process.argv.slice(2));
  if (args.mode === 'help') {
    log('usage: node sync.cjs [--once|--dry-run] [--max-seconds=N] [--base=URL] ' +
      '[--state=FILE] [--import-state=FILE] [--token-file=FILE] [--root=DIR]');
    return;
  }
  const dry = args.mode === 'dry';

  // 0) 并发锁：插件在 turn/end 触发时可能重叠，拿不到锁就直接跳过（本次无增量可做）
  const lockFile = lockPathFor(args.stateFile);
  let haveLock = false;
  if (!dry) {
    haveLock = acquireLock(lockFile, false);
    if (!haveLock) {
      log('[skip] 另一同步进程正在运行（lock held）');
      return;
    }
    ACTIVE_LOCK = lockFile;
  }
  const exitWith = (code) => {
    if (haveLock) releaseLock(lockFile);
    ACTIVE_LOCK = null;
    process.exit(code);
  };

  // 1) 状态：不存在则从 import_state 播种；都没有时不猜水位，新会话从 0、
  //    已有会话在下文逐个用服务端 /ingest/v2/state 兜底（禁止重放历史）。
  let state;
  let seeded = false;
  if (fs.existsSync(args.stateFile)) {
    state = loadState(args.stateFile);
  } else {
    state = loadState(args.stateFile); // empty
    if (fs.existsSync(args.importState)) {
      seedFromImport(state, args.importState);
      seeded = true;
      if (!dry) saveState(args.stateFile, state);
    } else {
      // 不直接退出：播种文件缺失时用「服务端水位兜底 + 新会话从 0」保证不重放历史
      logErr('[seed] 未找到 import_state（候选: ' +
        IMPORT_STATE_CANDIDATES.map(normPath).join(' ; ') +
        '）；新会话从 seq 0 开始，已有会话回退服务端水位（不会重放历史）');
    }
  }

  // file -> sid 索引（播种记录自带 file）
  const fileSidMap = new Map();
  for (const [sid, rec] of Object.entries(state.sessions)) {
    if (rec && rec.file) fileSidMap.set(pathKey(rec.file), sid);
  }
  const usedSids = new Set(Object.keys(state.sessions));

  // 2) 发现
  const files = findSessionFiles(args.root).map((f) => {
    let st = null;
    try { st = fs.statSync(f); } catch (e) { /* ignore */ }
    return { file: f, size: st ? st.size : -1, mtime: st ? st.mtimeMs : 0 };
  });
  const summary = {
    mode: args.mode, base: args.base, files: files.length,
    skipped_unchanged: 0, scanned: 0, sessions_with_increment: 0, new_sessions: 0,
    events_planned: 0, events_sent: 0, batches: 0, flushes: 0,
    accepted: 0, duplicates: 0, slices: 0, turns_projected: 0,
    sessions_done: 0, sessions_failed: 0, failures: [], decode_errors: 0,
    seeded: seeded, seeded_from_server: 0, seeded_at: state.seeded_at,
    elapsed_ms: 0, truncated_by_budget: false,
  };

  // 3) 令牌/连通性（dry-run 不联网、不需要令牌）
  let ctx = null;
  let httpApi = null;
  if (!dry) {
    let token;
    try {
      token = readToken(args.tokenFile);
    } catch (e) {
      logErr('[fatal] ingest token 不可用（缺失或为空）: ' + args.tokenFile +
        ' —— 从记忆中心部署侧获取 ingest token 后放到该路径');
      exitWith(2);
    }
    httpApi = makeHttp(args.base);
    try {
      const h = await httpApi.request('GET', '/health', undefined, null, 5000);
      if (h.status !== 200) throw new Error('HTTP_' + h.status);
    } catch (e) {
      httpApi.close();
      logErr('[fatal] apca-ingest 不可达: ' + args.base + ' (' + e.message + ')');
      httpApi.close();
      exitWith(3);
    }
    ctx = { http: httpApi, token, state, stateFile: args.stateFile, maxBatchEvents: args.maxBatchEvents };
  }

  // 4) 逐会话增量
  for (const f of files) {
    if (args.maxSeconds > 0 && (Date.now() - t0) / 1000 > args.maxSeconds) {
      summary.truncated_by_budget = true;
      break;
    }
    if (args.limitSessions > 0 && summary.scanned >= args.limitSessions) break;

    const key = pathKey(f.file);
    let sid = fileSidMap.get(key) || null;
    let rec = sid ? state.sessions[sid] : null;

    // 文件未增长 => 无新增（DSH 日志只追加），跳过解码（省钱省时）
    if (rec && f.size >= 0 && rec.file_bytes === f.size) {
      summary.skipped_unchanged += 1;
      continue;
    }

    summary.scanned += 1;
    let decoded;
    try {
      decoded = decodeSession(f.file);
    } catch (e) {
      summary.decode_errors += 1;
      if (sid && rec) { rec.status = 'failed'; rec.error = 'DECODE_ERROR'; rec.updated_at = nowIso(); }
      continue;
    }
    decoded.mtime = f.mtime;

    if (!sid) {
      sid = computeSid(decoded, usedSids, fileSidMap);
      usedSids.add(sid);
      fileSidMap.set(key, sid);
      rec = state.sessions[sid] = {
        file: normPath(f.file), file_bytes: -1, file_mtime: 0, last_seq: 0, through_seq: -1,
        accepted: 0, duplicates: 0, slices: 0, turns_projected: 0,
        status: 'new', error: null, updated_at: nowIso(),
      };
      summary.new_sessions += 1;
      if (dry) summary.sessions_with_increment += 1;
      if (!dry) {
        // 新 sid：先问服务端水位，避免「播种文件缺失」时从 0 重放历史。
        try {
          const serverThrough = await getServerThrough(ctx, sid);
          if (serverThrough >= 0) {
            rec.through_seq = serverThrough;
            rec.status = 'seeded:server';
            summary.seeded_from_server += 1;
            log(`[seed-server] sid=${shortSid(sid)} through=${serverThrough}`);
            saveState(args.stateFile, state);
          }
        } catch (e) {
          rec.status = 'failed';
          rec.error = 'STATE_UNREACHABLE';
          rec.updated_at = nowIso();
          summary.sessions_failed += 1;
          summary.failures.push({ sid8: shortSid(sid), error: 'STATE_UNREACHABLE' });
          saveState(args.stateFile, state);
          continue; // 不猜水位、不重放
        }
      }
    }

    if (decoded.eventCount === 0) {
      rec.status = 'empty'; rec.error = 'EMPTY_SESSION';
      rec.file_bytes = decoded.bytes; rec.file_mtime = f.mtime; rec.updated_at = nowIso();
      if (!dry) saveState(args.stateFile, state);
      continue;
    }
    if (decoded.events.length === 0) {
      rec.status = 'failed'; rec.error = 'HEAD_GAP first_seq=' + decoded.gapAt;
      rec.file_bytes = decoded.bytes; rec.file_mtime = f.mtime; rec.updated_at = nowIso();
      summary.sessions_failed += 1;
      summary.failures.push({ sid8: shortSid(sid), error: rec.error });
      if (!dry) saveState(args.stateFile, state);
      continue;
    }

    const lastSeq = decoded.events[decoded.events.length - 1].seq;
    const through = Number.isInteger(rec.through_seq) ? rec.through_seq : -1;
    if (lastSeq <= through && decoded.gapAt === null) {
      // 没有新事件（例如上次已同步但 mtime 变了）
      rec.last_seq = lastSeq; rec.file_bytes = decoded.bytes; rec.file_mtime = f.mtime;
      rec.updated_at = nowIso();
      if (!dry) saveState(args.stateFile, state);
      continue;
    }
    const incCount = Math.max(0, lastSeq - through);
    summary.events_planned += incCount;
    if (incCount > 0 && dry) summary.sessions_with_increment += 1;

    if (dry) {
      log(`[dry] sid=${shortSid(sid)} inc=${incCount} last_seq=${lastSeq} through=${through}` +
        (decoded.gapAt !== null ? ` gap_at=${decoded.gapAt}` : ''));
      continue;
    }

    const r = await syncSession(ctx, sid, rec, decoded);
    summary.sessions_with_increment += r.sent > 0 ? 1 : 0;
    summary.events_sent += r.sent;
    summary.batches += r.batches;
    summary.flushes += r.sent > 0 && r.flushOk ? 1 : 0;
    summary.accepted += r.accepted;
    summary.duplicates += r.duplicates;
    summary.slices += r.slices;
    if (r.status === 'done') summary.sessions_done += 1;
    else {
      summary.sessions_failed += 1;
      summary.failures.push({ sid8: shortSid(sid), error: r.error });
    }
    log(`[sync] sid=${shortSid(sid)} inc=${incCount} sent=${r.sent} batches=${r.batches} ` +
      `accepted=${r.accepted} dup=${r.duplicates} slices=${r.slices} ` +
      `through=${r.through}/${r.lastSeq} status=${r.status}` +
      (r.error ? ` err=${r.error}` : ''));
    saveState(args.stateFile, state);
  }

  // 5) 运行摘要（只留计数，不留正文）
  summary.elapsed_ms = Date.now() - t0;
  if (!dry) {
    state.runs.push({ at: nowIso(), ...summary, failures: summary.failures.slice(0, 50) });
    saveState(args.stateFile, state);
    if (httpApi) httpApi.close();
  }
  log('[summary] ' + JSON.stringify(summary));
  if (haveLock) { releaseLock(lockFile); haveLock = false; ACTIVE_LOCK = null; }
  process.exit(0);
}

main().catch((e) => {
  if (ACTIVE_LOCK) releaseLock(ACTIVE_LOCK);
  logErr('[fatal] ' + (e && e.message ? e.message : String(e)));
  process.exit(4);
});
