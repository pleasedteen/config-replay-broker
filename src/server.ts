/**
 * 单机 HTTP 服务：管理进程发布/删除规则，订阅者各自开启并推进同步轮次。
 * 所有写操作在 RuleStore 内以 SQLite 事务落盘，多进程并发由库级写锁串行化，
 * 因此所有订阅者看到的变更遵循同一提交顺序（commit_log.seq）。
 */
import { createServer, IncomingMessage, ServerResponse } from 'node:http';
import { AddressInfo } from 'node:net';
import v8 from 'node:v8';
import vm from 'node:vm';
import { RuleStore, HttpError, BaselinePage } from './db';

const MAX_BODY_BYTES = 256 * 1024 * 1024; // 32 MiB 规则 + base64 余量

/**
 * 基线正文流式读取的分块大小。取 3 的倍数：每块单独 base64 编码后拼接，
 * 与整页一次性编码的结果逐字节一致（响应 JSON 结构保持兼容）。
 */
const BASE64_CHUNK_BYTES = 3 * 1024 * 1024;

/** 每流式写出多少块后主动提示一次 V8 GC（见下方 gc 注释）。 */
const GC_EVERY_CHUNKS = 2;

/**
 * 流式下载会在短时间内产生上百 MiB 的临时 buffer（每块的 sqlite 读取结果）。
 * V8 按分配量阈值才做整堆 GC，任其自由调度会让几十 MiB 可回收 buffer 同时
 * 驻留，推高峰值 RSS。这里在可控条件下拿到 gc()，每写几块主动提示一次，
 * 把峰值压到工作集附近。拿不到（未来 Node 行为变化）时退化为不提示，
 * 功能不受影响，只是内存水位更高。
 */
const gc: (() => void) | null = (() => {
  try {
    v8.setFlagsFromString('--expose_gc');
    const fn = vm.runInNewContext('gc');
    return typeof fn === 'function' ? (fn as () => void) : null;
  } catch {
    return null;
  }
})();

/** base64 编码表（标准字母表，与 Buffer.toString('base64') 逐字节一致）。 */
const B64_CHARS =
  'ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/';
const B64_ENC = new Uint8Array(64);
for (let i = 0; i < 64; i++) B64_ENC[i] = B64_CHARS.charCodeAt(i);

/**
 * 把 src 的前 len 字节按标准 base64 写入 out（容量须 ≥ ceil(len/3)*4），
 * 返回写入长度。与 Buffer.toString('base64') 输出逐字节相同（含尾部填充），
 * 但直接写进复用 buffer，不产生每块 4 MiB 的临时字符串。
 */
function base64EncodeInto(src: Buffer, len: number, out: Buffer): number {
  let o = 0;
  let i = 0;
  for (; i + 3 <= len; i += 3) {
    const n = (src[i] << 16) | (src[i + 1] << 8) | src[i + 2];
    out[o++] = B64_ENC[n >> 18];
    out[o++] = B64_ENC[(n >> 12) & 63];
    out[o++] = B64_ENC[(n >> 6) & 63];
    out[o++] = B64_ENC[n & 63];
  }
  const rem = len - i;
  if (rem === 1) {
    const n = src[i] << 16;
    out[o++] = B64_ENC[n >> 18];
    out[o++] = B64_ENC[(n >> 12) & 63];
    out[o++] = 61; // '='
    out[o++] = 61;
  } else if (rem === 2) {
    const n = (src[i] << 16) | (src[i + 1] << 8);
    out[o++] = B64_ENC[n >> 18];
    out[o++] = B64_ENC[(n >> 12) & 63];
    out[o++] = B64_ENC[(n >> 6) & 63];
    out[o++] = 61; // '='
  }
  return o;
}

export interface ServerOptions {
  host: string;
  port: number;
  dbPath: string;
  retention: number;
  baselinePageSize: number;
}

export function startServer(opts: ServerOptions): {
  close: () => Promise<void>;
  address: () => AddressInfo;
} {
  const store = new RuleStore({
    dbPath: opts.dbPath,
    retention: opts.retention,
    baselinePageSize: opts.baselinePageSize,
  });

  const server = createServer((req, res) => {
    handle(req, res, store).catch((err) => {
      if (err instanceof HttpError) {
        sendJson(res, err.status, {
          error: err.code,
          message: err.message,
          ...(err.extra ?? {}),
        });
      } else {
        sendJson(res, 500, {
          error: 'INTERNAL',
          message: err instanceof Error ? err.message : String(err),
        });
      }
    });
  });

  // 同步串行写：node:sqlite 同一时刻只允许一个写事务，请求并发安全由事务保证。
  server.listen(opts.port, opts.host);

  const shutdown = () => {
    server.close(() => store.close());
  };
  process.on('SIGINT', shutdown);
  process.on('SIGTERM', shutdown);

  return {
    close: () =>
      new Promise<void>((resolve) => {
        server.close(() => {
          store.close();
          resolve();
        });
      }),
    address: () => server.address() as AddressInfo,
  };
}

async function handle(
  req: IncomingMessage,
  res: ServerResponse,
  store: RuleStore,
): Promise<void> {
  const url = new URL(req.url ?? '/', 'http://localhost');
  const path = url.pathname;
  const method = req.method ?? 'GET';

  // ---- 健康检查 / 统计 ----
  if (method === 'GET' && path === '/health') {
    sendJson(res, 200, { ok: true, ...store.stats() });
    return;
  }

  // ---- 发布规则（正文为原始字节，key 在查询参数里）----
  if (method === 'POST' && path === '/rules') {
    const key = requireQuery(url, 'key');
    const body = await readBody(req);
    if (body.length === 0) throw new HttpError(400, 'EMPTY_BODY', '规则正文不能为空');
    const seq = store.publish(key, body);
    sendJson(res, 200, { ok: true, op: 'upsert', key, seq });
    return;
  }

  // ---- 删除规则 ----
  if (method === 'DELETE' && path === '/rules') {
    const key = requireQuery(url, 'key');
    const seq = store.delete(key);
    if (seq === null) {
      throw new HttpError(404, 'KEY_NOT_FOUND', `规则 ${key} 不存在`);
    }
    sendJson(res, 200, { ok: true, op: 'delete', key, seq });
    return;
  }

  // ---- 开启一轮同步 ----
  const openMatch = path.match(/^\/rounds\/([^/]+)\/open$/);
  if (method === 'POST' && openMatch) {
    const id = decodeURIComponent(openMatch[1]);
    const pageSize = url.searchParams.get('pageSize');
    const round = store.openRound(
      id,
      pageSize !== null ? Number(pageSize) : undefined,
    );
    sendJson(res, 200, { ok: true, round: roundView(round) });
    return;
  }

  // ---- 轮次状态 ----
  const statusMatch = path.match(/^\/rounds\/([^/]+)$/);
  if (method === 'GET' && statusMatch) {
    const id = decodeURIComponent(statusMatch[1]);
    const round = store.getRound(id);
    if (!round) throw new HttpError(404, 'ROUND_NOT_FOUND', `轮次 ${id} 不存在`);
    sendJson(res, 200, { ok: true, round: roundView(round) });
    return;
  }

  // ---- 关闭轮次（释放其占用的同步状态；基线 blob 仍按引用计数管理）----
  if (method === 'DELETE' && statusMatch) {
    const id = decodeURIComponent(statusMatch[1]);
    const removed = store.closeRound(id);
    if (!removed) throw new HttpError(404, 'ROUND_NOT_FOUND', `轮次 ${id} 不存在`);
    sendJson(res, 200, { ok: true, closed: id });
    return;
  }

  // ---- 拉取基线下一页（分块流式响应：恒定内存、背压感知）----
  const baselinePullMatch = path.match(/^\/rounds\/([^/]+)\/baseline\/pull$/);
  if (method === 'POST' && baselinePullMatch) {
    const id = decodeURIComponent(baselinePullMatch[1]);
    const page = store.pullBaseline(id);
    if ('phase' in page) {
      sendJson(res, 200, { ok: true, phase: 'delta', round: roundView(store.getRound(id)!) });
      return;
    }
    await streamBaselinePage(res, store, page);
    return;
  }

  // ---- 确认基线页 ----
  const baselineAckMatch = path.match(/^\/rounds\/([^/]+)\/baseline\/ack$/);
  if (method === 'POST' && baselineAckMatch) {
    const id = decodeURIComponent(baselineAckMatch[1]);
    const payload = (await readJson(req)) as { page?: unknown };
    if (!Number.isInteger(payload.page)) {
      throw new HttpError(400, 'BAD_REQUEST', '缺少整数 page 字段');
    }
    const round = store.ackBaseline(id, payload.page as number);
    sendJson(res, 200, { ok: true, round: roundView(round) });
    return;
  }

  // ---- 拉取下一条增量 ----
  const deltaPullMatch = path.match(/^\/rounds\/([^/]+)\/delta\/pull$/);
  if (method === 'POST' && deltaPullMatch) {
    const id = decodeURIComponent(deltaPullMatch[1]);
    const delta = store.pullDelta(id);
    if ('caughtUp' in delta) {
      sendJson(res, 200, { ok: true, caughtUp: true, round: roundView(store.getRound(id)!) });
      return;
    }
    sendJson(res, 200, {
      ok: true,
      delta: {
        seq: delta.seq,
        key: delta.key,
        op: delta.op,
        size: delta.size,
        bodyBase64: delta.body ? delta.body.toString('base64') : null,
      },
    });
    return;
  }

  // ---- 确认增量 ----
  const deltaAckMatch = path.match(/^\/rounds\/([^/]+)\/delta\/ack$/);
  if (method === 'POST' && deltaAckMatch) {
    const id = decodeURIComponent(deltaAckMatch[1]);
    const payload = (await readJson(req)) as { seq?: unknown };
    if (!Number.isInteger(payload.seq)) {
      throw new HttpError(400, 'BAD_REQUEST', '缺少整数 seq 字段');
    }
    const round = store.ackDelta(id, payload.seq as number);
    sendJson(res, 200, { ok: true, round: roundView(round) });
    return;
  }

  // ---- 维护：留存 + GC + 空间回收（有基线页在传输时 VACUUM 推迟）----
  if (method === 'POST' && path === '/maintain') {
    const payload = (await readJson(req).catch(() => ({}))) as {
      retention?: unknown;
    };
    // 先提示 GC 清掉滞留的临时 buffer，避免维护的瞬时分配叠在垃圾上。
    gc?.();
    const result = store.maintain(
      Number.isInteger(payload.retention)
        ? { retention: payload.retention as number }
        : {},
    );
    sendJson(res, 200, { ok: true, ...result });
    return;
  }

  throw new HttpError(404, 'NO_ROUTE', `没有 ${method} ${path} 这个接口`);
}

function roundView(r: ReturnType<RuleStore['getRound']>) {
  if (!r) return null;
  return {
    id: r.id,
    baselineSeq: r.baseline_seq,
    pageSize: r.page_size,
    phase: r.phase,
    baselineLastPage: r.baseline_last_page,
    baselineTotalPages: r.baseline_total_pages,
    baselineTotalEntries: r.baseline_total_entries,
    deltaLastSeq: r.delta_last_seq,
    createdAt: r.created_at,
  };
}

function requireQuery(url: URL, name: string): string {
  const v = url.searchParams.get(name);
  if (!v) throw new HttpError(400, 'BAD_REQUEST', `缺少查询参数 ${name}`);
  return v;
}

function readBody(req: IncomingMessage): Promise<Buffer> {
  return new Promise((resolve, reject) => {
    const chunks: Buffer[] = [];
    let size = 0;
    req.on('data', (chunk: Buffer) => {
      size += chunk.length;
      if (size > MAX_BODY_BYTES) {
        reject(new HttpError(413, 'BODY_TOO_LARGE', '请求体超过 256 MiB 上限'));
        req.destroy();
        return;
      }
      chunks.push(chunk);
    });
    req.on('end', () => resolve(Buffer.concat(chunks)));
    req.on('error', reject);
  });
}

async function readJson(req: IncomingMessage): Promise<Record<string, unknown>> {
  const body = await readBody(req);
  if (body.length === 0) return {};
  try {
    const parsed = JSON.parse(body.toString('utf8'));
    if (typeof parsed !== 'object' || parsed === null) {
      throw new Error('not object');
    }
    return parsed as Record<string, unknown>;
  } catch {
    throw new HttpError(400, 'BAD_JSON', '请求体不是合法 JSON 对象');
  }
}

function sendJson(res: ServerResponse, status: number, payload: unknown): void {
  const buf = Buffer.from(JSON.stringify(payload), 'utf8');
  res.writeHead(status, {
    'content-type': 'application/json; charset=utf-8',
    'content-length': buf.length,
  });
  res.end(buf);
}

/**
 * 流式写出一页基线，响应体与原先一次性 JSON.stringify 的字节完全一致
 * （键序：ok/phase/page/totalPages/totalEntries/entries，条目键序：
 * key/op/size/bodyBase64），但内存占用与页大小无关：
 * 正文按 BASE64_CHUNK_BYTES 从 SQLite 分块读出，编码进复用 buffer 后写出。
 *
 * 背压感知：每次写都等 flush 回调才继续，客户端暂停读取时传输自然停住，
 * 事件循环照常处理发布/健康/维护等请求；客户端断开则中止传输。无论传完、
 * 断开还是出错，finally 都会解除页面正文的钉住，让维护可以回收无引用正文。
 */
async function streamBaselinePage(
  res: ServerResponse,
  store: RuleStore,
  page: BaselinePage,
): Promise<void> {
  let closed = false;
  const onClose = () => {
    closed = true;
  };
  res.on('close', onClose);
  res.on('error', () => {
    /* 客户端断开等错误：传输清理在 finally 完成 */
  });
  // 本连接复用的 base64 编码缓冲（避免每块产生 4 MiB 临时字符串）
  const encBuf = Buffer.allocUnsafe((BASE64_CHUNK_BYTES / 3) * 4 + 4);
  let chunks = 0;
  try {
    res.writeHead(200, { 'content-type': 'application/json; charset=utf-8' });
    const head =
      `{"ok":true,"phase":"baseline","page":${page.page},` +
      `"totalPages":${page.totalPages},"totalEntries":${page.totalEntries},"entries":[`;
    if (!(await writeChunk(res, head, () => closed))) return;
    for (let i = 0; i < page.entries.length; i++) {
      const e = page.entries[i];
      const entryHead =
        `${i === 0 ? '' : ','}{"key":${JSON.stringify(e.key)},` +
        `"op":"upsert","size":${e.size},"bodyBase64":"`;
      if (!(await writeChunk(res, entryHead, () => closed))) return;
      for (let off = 0; off < e.size; off += BASE64_CHUNK_BYTES) {
        const len = Math.min(BASE64_CHUNK_BYTES, e.size - off);
        const buf = store.readBlobChunk(e.blobId, off, len);
        if (buf.length !== len) {
          throw new Error(`正文 ${e.blobId} 长度不符：期望 ${len}，实得 ${buf.length}`);
        }
        const outLen = base64EncodeInto(buf, len, encBuf);
        if (!(await writeChunk(res, encBuf.subarray(0, outLen), () => closed))) return;
        // 主动提示 GC：回收本块的 sqlite 读取结果，压低峰值 RSS
        if (++chunks % GC_EVERY_CHUNKS === 0) gc?.();
      }
      if (!(await writeChunk(res, '"}', () => closed))) return;
    }
    if (!(await writeChunk(res, ']}', () => closed))) return;
    res.end();
  } catch (err) {
    // 响应头可能已发出，无法再改状态码：断开连接让订阅者按未确认重投。
    console.error('基线页传输中断，连接已断开:', err);
    res.destroy();
  } finally {
    store.releaseBaselinePage(page);
  }
}

/**
 * 写一块响应数据，等其真正刷入内核后才返回（复用缓冲因此不会被覆盖）。
 * 返回 false 表示连接已断开、应停止传输。等待期间不阻塞事件循环
 * （其他请求照常处理），连接断开时立即返回。
 */
function writeChunk(
  res: ServerResponse,
  chunk: string | Buffer,
  isClosed: () => boolean,
): Promise<boolean> {
  return new Promise<boolean>((resolve) => {
    if (isClosed() || res.destroyed || res.writableEnded) {
      resolve(false);
      return;
    }
    let settled = false;
    const done = (ok: boolean) => {
      if (settled) return;
      settled = true;
      res.off('close', onClose);
      resolve(ok);
    };
    const onClose = () => done(false);
    res.once('close', onClose);
    try {
      res.write(chunk, (err?: Error | null) => {
        done(!err && !isClosed() && !res.destroyed);
      });
    } catch {
      // 连接在写之前已断开等情况
      done(false);
    }
  });
}
