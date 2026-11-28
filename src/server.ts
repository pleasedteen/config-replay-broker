/**
 * 单机 HTTP 服务：管理进程发布/删除规则，订阅者各自开启并推进同步轮次。
 * 所有写操作在 RuleStore 内以 SQLite 事务落盘，多进程并发由库级写锁串行化，
 * 因此所有订阅者看到的变更遵循同一提交顺序（commit_log.seq）。
 */
import { createServer, IncomingMessage, ServerResponse } from 'node:http';
import { AddressInfo } from 'node:net';
import { RuleStore, HttpError } from './db';

const MAX_BODY_BYTES = 256 * 1024 * 1024; // 32 MiB 规则 + base64 余量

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

  // ---- 拉取基线下一页 ----
  const baselinePullMatch = path.match(/^\/rounds\/([^/]+)\/baseline\/pull$/);
  if (method === 'POST' && baselinePullMatch) {
    const id = decodeURIComponent(baselinePullMatch[1]);
    const page = store.pullBaseline(id);
    if ('phase' in page) {
      sendJson(res, 200, { ok: true, phase: 'delta', round: roundView(store.getRound(id)!) });
      return;
    }
    sendJson(res, 200, {
      ok: true,
      phase: 'baseline',
      page: page.page,
      totalPages: page.totalPages,
      totalEntries: page.totalEntries,
      entries: page.entries.map((e) => ({
        key: e.key,
        op: e.op,
        size: e.size,
        bodyBase64: e.body.toString('base64'),
      })),
    });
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

  // ---- 维护：留存 + GC + 空间回收 ----
  if (method === 'POST' && path === '/maintain') {
    const payload = (await readJson(req).catch(() => ({}))) as {
      retention?: unknown;
    };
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
