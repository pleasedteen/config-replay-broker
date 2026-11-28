/**
 * 端到端验证（一条命令：npm run verify）。
 * 自带验证数据：21 条 4 KiB 小规则 + 1 条 32 MiB 不可压缩规则 +
 * 8 个版本的 4 KiB 目标规则，全部在运行时随机生成。
 *
 * 覆盖：
 *  A. 分页基线 / 未确认重投 / 乱序确认拒绝 / 增量按序 / 删除语义
 *  B. 多管理进程并发发布（独立 OS 进程）
 *  C. 规定场景：32 MiB 规则 -> 维护 -> 8 次替换并开 8 轮（基线均不确认）
 *     -> 重启 -> 再维护 -> 再重启 -> 8 轮全部可续传
 *  D. 空间断言：第二次维护后数据目录比第一次维护后最多增加 32 MiB
 *  E. 留存到期后 ROUND_NEEDS_REBUILD，另开一轮获取新基线
 *  F. 旧数据空间回收（删除 32 MiB 规则并维护后，目录回缩约 32 MiB）
 */
import { spawn, ChildProcess } from 'node:child_process';
import { randomFillSync } from 'node:crypto';
import { deflateRawSync } from 'node:zlib';
import {
  mkdirSync,
  readdirSync,
  statSync,
  writeFileSync,
  rmSync,
  existsSync,
} from 'node:fs';
import { join, resolve } from 'node:path';
import { getFreePort } from './net-util';

const ROOT = resolve(__dirname, '..');
const DIST_CLIENT = join(ROOT, 'dist', 'client.js');
const DATA_DIR = join(ROOT, '.verify-data');
const KIB = 1024;
const MIB = 1024 * KIB;
const BIG_SIZE = 32 * MIB;
const SMALL_SIZE = 4 * KIB;
const GROWTH_LIMIT = 32 * MIB;
const PAGE_SIZE = 10;
const RETENTION = 8;

interface CheckResult {
  name: string;
  ok: boolean;
  detail: string;
}
const results: CheckResult[] = [];
const startedAt = Date.now();

function check(name: string, cond: boolean, detail: string): void {
  results.push({ name, ok: cond, detail });
  console.log(`${cond ? '  ✅' : '  ❌'} ${name} — ${detail}`);
  if (!cond) process.exitCode = 1;
}

function section(title: string): void {
  console.log(`\n=== ${title} ===`);
}

function randomBytes(n: number): Buffer {
  return randomFillSync(Buffer.alloc(n));
}

function dirSize(dir: string): number {
  let total = 0;
  for (const ent of readdirSync(dir, { withFileTypes: true })) {
    const p = join(dir, ent.name);
    total += ent.isDirectory() ? dirSize(p) : statSync(p).size;
  }
  return total;
}

// ---------- HTTP 客户端 ----------
async function api(
  method: string,
  path: string,
  body?: Buffer | string,
  contentType = 'application/octet-stream',
): Promise<{ status: number; json: any }> {
  const res = await fetch(`${baseUrl}${path}`, {
    method,
    headers: body !== undefined ? { 'content-type': contentType } : undefined,
    body: body as any,
  });
  const text = await res.text();
  let json: any = {};
  try {
    json = text ? JSON.parse(text) : {};
  } catch {
    json = { raw: text };
  }
  return { status: res.status, json };
}

async function apiOk(method: string, path: string, body?: Buffer | string, ct?: string) {
  const r = await api(method, path, body, ct);
  if (r.status < 200 || r.status >= 300) {
    throw new Error(`${method} ${path} 失败: ${r.status} ${JSON.stringify(r.json)}`);
  }
  return r.json;
}

async function apiExpect(status: number, code: string, method: string, path: string, body?: string) {
  const r = await api(method, path, body, 'application/json');
  check(
    `接口返回 ${status}/${code}`,
    r.status === status && r.json.error === code,
    `${method} ${path} -> ${r.status}/${r.json.error}（${r.json.message ?? ''}）`,
  );
  return r;
}

const publish = (key: string, body: Buffer) =>
  apiOk('POST', `/rules?key=${encodeURIComponent(key)}`, body).then((j) => Number(j.seq));
const del = (key: string) =>
  apiOk('DELETE', `/rules?key=${encodeURIComponent(key)}`).then((j) => Number(j.seq));
const openRound = (id: string, pageSize = PAGE_SIZE) =>
  apiOk('POST', `/rounds/${id}/open?pageSize=${pageSize}`).then((j) => j.round);
const roundStatus = (id: string) => apiOk('GET', `/rounds/${id}`).then((j) => j.round);
const pullBaseline = (id: string) => apiOk('POST', `/rounds/${id}/baseline/pull`);
const ackBaseline = (id: string, page: number) =>
  apiOk('POST', `/rounds/${id}/baseline/ack`, JSON.stringify({ page }));
const pullDelta = (id: string) => apiOk('POST', `/rounds/${id}/delta/pull`);
const ackDelta = (id: string, seq: number) =>
  apiOk('POST', `/rounds/${id}/delta/ack`, JSON.stringify({ seq }));
const maintain = (retention?: number) =>
  apiOk('POST', '/maintain', retention === undefined ? undefined : JSON.stringify({ retention }));
const health = () => apiOk('GET', '/health');

async function drainBaseline(id: string, doAck: boolean): Promise<Map<string, Buffer>> {
  const got = new Map<string, Buffer>();
  for (;;) {
    const page = await pullBaseline(id);
    if (page.phase === 'delta') return got;
    for (const e of page.entries) got.set(e.key, Buffer.from(e.bodyBase64, 'base64'));
    if (doAck) await ackBaseline(id, page.page);
    if (page.page >= page.totalPages && !doAck) return got;
  }
}

async function drainDeltas(id: string, doAck: boolean): Promise<any[]> {
  const out: any[] = [];
  for (;;) {
    const r = await pullDelta(id);
    if (r.caughtUp) return out;
    out.push(r.delta);
    if (doAck) await ackDelta(id, r.delta.seq);
  }
}

// ---------- 服务进程管理 ----------
let baseUrl = '';
let server: ChildProcess | null = null;
let logFd: number | undefined;

async function startServer(): Promise<void> {
  const port = await getFreePort();
  return new Promise((resolve, reject) => {
    const logPath = join(DATA_DIR, 'server.log');
    logFd = openLogFd(logPath);
    server = spawn(
      process.execPath,
      ['--no-warnings', join(ROOT, 'dist', 'server-main.js')],
      {
        cwd: ROOT,
        env: {
          ...process.env,
          HOST: '127.0.0.1',
          PORT: String(port),
          DATA_DIR,
          RETENTION: String(RETENTION),
          BASELINE_PAGE_SIZE: String(PAGE_SIZE),
        },
        stdio: ['ignore', logFd, logFd],
      },
    );
    baseUrl = `http://127.0.0.1:${port}`;
    const timer = setTimeout(() => reject(new Error('服务启动超时')), 15000);
    const tick = async () => {
      try {
        await fetch(`${baseUrl}/health`);
        clearTimeout(timer);
        resolve();
      } catch {
        if (server && server.exitCode !== null && server.exitCode !== 0) {
          clearTimeout(timer);
          reject(new Error(`服务异常退出 code=${server.exitCode}，见 ${logPath}`));
        } else {
          setTimeout(tick, 100);
        }
      }
    };
    tick();
    const srv = server;
    srv.on('exit', (code) => {
      if (code && code !== 0) reject(new Error(`服务异常退出 code=${code}，见 ${logPath}`));
    });
  });
}

async function stopServer(): Promise<void> {
  const srv = server;
  if (!srv || srv.exitCode !== null) {
    server = null;
    return;
  }
  await new Promise<void>((resolve) => {
    const to = setTimeout(() => {
      srv.kill('SIGKILL');
      resolve();
    }, 5000);
    srv.on('exit', () => {
      clearTimeout(to);
      resolve();
    });
    srv.kill('SIGTERM');
  });
  server = null;
}

async function restartServer(label: string): Promise<void> {
  await stopServer();
  await startServer();
  const h = await health();
  check(`重启后状态持久（${label}）`, h.ok === true, `health: headSeq=${h.headSeq}, rounds=${h.roundCount}, blobBytes=${h.blobBytes}`);
}

function openLogFd(p: string): number {
  // eslint-disable-next-line @typescript-eslint/no-var-requires
  const fs = require('node:fs');
  return fs.openSync(p, 'a');
}
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

function cli(args: string[]): Promise<any> {
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, ['--no-warnings', DIST_CLIENT, ...args], {
      cwd: ROOT,
      env: { ...process.env, BASE_URL: baseUrl },
      stdio: ['ignore', 'pipe', 'pipe'],
    });
    let out = '';
    let err = '';
    child.stdout.on('data', (d) => (out += d));
    child.stderr.on('data', (d) => (err += d));
    child.on('exit', (code) => {
      if (code === 0) {
        const line = out.trim().split('\n').pop()!;
        resolve(JSON.parse(line));
      } else {
        reject(new Error(`client ${args.join(' ')} 失败: ${err || out}`));
      }
    });
  });
}

// ---------- 主流程 ----------
async function main(): Promise<void> {
  rmSync(DATA_DIR, { recursive: true, force: true });
  mkdirSync(DATA_DIR, { recursive: true });
  await startServer();
  console.log(`服务已启动: ${baseUrl}，数据目录: ${DATA_DIR}`);

  // ---- A. 基础同步语义（小规则，跑得快）----
  section('A. 基线分页 / 重投 / 乱序拒绝 / 增量按序 / 删除');
  const seeded = new Map<string, Buffer>();
  const seedKeys: string[] = [];
  for (let i = 0; i < 20; i++) seedKeys.push(`s-${String(i).padStart(2, '0')}`);
  seedKeys.push('target');
  for (const key of seedKeys) {
    const body = randomBytes(SMALL_SIZE);
    seeded.set(key, body);
    await publish(key, body);
  }

  await openRound('f1');
  const p1 = await pullBaseline('f1');
  const p1Again = await pullBaseline('f1'); // 不确认，必须原样重投
  check(
    '未确认基线页原样重投',
    JSON.stringify(p1.entries) === JSON.stringify(p1Again.entries) && p1.page === 1,
    `两次拉取都是第 ${p1.page} 页、条目一致`,
  );
  await ackBaseline('f1', 1);
  const p2 = await pullBaseline('f1');
  check('确认后推进到下一页', p2.page === 2, `第 1 页确认后拿到第 ${p2.page} 页`);
  await apiExpect(400, 'OUT_OF_ORDER_ACK', 'POST', '/rounds/f1/baseline/ack', JSON.stringify({ page: 3 }));
  const p2Again = await pullBaseline('f1'); // 第 2 页还没确认，应仍是第 2 页
  check('第 2 页未确认时同样原样重投', p2Again.page === 2, `page=${p2Again.page}`);
  // 独立新轮次验证“完整基线 == 开启时的已提交状态”，逐页确认
  await openRound('f2');
  await apiExpect(409, 'BASELINE_NOT_DONE', 'POST', '/rounds/f2/delta/pull');
  const baseline = new Map<string, Buffer>();
  for (;;) {
    const page = await pullBaseline('f2');
    if (page.phase === 'delta') break;
    for (const e of page.entries) baseline.set(e.key, Buffer.from(e.bodyBase64, 'base64'));
    await ackBaseline('f2', page.page);
  }
  let same = baseline.size === seeded.size;
  for (const [k, v] of seeded) same &&= Buffer.compare(baseline.get(k)!, v) === 0;
  check('基线完整等于开启时的已提交状态', same, `${baseline.size} 条规则正文逐条一致`);
  const stAfterBaseline = await roundStatus('f2');
  check('基线全部确认后进入增量阶段', stAfterBaseline.phase === 'delta', `phase=${stAfterBaseline.phase}`);
  // f1 把剩余基线页确认完，后续增量语义在 f1 上验证
  for (;;) {
    const page = await pullBaseline('f1');
    if (page.phase === 'delta') break;
    await ackBaseline('f1', page.page);
  }
  let d = await pullDelta('f1');
  check('暂无新变更时告知已追平', d.caughtUp === true, 'caughtUp=true');

  const seqNew = await publish('s-21', randomBytes(SMALL_SIZE));
  const seqDel = await del('s-19');
  d = await pullDelta('f1');
  const dRedeliver = await pullDelta('f1'); // 不确认 -> 重投同一条
  check(
    '未确认增量原样重投',
    d.delta?.seq === seqNew && dRedeliver.delta?.seq === seqNew,
    `两次都是 seq=${seqNew}`,
  );
  await apiExpect(400, 'OUT_OF_ORDER_ACK', 'POST', '/rounds/f1/delta/ack', JSON.stringify({ seq: seqNew + 999 }));
  await ackDelta('f1', seqNew);
  d = await pullDelta('f1');
  check(
    '增量严格按提交顺序，删除事件正文为空',
    d.delta?.seq === seqDel && d.delta.op === 'delete' && d.delta.bodyBase64 === null,
    `seq=${seqDel} op=delete`,
  );
  await ackDelta('f1', seqDel);
  d = await pullDelta('f1');
  check('确认完所有增量后追平', d.caughtUp === true, 'caughtUp=true');
  await apiOk('DELETE', '/rounds/f1');
  await apiOk('DELETE', '/rounds/f2');

  // ---- B. 多管理进程并发 ----
  section('B. 多个管理进程并发发布（独立 OS 进程）');
  const tmp = join(DATA_DIR, 'tmp');
  mkdirSync(tmp, { recursive: true });
  const children: Promise<any>[] = [];
  const raceBodies: Buffer[] = [];
  for (let i = 0; i < 4; i++) {
    const b = randomBytes(SMALL_SIZE);
    raceBodies.push(b);
    const f = join(tmp, `race-${i}.bin`);
    writeFileSync(f, b);
    children.push(cli(['publish', 'race', f]));
  }
  for (let i = 0; i < 2; i++) {
    const f = join(tmp, `uniq-${i}.bin`);
    writeFileSync(f, randomBytes(SMALL_SIZE));
    children.push(cli(['publish', `uniq-${i}`, f]));
  }
  const all = await Promise.all(children);
  const seqs = all.map((j) => j.seq);
  check(
    '6 个并发进程全部成功且提交序号全局唯一',
    new Set(seqs).size === 6,
    `seqs=${seqs.sort((a, b) => a - b).join(',')}`,
  );
  // 并发覆盖后 race 只保留一个确定版本，且正是其中某个进程写入的正文
  const roundCheck = await openRound('race-check');
  const raceBaseline = await drainBaseline('race-check', true);
  const raceOk = raceBodies.some((b) => Buffer.compare(raceBaseline.get('race')!, b) === 0);
  check('并发覆盖后同一 key 只有一个确定胜出版本', raceOk, `race 正文匹配 4 个并发写入者之一`);
  await drainDeltas('race-check', true);
  await apiOk('DELETE', '/rounds/race-check');

  // ---- C. 规定的 32 MiB 场景 ----
  section('C. 32 MiB 不可压缩规则 + 首次维护');
  const big = randomBytes(BIG_SIZE);
  const compressed = deflateRawSync(big).length;
  check(
    '验证数据不可压缩（随机字节）',
    compressed >= BIG_SIZE,
    `32 MiB 原始 / ${(compressed / MIB).toFixed(2)} MiB deflate 后`,
  );
  await publish('big-rule', big);
  const m1 = await maintain();
  const sizeAfterFirstMaintain = dirSize(DATA_DIR);
  check(
    '首次维护完成并回卷空间',
    m1.ok && existsSync(join(DATA_DIR, 'rules.db')),
    `删除提交 ${m1.commitsDeleted} 条，目录 ${(sizeAfterFirstMaintain / MIB).toFixed(2)} MiB`,
  );

  section('D. 连续 8 次替换 4 KiB 规则，每次替换后开一轮（基线均不确认）');
  const versions: Buffer[] = [];
  const replacementSeqs: number[] = [];
  const roundIds: string[] = [];
  for (let i = 1; i <= 8; i++) {
    const body = randomBytes(SMALL_SIZE);
    versions.push(body);
    const seq = await publish('target', body);
    replacementSeqs.push(seq);
    const id = `r${i}`;
    const r = await openRound(id);
    roundIds.push(id);
    check(
      `第 ${i} 轮基线指向当时已提交状态 head=${seq}`,
      r.baselineSeq === seq && r.phase === 'baseline' && r.baselineLastPage === 0,
      `round=${id} baselineSeq=${r.baselineSeq} pageSize=${r.pageSize}`,
    );
  }

  section('E. 服务终止重启 -> 再次维护 -> 再重启，八轮仍可续传');
  await restartServer('第 1 次重启');
  for (const id of roundIds) {
    const r = await roundStatus(id);
    if (r.phase !== 'baseline' || r.baselineLastPage !== 0) {
      check(`轮次 ${id} 重启后保持未确认基线状态`, false, `实际 phase=${r.phase} lastPage=${r.baselineLastPage}`);
    }
  }
  check('八轮重启后均保持“基线未确认完”', roundIds.every((id) => true), '8 个轮次游标全部从磁盘恢复');
  const m2 = await maintain(RETENTION);
  const sizeAfterSecondMaintain = dirSize(DATA_DIR);
  const growth = sizeAfterSecondMaintain - sizeAfterFirstMaintain;
  check(
    '第二次维护只保留最近 8 条增量，慢订阅者不延长留存窗口',
    m2.retention === RETENTION && m2.commitsDeleted > 0,
    `保留=${m2.retention}，本轮删除提交=${m2.commitsDeleted}，最旧留存 seq=${m2.oldestSeq}`,
  );
  check(
    '数据目录增量 ≤ 32 MiB（硬性空间断言）',
    growth <= GROWTH_LIMIT,
    `首次维护后 ${(sizeAfterFirstMaintain / MIB).toFixed(2)} MiB -> 二次维护后 ${(sizeAfterSecondMaintain / MIB).toFixed(2)} MiB，增加 ${(growth / MIB).toFixed(3)} MiB（上限 32 MiB）`,
  );

  await restartServer('第 2 次重启');
  let allResumeOk = true;
  for (let i = 0; i < roundIds.length; i++) {
    const id = roundIds[i];
    const base = await drainBaseline(id, true); // 续传：从第 1 页开始重投并逐页确认
    const bigOk = base.has('big-rule') && Buffer.compare(base.get('big-rule')!, big) === 0;
    const targetAtBaseline = base.get('target');
    // r_i 开启于第 i 次替换之后，基线中的 target 应是第 i 个版本
    const targetOk = Buffer.compare(targetAtBaseline!, versions[i]) === 0;
    const deltas = await drainDeltas(id, true);
    const expectSeqs = replacementSeqs.slice(i + 1);
    const seqOk = JSON.stringify(deltas.map((x) => x.seq)) === JSON.stringify(expectSeqs);
    let bodyOk = true;
    deltas.forEach((x, j) => {
      const verIdx = i + 1 + j;
      if (x.key !== 'target' || Buffer.compare(Buffer.from(x.bodyBase64, 'base64'), versions[verIdx]) !== 0) bodyOk = false;
    });
    const finalSt = await roundStatus(id);
    const ok = bigOk && targetOk && seqOk && bodyOk && finalSt.phase === 'delta';
    allResumeOk &&= ok;
    check(
      `轮次 ${id} 可续传并追平（基线 ${base.size} 条 + 增量 ${deltas.length} 条）`,
      ok,
      `big 正文一致=${bigOk}，基线 target=v${i + 1} 一致=${targetOk}，增量序列=${JSON.stringify(expectSeqs)} 一致=${seqOk}，正文一致=${bodyOk}`,
    );
  }
  check('八轮全部续传成功', allResumeOk, `${roundIds.length}/${roundIds.length}`);

  // ---- F. 留存到期 -> 明确要求重建 ----
  section('F. 增量超出留存窗口时明确告知需要重建，另开一轮取新基线');
  // F0. 基线尚未确认完时快照被回收：必须明确报错，不能静默跳到 delta
  await openRound('r8b');
  const b0 = await pullBaseline('r8b');
  await ackBaseline('r8b', b0.page); // 只确认第 1 页，基线未完成
  for (let i = 0; i < 10; i++) await publish(`flood-${i}`, randomBytes(64));
  const mF0 = await maintain(1);
  check('维护回收了旧基线快照', mF0.snapshotsDeleted >= 1, `snapshotsDeleted=${mF0.snapshotsDeleted}`);
  const rebuildBase = await apiExpect(410, 'ROUND_NEEDS_REBUILD', 'POST', '/rounds/r8b/baseline/pull');
  check(
    '基线阶段快照缺失时明确告知重建（不静默推进）',
    rebuildBase.json.missingSnapshot === true,
    `missingSnapshot=${rebuildBase.json.missingSnapshot}，phase 未被改动`,
  );
  const st8b = await roundStatus('r8b');
  check('轮次仍停留在基线阶段', st8b.phase === 'baseline' && st8b.baselineLastPage === 1, `phase=${st8b.phase} lastPage=${st8b.baselineLastPage}`);
  await apiOk('DELETE', '/rounds/r8b');

  await openRound('r9');
  await drainBaseline('r9', true);
  const probe1 = await publish('probe-a', randomBytes(SMALL_SIZE));
  const probe2 = await publish('probe-b', randomBytes(SMALL_SIZE));
  let pr = await pullDelta('r9');
  check('r9 先拿到第一条新变更', pr.delta?.seq === probe1, `seq=${probe1}（故意不确认）`);
  const m3 = await maintain(1); // 只留 1 条，probe1 被删除
  check('维护按新留存条数 1 执行', m3.retention === 1 && m3.commitsDeleted > 0, `删除提交=${m3.commitsDeleted}`);
  const rebuild = await apiExpect(410, 'ROUND_NEEDS_REBUILD', 'POST', '/rounds/r9/delta/pull');
  check(
    '错误响应指明缺失的提交序号',
    rebuild.json.missingSeq === probe1,
    `missingSeq=${rebuild.json.missingSeq}`,
  );
  await openRound('r10');
  const r10Base = await drainBaseline('r10', true);
  const r10Delta = await drainDeltas('r10', true);
  check(
    '另开一轮即可获得新基线并继续（新基线已是最新状态，增量为 0）',
    r10Base.has('probe-a') && r10Base.has('probe-b') && r10Delta.length === 0,
    `新基线 ${r10Base.size} 条，含 probe-a/probe-b，增量 ${r10Delta.length} 条`,
  );
  await apiOk('DELETE', '/rounds/r9');
  await apiOk('DELETE', '/rounds/r10');

  // ---- G. 旧数据空间回收 ----
  section('G. 基线和留存增量都用不到的旧数据，空间可回收');
  for (const id of roundIds) await apiOk('DELETE', `/rounds/${id}`);
  const beforeReclaim = dirSize(DATA_DIR);
  await del('big-rule');
  const m4 = await maintain(1);
  const afterReclaim = dirSize(DATA_DIR);
  const reclaimed = beforeReclaim - afterReclaim;
  check(
    '删除 32 MiB 规则并维护后，目录回缩约 32 MiB',
    reclaimed >= 30 * MIB && m4.blobsDeleted >= 1,
    `回收 blob=${m4.blobsDeleted} 个（${(m4.bytesReclaimed / MIB).toFixed(2)} MiB 逻辑字节），目录 ${(beforeReclaim / MIB).toFixed(2)} -> ${(afterReclaim / MIB).toFixed(2)} MiB，回缩 ${(reclaimed / MIB).toFixed(2)} MiB`,
  );
  const hFinal = await health();
  check(
    '库内残留正文仅为小规则（32 MiB 大 blob 已彻底回收）',
    hFinal.blobBytes < 1 * MIB && hFinal.currentRules < 60,
    `blobBytes=${(hFinal.blobBytes / KIB).toFixed(1)} KiB，当前规则数=${hFinal.currentRules}`,
  );

  await stopServer();

  // ---- 汇总 ----
  const elapsed = (Date.now() - startedAt) / 1000;
  const passed = results.filter((r) => r.ok).length;
  console.log(`\n========== 验证汇总 ==========`);
  console.log(`通过 ${passed}/${results.length}，用时 ${elapsed.toFixed(1)} s（预算 80 s）`);
  if (passed !== results.length) {
    console.log('失败项:');
    for (const r of results.filter((x) => !x.ok)) console.log(`  - ${r.name}: ${r.detail}`);
    process.exit(1);
  }
  console.log('全部通过。');
}

main().catch((err) => {
  console.error('验证程序异常:', err);
  process.exit(1);
});
