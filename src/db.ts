/**
 * 数据访问层：所有状态都在一个 SQLite 文件里，进程重启后全部保留。
 *
 * 设计要点
 * 1. blob 表按 SHA-256 内容寻址，规则正文只存一份；基线快照通过 blob_id
 *    共享同一份正文，快照本身不复制 32 MiB 数据。
 * 2. commit_log 是唯一的全序提交日志，seq 严格递增；所有订阅者按同一顺序看变更。
 * 3. snapshot / snapshot_entry 是某 seq 上的完整基线，分页读出并逐页确认。
 * 4. round 记录每个订阅者自己的同步游标；未确认的页/变更可原样重投。
 * 5. 维护只删“留存条数之外”的增量，慢订阅者不影响删除决定；其引用的旧增量
 *    若已删，下一次拉取明确返回 ROUND_NEEDS_REBUILD，由订阅者另开一轮。
 * 6. 基线页不整页物化：pullBaseline 只返回条目元数据并“钉住”其引用的正文，
 *    正文由 readBlobChunk 分块读出（SQLite substr 增量读页，不把整个 blob
 *    载入内存）。钉住期间维护的 GC 跳过这些正文，传输结束/断开后
 *    releaseBaselinePage 解钉，无引用正文下一轮维护即可回收。
 */
import { DatabaseSync } from 'node:sqlite';
import { createHash } from 'node:crypto';
import { mkdirSync } from 'node:fs';
import { dirname } from 'node:path';

export interface Config {
  dbPath: string;
  /** 每轮基线默认每页条数（open 时可覆盖） */
  baselinePageSize: number;
  /** 维护时保留的最近增量条数 */
  retention: number;
}

export interface CommitRow {
  seq: number;
  key: string;
  op: 'upsert' | 'delete';
  blob_id: string | null;
  size: number;
  created_at: string;
}

export interface RoundState {
  id: string;
  baseline_seq: number;
  page_size: number;
  phase: 'baseline' | 'delta';
  baseline_last_page: number;
  baseline_total_pages: number;
  baseline_total_entries: number;
  delta_last_seq: number | null;
  created_at: string;
}
export interface BaselinePage {
  page: number;
  totalPages: number;
  totalEntries: number;
  /**
   * 条目只带 blob 引用，不携带正文：整页（可能上百 MiB）从不在内存中物化，
   * 正文由 readBlobChunk 按需分块读出。
   */
  entries: Array<{ key: string; op: 'upsert'; blobId: string; size: number }>;
}

export interface DeltaResult {
  seq: number;
  key: string;
  op: 'upsert' | 'delete';
  body: Buffer | null;
  size: number;
}

export class RuleStore {
  readonly db: DatabaseSync;
  private cfg: Config;
  /** 正在传输中的基线页所引用的正文（blob_id -> 钉住计数），维护的 GC 跳过它们。 */
  private blobPins = new Map<string, number>();
  /** 分块读正文的复用语句（避免每块都新建预编译语句带来的原生内存抖动）。 */
  private readonly stmtBlobChunk: ReturnType<DatabaseSync['prepare']>;

  constructor(cfg: Config) {
    this.cfg = cfg;
    mkdirSync(dirname(cfg.dbPath), { recursive: true });
    this.db = new DatabaseSync(cfg.dbPath);
    // FULL：事务提交时同步落盘，进程被杀/机器掉电后已成功的发布与确认仍有效。
    this.db.exec('PRAGMA journal_mode=WAL');
    this.db.exec('PRAGMA synchronous=FULL');
    this.db.exec('PRAGMA foreign_keys=ON');
    this.db.exec('PRAGMA temp_store=MEMORY');
    this.initSchema();
    this.migrateLegacyForeignKeys();
    this.installConfig('retention', cfg.retention);
    this.installConfig('baseline_page_size', cfg.baselinePageSize);
    this.stmtBlobChunk = this.db.prepare(
      'SELECT substr(body, ?, ?) AS c FROM blob WHERE blob_id=?',
    );
  }

  /**
   * 旧版本若干表带指向 commit_log 的外键，会阻止维护删除慢订阅者仍需要的
   * 旧提交/旧快照。重建为无外键表（轮次改由 seq 缺口检测重建）。
   */
  private migrateLegacyForeignKeys(): void {
    const need = (name: string, pattern: RegExp): boolean => {
      const row = this.db
        .prepare("SELECT sql FROM sqlite_master WHERE type='table' AND name=?")
        .get(name) as { sql: string } | undefined;
      return !!row && pattern.test(row.sql);
    };
    // 旧版 round 表缺少固化的基线页数/条数，或仍带 commit_log 外键：整体重建。
    const roundRow = this.db
      .prepare("SELECT sql FROM sqlite_master WHERE type='table' AND name='round'")
      .get() as { sql: string } | undefined;
    const roundNeedsRebuild =
      !roundRow ||
      /REFERENCES\s+commit_log/i.test(roundRow.sql) ||
      !/baseline_total_pages/.test(roundRow.sql);
    if (
      roundNeedsRebuild ||
      need('snapshot', /REFERENCES\s+commit_log/i) ||
      need('current_state', /REFERENCES\s+commit_log/i)
    ) {
      this.db.exec('PRAGMA foreign_keys=OFF');
      if (roundNeedsRebuild) {
        this.db.exec(`
          DROP TABLE IF EXISTS round_legacy;
          ALTER TABLE round RENAME TO round_legacy;
          CREATE TABLE round (
            id TEXT PRIMARY KEY,
            baseline_seq INTEGER NOT NULL,
            page_size INTEGER NOT NULL,
            phase TEXT NOT NULL DEFAULT 'baseline' CHECK (phase IN ('baseline','delta')),
            baseline_last_page INTEGER NOT NULL DEFAULT 0,
            baseline_total_pages INTEGER NOT NULL DEFAULT 0,
            baseline_total_entries INTEGER NOT NULL DEFAULT 0,
            delta_last_seq INTEGER,
            created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now'))
          );
          INSERT INTO round(id,baseline_seq,page_size,phase,baseline_last_page,
            baseline_total_pages,baseline_total_entries,delta_last_seq,created_at)
          SELECT id,baseline_seq,page_size,phase,baseline_last_page, 0, 0,
            delta_last_seq,created_at FROM round_legacy;
          DROP TABLE round_legacy;
        `);
      }
      if (need('snapshot', /REFERENCES\s+commit_log/i)) {
        this.db.exec(`
          ALTER TABLE snapshot RENAME TO snapshot_legacy;
          CREATE TABLE snapshot (
            snapshot_seq INTEGER PRIMARY KEY,
            entry_count INTEGER NOT NULL,
            created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now'))
          );
          INSERT INTO snapshot SELECT * FROM snapshot_legacy;
          DROP TABLE snapshot_legacy;
        `);
      }
      if (need('current_state', /REFERENCES\s+commit_log/i)) {
        this.db.exec(`
          ALTER TABLE current_state RENAME TO current_state_legacy;
          CREATE TABLE current_state (
            key TEXT PRIMARY KEY,
            last_seq INTEGER NOT NULL,
            blob_id TEXT REFERENCES blob(blob_id),
            op TEXT NOT NULL CHECK (op IN ('upsert','delete')),
            size INTEGER NOT NULL DEFAULT 0
          );
          INSERT INTO current_state SELECT * FROM current_state_legacy;
          DROP TABLE current_state_legacy;
        `);
      }
      this.db.exec('PRAGMA foreign_keys=ON');
    }
  }

  /** 维护允许在运行时改留存条数；未提供则沿用库里的旧值。 */
  configure(opts: { retention?: number; baselinePageSize?: number }): void {
    if (opts.retention !== undefined) {
      this.cfg.retention = opts.retention;
      this.setMeta('retention', String(opts.retention));
    }
    if (opts.baselinePageSize !== undefined) {
      this.cfg.baselinePageSize = opts.baselinePageSize;
      this.setMeta('baseline_page_size', String(opts.baselinePageSize));
    }
  }

  get retention(): number {
    return Number(this.getMeta('retention') ?? this.cfg.retention);
  }

  get defaultPageSize(): number {
    return Number(this.getMeta('baseline_page_size') ?? this.cfg.baselinePageSize);
  }

  private initSchema(): void {
    this.db.exec(`
      CREATE TABLE IF NOT EXISTS meta (
        key TEXT PRIMARY KEY,
        value TEXT NOT NULL
      );

      -- 内容寻址正文：同一份字节（含不同 key 碰巧相同的正文）只存一次
      CREATE TABLE IF NOT EXISTS blob (
        blob_id TEXT PRIMARY KEY,           -- sha256(正文) 的 hex
        body BLOB NOT NULL,
        size INTEGER NOT NULL
      );

      -- 全序提交日志
      CREATE TABLE IF NOT EXISTS commit_log (
        seq INTEGER PRIMARY KEY,            -- 严格递增的提交序号
        key TEXT NOT NULL,
        op TEXT NOT NULL CHECK (op IN ('upsert','delete')),
        blob_id TEXT REFERENCES blob(blob_id),
        size INTEGER NOT NULL DEFAULT 0,
        created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now'))
      );
      CREATE INDEX IF NOT EXISTS idx_commit_blob ON commit_log(blob_id);

      -- 每个 key 的当前已提交状态。
      -- last_seq 不带外键：维护可以删除历史提交，而当前状态仍记录来源序号。
      CREATE TABLE IF NOT EXISTS current_state (
        key TEXT PRIMARY KEY,
        last_seq INTEGER NOT NULL,
        blob_id TEXT REFERENCES blob(blob_id),
        op TEXT NOT NULL CHECK (op IN ('upsert','delete')),
        size INTEGER NOT NULL DEFAULT 0
      );

      -- 基线快照（某 seq 上的完整已提交状态）。
      -- snapshot_seq 不带外键：旧快照指向的提交可能已被留存删除，快照由维护回收。
      CREATE TABLE IF NOT EXISTS snapshot (
        snapshot_seq INTEGER PRIMARY KEY,
        entry_count INTEGER NOT NULL,
        created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now'))
      );
      CREATE TABLE IF NOT EXISTS snapshot_entry (
        snapshot_seq INTEGER NOT NULL REFERENCES snapshot(snapshot_seq),
        key TEXT NOT NULL,
        blob_id TEXT NOT NULL REFERENCES blob(blob_id),
        size INTEGER NOT NULL,
        page_order INTEGER NOT NULL,        -- 全局顺序，分页按它切
        PRIMARY KEY (snapshot_seq, key)
      );

      -- 订阅者各自的同步轮次。
      -- 注意 baseline_seq 不加 REFERENCES 外键：维护可以在慢订阅者仍开着轮次时
      -- 回收旧快照/日志，轮次随后靠 seq/快照缺口收到 ROUND_NEEDS_REBUILD。
      -- total_pages/total_entries 在开轮时固化，之后即使快照被回收也能判断轮次
      -- 基线是否真的确认完，而不是被静默推进到 delta。
      CREATE TABLE IF NOT EXISTS round (
        id TEXT PRIMARY KEY,
        baseline_seq INTEGER NOT NULL,
        page_size INTEGER NOT NULL,
        phase TEXT NOT NULL DEFAULT 'baseline' CHECK (phase IN ('baseline','delta')),
        baseline_last_page INTEGER NOT NULL DEFAULT 0,  -- 已确认到第几页（0=未确认）
        baseline_total_pages INTEGER NOT NULL DEFAULT 0,
        baseline_total_entries INTEGER NOT NULL DEFAULT 0,
        delta_last_seq INTEGER,                          -- 已确认到哪个 seq（NULL=基线刚完成）
        created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now'))
      );
    `);
  }

  private installConfig(key: string, value: number | string): void {
    this.db
      .prepare('INSERT OR IGNORE INTO meta(key,value) VALUES(?,?)')
      .run(key, String(value));
  }

  private setMeta(key: string, value: string): void {
    this.db
      .prepare(
        `INSERT INTO meta(key,value) VALUES(?,?)
         ON CONFLICT(key) DO UPDATE SET value=excluded.value`,
      )
      .run(key, value);
  }

  private getMeta(key: string): string | undefined {
    const row = this.db.prepare('SELECT value FROM meta WHERE key=?').get(key) as
      | { value: string }
      | undefined;
    return row?.value;
  }

  headSeq(): number {
    const row = this.db.prepare('SELECT MAX(seq) AS s FROM commit_log').get() as {
      s: number | null;
    };
    return row.s ?? 0;
  }

  private internBlob(body: Buffer): { id: string; size: number } {
    const id = createHash('sha256').update(body).digest('hex');
    const size = body.length;
    this.db
      .prepare('INSERT OR IGNORE INTO blob(blob_id, body, size) VALUES(?,?,?)')
      .run(id, body, size);
    return { id, size };
  }

  /** 发布（覆盖）一条规则。多进程并发调用时由 SQLite 写事务串行化，seq 即全序。 */
  publish(key: string, body: Buffer): number {
    const { id, size } = this.internBlob(body);
    const tx = this.db.prepare('BEGIN IMMEDIATE');
    try {
      tx.run();
      const seq = this.nextSeqLocked();
      this.db
        .prepare(
          `INSERT INTO commit_log(seq,key,op,blob_id,size) VALUES(?,?, 'upsert', ?,?)`,
        )
        .run(seq, key, id, size);
      this.db
        .prepare(
          `INSERT INTO current_state(key,last_seq,blob_id,op,size)
           VALUES(?,?,?, 'upsert', ?)
           ON CONFLICT(key) DO UPDATE SET last_seq=excluded.last_seq,
             blob_id=excluded.blob_id, op='upsert', size=excluded.size`,
        )
        .run(key, seq, id, size);
      this.db.prepare('COMMIT').run();
      return seq;
    } catch (err) {
      this.db.prepare('ROLLBACK').run();
      throw err;
    }
  }

  /** 删除一条规则；key 不存在时返回 null，不产生提交。 */
  delete(key: string): number | null {
    const tx = this.db.prepare('BEGIN IMMEDIATE');
    try {
      tx.run();
      const cur = this.db
        .prepare('SELECT key FROM current_state WHERE key=? AND op=?')
        .get(key, 'upsert') as { key: string } | undefined;
      if (!cur) {
        this.db.prepare('ROLLBACK').run();
        return null;
      }
      const seq = this.nextSeqLocked();
      this.db
        .prepare(
          `INSERT INTO commit_log(seq,key,op,blob_id,size) VALUES(?,?, 'delete', NULL, 0)`,
        )
        .run(seq, key);
      this.db
        .prepare(
          `INSERT INTO current_state(key,last_seq,blob_id,op,size)
           VALUES(?,?,NULL,'delete',0)
           ON CONFLICT(key) DO UPDATE SET last_seq=excluded.last_seq,
             blob_id=NULL, op='delete', size=0`,
        )
        .run(key, seq);
      this.db.prepare('COMMIT').run();
      return seq;
    } catch (err) {
      this.db.prepare('ROLLBACK').run();
      throw err;
    }
  }

  private nextSeqLocked(): number {
    const row = this.db.prepare('SELECT MAX(seq) AS s FROM commit_log').get() as {
      s: number | null;
    };
    return (row.s ?? 0) + 1;
  }

  /** 开启一轮同步：以当前完整已提交状态为基线建快照（复用已有快照）。 */
  openRound(id: string, pageSize?: number): RoundState {
    const size = pageSize && pageSize > 0 ? pageSize : this.defaultPageSize;
    const tx = this.db.prepare('BEGIN IMMEDIATE');
    try {
      tx.run();
      const head = this.headSeq();
      if (head > 0) {
        const snap = this.db
          .prepare('SELECT snapshot_seq FROM snapshot WHERE snapshot_seq=?')
          .get(head) as { snapshot_seq: number } | undefined;
        if (!snap) {
          // 快照条目只存 blob_id 引用，正文仍在 blob 表里共享，不复制字节。
          this.db
            .prepare('INSERT INTO snapshot(snapshot_seq, entry_count) SELECT ?, COUNT(*) FROM current_state WHERE op=?')
            .run(head, 'upsert');
          this.db
            .prepare(
              `INSERT INTO snapshot_entry(snapshot_seq,key,blob_id,size,page_order)
               SELECT ?, key, blob_id, size,
                 ROW_NUMBER() OVER (ORDER BY key, last_seq) - 1
               FROM current_state WHERE op='upsert'`,
            )
            .run(head);
        }
      }
      const entryCount =
        (
          this.db
            .prepare('SELECT entry_count FROM snapshot WHERE snapshot_seq=?')
            .get(head) as { entry_count: number } | undefined
        )?.entry_count ?? 0;
      const totalPages = entryCount === 0 ? 0 : Math.ceil(entryCount / size);
      this.db
        .prepare(
          `INSERT INTO round(id,baseline_seq,page_size,baseline_total_pages,baseline_total_entries)
           VALUES(?,?,?,?,?)`,
        )
        .run(id, head, size, totalPages, entryCount);
      this.db.prepare('COMMIT').run();
      return this.getRound(id)!;
    } catch (err) {
      this.db.prepare('ROLLBACK').run();
      throw err;
    }
  }

  getRound(id: string): RoundState | null {
    const row = this.db
      .prepare('SELECT * FROM round WHERE id=?')
      .get(id) as RoundState | undefined;
    return row ?? null;
  }

  listRounds(): RoundState[] {
    return this.db
      .prepare('SELECT * FROM round ORDER BY created_at, id')
      .all() as unknown as RoundState[];
  }

  closeRound(id: string): boolean {
    const info = this.db.prepare('DELETE FROM round WHERE id=?').run(id);
    return info.changes > 0;
  }

  private snapshotEntryCount(snapshotSeq: number): number | null {
    if (snapshotSeq === 0) return 0;
    const row = this.db
      .prepare('SELECT entry_count FROM snapshot WHERE snapshot_seq=?')
      .get(snapshotSeq) as { entry_count: number } | undefined;
    return row ? row.entry_count : null; // null = 快照已被维护回收
  }

  /**
   * 拉取基线的下一页（供流式传输）。未确认的页原样重投（返回同一页）。
   * 空基线直接把轮次推进到 delta 阶段。
   * 基线尚未确认完而快照已被回收时，明确告知该轮需要重建。
   *
   * 返回的页面只含条目元数据，并**钉住**其引用的全部正文：即使维护随后
   * 回收了快照/提交/正文，传输方也能把开轮版本完整传完。传输结束或连接
   * 断开后必须调用 releaseBaselinePage 解除钉住（正文随后可被维护回收）。
   */
  pullBaseline(id: string): BaselinePage | { phase: 'delta' } {
    const round = this.requireRound(id);
    if (round.phase !== 'baseline') return { phase: 'delta' };
    const totalEntries = this.snapshotEntryCount(round.baseline_seq);
    const totalPages = round.baseline_total_pages;
    if (totalEntries === null) {
      if (round.baseline_last_page >= totalPages && totalPages > 0) {
        // 理论上最后一页确认时就会切到 delta；兜底保护
        this.db.prepare("UPDATE round SET phase='delta' WHERE id=?").run(id);
        return { phase: 'delta' };
      }
      throw new HttpError(
        410,
        'ROUND_NEEDS_REBUILD',
        `基线快照（seq=${round.baseline_seq}）已被维护回收，请另开一轮获取新基线`,
        { baselineSeq: round.baseline_seq, missingSnapshot: true },
      );
    }
    if (totalEntries === 0) {
      this.db.prepare("UPDATE round SET phase='delta' WHERE id=?").run(id);
      return { phase: 'delta' };
    }
    const nextPage = round.baseline_last_page + 1; // 未确认则重投同一页
    const offset = (nextPage - 1) * round.page_size;
    // 只取条目元数据（不含正文）：一页正文可能上百 MiB，留到传输时分块读。
    const rows = this.db
      .prepare(
        `SELECT se.key, se.blob_id, se.size
         FROM snapshot_entry se
         WHERE se.snapshot_seq=?
         ORDER BY se.page_order
         LIMIT ? OFFSET ?`,
      )
      .all(round.baseline_seq, round.page_size, offset) as Array<{
      key: string;
      blob_id: string;
      size: number;
    }>;
    const entries = rows.map((r) => ({
      key: r.key,
      op: 'upsert' as const,
      blobId: r.blob_id,
      size: r.size,
    }));
    // 钉住本页引用的正文，随后无论维护怎么裁剪都能完整读出开轮版本。
    this.pinBlobs(entries.map((e) => e.blobId));
    return { page: nextPage, totalPages, totalEntries, entries };
  }

  /** 页面传输完成或连接断开后调用：解除正文钉住，无引用正文可被后续维护回收。 */
  releaseBaselinePage(page: BaselinePage): void {
    this.unpinBlobs(page.entries.map((e) => e.blobId));
  }

  /**
   * 分块读取正文。offset 为 0 基。SQLite 的 substr 对直接来自列的 blob
   * 只读取命中的页，不会把整个 blob 物化进内存，因此再大的正文也能
   * 以恒定内存流式读出。
   */
  readBlobChunk(blobId: string, offset: number, length: number): Buffer {
    const row = this.stmtBlobChunk.get(offset + 1, length, blobId) as
      | { c: Uint8Array | null }
      | undefined;
    if (!row || row.c === null) {
      // 正常路径不会发生：调用前页面已钉住该正文，维护不会回收它。
      throw new Error(`正文 ${blobId} 缺失（可能已被回收）`);
    }
    return Buffer.from(row.c.buffer, row.c.byteOffset, row.c.byteLength);
  }

  private pinBlobs(ids: Iterable<string>): void {
    for (const id of ids) this.blobPins.set(id, (this.blobPins.get(id) ?? 0) + 1);
  }

  private unpinBlobs(ids: Iterable<string>): void {
    for (const id of ids) {
      const n = this.blobPins.get(id);
      if (n === undefined) continue;
      if (n <= 1) this.blobPins.delete(id);
      else this.blobPins.set(id, n - 1);
    }
  }

  /** 确认基线某一页；最后一页确认完，轮次进入 delta 阶段。 */
  ackBaseline(id: string, page: number): RoundState {
    const round = this.requireRound(id);
    if (round.phase !== 'baseline') {
      throw new HttpError(409, 'ROUND_NOT_IN_BASELINE', '该轮已进入增量阶段');
    }
    const totalPages = round.baseline_total_pages;
    if (!Number.isInteger(page) || page < 1 || page > totalPages) {
      throw new HttpError(400, 'BAD_PAGE', `页码应在 1..${totalPages} 之间`);
    }
    if (page !== round.baseline_last_page + 1) {
      throw new HttpError(
        400,
        'OUT_OF_ORDER_ACK',
        `下一个待确认页是 ${round.baseline_last_page + 1}`,
      );
    }
    if (page === totalPages) {
      this.db
        .prepare(
          "UPDATE round SET baseline_last_page=?, phase='delta', delta_last_seq=? WHERE id=?",
        )
        .run(page, round.baseline_seq, id);
    } else {
      this.db
        .prepare('UPDATE round SET baseline_last_page=? WHERE id=?')
        .run(page, id);
    }
    return this.requireRound(id);
  }

  /**
   * 拉取基线之后的下一条变更，按提交顺序逐条投递；未确认则原样重投同一条。
   * 所需增量已被维护删除时，明确告知该轮需要重建。
   */
  pullDelta(id: string): DeltaResult | { caughtUp: true } {
    const round = this.requireRound(id);
    if (round.phase === 'baseline') {
      throw new HttpError(
        409,
        'BASELINE_NOT_DONE',
        '基线尚未全部确认，不能拉取增量',
      );
    }
    const nextSeq = (round.delta_last_seq ?? round.baseline_seq) + 1;
    const row = this.db
      .prepare(
        `SELECT c.seq, c.key, c.op, c.blob_id, c.size, b.body
         FROM commit_log c LEFT JOIN blob b ON b.blob_id = c.blob_id
         WHERE c.seq=?`,
      )
      .get(nextSeq) as
      | (CommitRow & { body: Uint8Array | null })
      | undefined;
    if (!row) {
      // 缺口判定：日志头已越过该序号，说明这条增量被维护删除了。
      if (this.headSeq() >= nextSeq) {
        throw new HttpError(
          410,
          'ROUND_NEEDS_REBUILD',
          `序号 ${nextSeq} 的增量已超出留存窗口，请另开一轮获取新基线`,
          { baselineSeq: round.baseline_seq, missingSeq: nextSeq },
        );
      }
      return { caughtUp: true };
    }
    return {
      seq: row.seq,
      key: row.key,
      op: row.op,
      body: row.op === 'upsert' && row.body ? Buffer.from(row.body) : null,
      size: row.size,
    };
  }

  /** 确认一条增量；必须按提交顺序确认。 */
  ackDelta(id: string, seq: number): RoundState {
    const round = this.requireRound(id);
    if (round.phase === 'baseline') {
      throw new HttpError(409, 'BASELINE_NOT_DONE', '基线尚未全部确认');
    }
    const expect = (round.delta_last_seq ?? round.baseline_seq) + 1;
    if (!Number.isInteger(seq) || seq !== expect) {
      throw new HttpError(
        400,
        'OUT_OF_ORDER_ACK',
        `下一个待确认增量序号是 ${expect}`,
      );
    }
    const exists = this.db.prepare('SELECT 1 FROM commit_log WHERE seq=?').get(seq);
    if (!exists) {
      throw new HttpError(
        410,
        'ROUND_NEEDS_REBUILD',
        `序号 ${seq} 的增量已超出留存窗口，请另开一轮获取新基线`,
        { baselineSeq: round.baseline_seq, missingSeq: seq },
      );
    }
    this.db.prepare('UPDATE round SET delta_last_seq=? WHERE id=?').run(seq, id);
    return this.requireRound(id);
  }

  private requireRound(id: string): RoundState {
    const round = this.getRound(id);
    if (!round) {
      throw new HttpError(404, 'ROUND_NOT_FOUND', `轮次 ${id} 不存在`);
    }
    return round;
  }

  /**
   * 维护：
   *  - 只保留最近 retention 条增量（慢订阅者不延长该窗口）；
   *  - 删除不再被任何快照/当前状态/留存日志引用的快照与 blob；
   *  - WAL 回卷；无基线页在传输时再 VACUUM 归还空闲页。
   * 留存裁剪（删除）总是立即执行；VACUUM 是全文件重建，会瞬时物化最大的
   *  blob 行（约 2 倍大小），因此有下载连接钉住正文时推迟到下一轮维护，
   * 避免与流式传输的内存叠加推高峰值 RSS。
   * 返回维护明细。
   */
  maintain(opts: { retention?: number } = {}): {
    retention: number;
    commitsDeleted: number;
    snapshotsDeleted: number;
    blobsDeleted: number;
    bytesReclaimed: number;
    headSeq: number;
    oldestSeq: number;
    vacuumDeferred: boolean;
  } {
    if (opts.retention !== undefined) this.configure({ retention: opts.retention });
    const keep = this.retention;
    const tx = this.db.prepare('BEGIN IMMEDIATE');
    tx.run();
    try {
      const head = this.headSeq();
      const cutoff = head - keep; // 删除 seq <= cutoff 的提交
      let commitsDeleted = 0;
      let snapshotsDeleted = 0;
      let blobsDeleted = 0;
      let bytesReclaimed = 0;

      if (cutoff >= 1) {
        // 快照只允许指向仍留存的 seq；失效快照整体删除（其条目引用的 blob
        // 走引用计数 GC，仍被别处引用的正文不会被删）。
        const deadSnaps = this.db
          .prepare('SELECT snapshot_seq FROM snapshot WHERE snapshot_seq<=?')
          .all(cutoff) as Array<{ snapshot_seq: number }>;
        for (const s of deadSnaps) {
          this.db.prepare('DELETE FROM snapshot_entry WHERE snapshot_seq=?').run(s.snapshot_seq);
          this.db.prepare('DELETE FROM snapshot WHERE snapshot_seq=?').run(s.snapshot_seq);
          snapshotsDeleted++;
        }
        const del = this.db.prepare('DELETE FROM commit_log WHERE seq<=?').run(cutoff);
        commitsDeleted = Number(del.changes);
      }

      // 引用计数 GC：blob 必须同时不被 留存日志 / 当前状态 / 任何快照条目 引用。
      const dead = this.db
        .prepare(
          `SELECT bl.blob_id, bl.size FROM blob bl
           WHERE NOT EXISTS (SELECT 1 FROM commit_log c WHERE c.blob_id = bl.blob_id)
             AND NOT EXISTS (SELECT 1 FROM current_state cs WHERE cs.blob_id = bl.blob_id)
             AND NOT EXISTS (SELECT 1 FROM snapshot_entry se WHERE se.blob_id = bl.blob_id)`,
        )
        .all() as Array<{ blob_id: string; size: number }>;
      for (const d of dead) {
        // 下载连接正在传输引用它的基线页：跳过本轮回收，传完/断开后下轮再收。
        if (this.blobPins.has(d.blob_id)) continue;
        this.db.prepare('DELETE FROM blob WHERE blob_id=?').run(d.blob_id);
        blobsDeleted++;
        bytesReclaimed += d.size;
      }
      this.db.prepare('COMMIT').run();

      // 事务外执行空间回收：先把 WAL 合并回主库；无基线页在传输时才 VACUUM。
      this.db.exec('PRAGMA wal_checkpoint(TRUNCATE)');
      const vacuumDeferred = this.blobPins.size > 0;
      if (!vacuumDeferred) {
        this.db.exec('VACUUM');
        this.db.exec('PRAGMA wal_checkpoint(TRUNCATE)');
      }

      const oldest = this.db.prepare('SELECT MIN(seq) AS s FROM commit_log').get() as {
        s: number | null;
      };
      return {
        retention: keep,
        commitsDeleted,
        snapshotsDeleted,
        blobsDeleted,
        bytesReclaimed,
        headSeq: head,
        oldestSeq: oldest.s ?? 0,
        vacuumDeferred,
      };
    } catch (err) {
      try {
        this.db.prepare('ROLLBACK').run();
      } catch {
        /* 事务可能已结束 */
      }
      throw err;
    }
  }

  stats(): {
    headSeq: number;
    currentRules: number;
    blobCount: number;
    blobBytes: number;
    snapshotCount: number;
    roundCount: number;
    retention: number;
  } {
    const head = this.headSeq();
    const currentRules = (
      this.db
        .prepare("SELECT COUNT(*) AS n FROM current_state WHERE op='upsert'")
        .get() as { n: number }
    ).n;
    const blobAgg = this.db
      .prepare('SELECT COUNT(*) AS n, COALESCE(SUM(size),0) AS b FROM blob')
      .get() as { n: number; b: number };
    const snapshotCount = (
      this.db.prepare('SELECT COUNT(*) AS n FROM snapshot').get() as { n: number }
    ).n;
    const roundCount = (this.db.prepare('SELECT COUNT(*) AS n FROM round').get() as {
      n: number;
    }).n;
    return {
      headSeq: head,
      currentRules,
      blobCount: blobAgg.n,
      blobBytes: blobAgg.b,
      snapshotCount,
      roundCount,
      retention: this.retention,
    };
  }

  close(): void {
    try {
      this.db.exec('PRAGMA wal_checkpoint(TRUNCATE)');
    } catch {
      /* 关闭时尽力而为 */
    }
    this.db.close();
  }
}

export class HttpError extends Error {
  constructor(
    readonly status: number,
    readonly code: string,
    message: string,
    readonly extra?: Record<string, unknown>,
  ) {
    super(message);
  }
}
