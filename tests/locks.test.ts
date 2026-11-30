import { describe, it, expect } from 'vitest';
import pg from 'pg';
import process from 'node:process';
import { buildLockTree, collectLockTree, LOCK_STATEMENT_TIMEOUT_MS, type LockRow } from '../src/collectors/locks.js';

const row = (pid: number, over: Partial<LockRow> = {}): LockRow => ({
  pid,
  blocked_by: [],
  usename: 'app',
  application_name: `app-${pid}`,
  state: 'active',
  wait_event_type: null,
  wait_event: null,
  query: `SELECT ${pid}`,
  xact_age_ms: 1000,
  wait_ms: null,
  locktype: null,
  mode: null,
  relation: null,
  ...over,
});

const waiting = (pid: number, by: number[], over: Partial<LockRow> = {}): LockRow =>
  row(pid, {
    blocked_by: by,
    wait_event_type: 'Lock',
    wait_event: 'transactionid',
    wait_ms: 500,
    locktype: 'transactionid',
    mode: 'ShareLock',
    ...over,
  });

describe('buildLockTree', () => {
  it('returns an empty report when nothing is blocked', () => {
    expect(buildLockTree([])).toEqual({ blocked_sessions: 0, deadlock_suspected: false, root_blockers: [], waiters: [] });
    // Sessions present but nobody waiting.
    expect(buildLockTree([row(1), row(2, { blocked_by: null })]).blocked_sessions).toBe(0);
  });

  it('attributes a single waiter to its holder', () => {
    const r = buildLockTree([
      row(10, { state: 'idle in transaction', xact_age_ms: 42_000.4, query: "SELECT * FROM tenants WHERE id = 'abc' FOR UPDATE" }),
      waiting(11, [10], { wait_ms: 1234.6, query: "UPDATE tenants SET plan = 'pro' WHERE id = 'abc'" }),
    ]);
    expect(r.blocked_sessions).toBe(1);
    expect(r.deadlock_suspected).toBe(false);
    expect(r.root_blockers).toEqual([
      {
        pid: 10, known: true, usename: 'app', application_name: 'app-10', state: 'idle in transaction',
        query: 'SELECT * FROM tenants WHERE id = $1 FOR UPDATE', xact_age_ms: 42_000,
        blocked_count: 1, max_wait_ms: 1235, in_cycle: false,
      },
    ]);
    expect(r.waiters[0]).toMatchObject({
      pid: 11, direct_blockers: [10], root_blockers: [10], wait_ms: 1235,
      query: 'UPDATE tenants SET plan = $1 WHERE id = $1',
      lock: { locktype: 'transactionid', mode: 'ShareLock', relation: null },
    });
  });

  it('resolves a multi-hop chain to the single root blocker', () => {
    // 1 waits on 2, 2 on 3, 3 on 4; 4 is not waiting.
    const r = buildLockTree([
      row(4, { state: 'idle in transaction' }),
      waiting(3, [4], { wait_ms: 4000 }),
      waiting(2, [3], { wait_ms: 3000 }),
      waiting(1, [2], { wait_ms: 2000 }),
    ]);
    expect(r.root_blockers.map((b) => b.pid)).toEqual([4]);
    expect(r.root_blockers[0]).toMatchObject({ blocked_count: 3, max_wait_ms: 4000 });
    const byPid = Object.fromEntries(r.waiters.map((w) => [w.pid, w]));
    expect(byPid[1]).toMatchObject({ direct_blockers: [2], root_blockers: [4] });
    expect(byPid[2]).toMatchObject({ direct_blockers: [3], root_blockers: [4] });
    expect(byPid[3]).toMatchObject({ direct_blockers: [4], root_blockers: [4] });
    // Longest wait first.
    expect(r.waiters.map((w) => w.pid)).toEqual([3, 2, 1]);
  });

  it('reports several roots, ordered by how many sessions they block', () => {
    const r = buildLockTree([
      row(1), row(2),
      waiting(10, [1]),
      waiting(11, [2]), waiting(12, [2]), waiting(13, [11]),
    ]);
    expect(r.root_blockers.map((b) => [b.pid, b.blocked_count])).toEqual([[2, 3], [1, 1]]);
  });

  it('handles a waiter blocked by two sessions, and shared roots', () => {
    const r = buildLockTree([row(1), row(2), waiting(3, [1, 2]), waiting(4, [3])]);
    expect(r.waiters.find((w) => w.pid === 4)?.root_blockers).toEqual([1, 2]);
    expect(r.root_blockers.map((b) => [b.pid, b.blocked_count])).toEqual([[1, 2], [2, 2]]);
  });

  it('terminates on a deadlock cycle and flags it', () => {
    const r = buildLockTree([waiting(1, [2]), waiting(2, [1]), waiting(3, [1])]);
    expect(r.deadlock_suspected).toBe(true);
    expect(r.root_blockers.filter((b) => b.in_cycle).map((b) => b.pid)).toEqual([1, 2]);
    expect(r.waiters.find((w) => w.pid === 3)?.root_blockers).toEqual([1, 2]);
  });

  it('ignores self references and duplicate edges', () => {
    const r = buildLockTree([row(1), waiting(2, [2, 1, 1])]);
    expect(r.deadlock_suspected).toBe(false);
    expect(r.waiters[0].direct_blockers).toEqual([1]);
    expect(r.root_blockers.map((b) => b.pid)).toEqual([1]);
  });

  it('reports a blocker that is not visible in pg_stat_activity', () => {
    // e.g. a backend in another database or one that just exited.
    const r = buildLockTree([waiting(5, [999])]);
    expect(r.root_blockers).toEqual([
      {
        pid: 999, known: false, usename: null, application_name: null, state: null, query: null,
        xact_age_ms: null, blocked_count: 1, max_wait_ms: 500, in_cycle: false,
      },
    ]);
  });

  it('is null-safe for every optional column (PG < 14: no waitstart, no lock row)', () => {
    const r = buildLockTree([
      row(1, { usename: null, application_name: null, state: null, query: null, xact_age_ms: null }),
      waiting(2, [1], {
        usename: null, application_name: null, query: null, wait_ms: null,
        wait_event_type: null, wait_event: null, locktype: null, mode: null, relation: null,
      }),
    ]);
    expect(r.waiters[0]).toMatchObject({
      query: null, wait_ms: null, wait_event: null, lock: null, usename: null, application_name: null,
    });
    expect(r.root_blockers[0]).toMatchObject({ query: null, xact_age_ms: null, max_wait_ms: null, blocked_count: 1 });
  });

  it('clamps negative or non-finite durations instead of emitting NaN', () => {
    const r = buildLockTree([
      row(1, { xact_age_ms: -5 }),
      waiting(2, [1], { wait_ms: Number.NaN }),
      waiting(3, [1], { wait_ms: -1 }),
    ]);
    expect(r.root_blockers[0].xact_age_ms).toBe(0);
    expect(r.waiters.map((w) => w.wait_ms).sort()).toEqual([0, null]);
    expect(r.root_blockers[0].max_wait_ms).toBe(0);
  });

  it('never exposes literals from blocked or blocking queries', () => {
    const r = buildLockTree([
      row(1, { query: "UPDATE accounts SET balance = 99999 WHERE email = 'alice@example.com'" }),
      waiting(2, [1], { query: "SELECT * FROM accounts WHERE email = 'alice@example.com' FOR UPDATE" }),
    ]);
    expect(JSON.stringify(r)).not.toMatch(/alice|99999/);
  });

  it('handles the largest input the collector returns (MAX_SESSIONS = 200) as one chain', () => {
    // The SQL caps rows at 200; reach sets are memoized but O(n^2) in the
    // worst case, which is ~20 ms at this size.
    const rows: LockRow[] = [row(1)];
    for (let i = 2; i <= 200; i++) rows.push(waiting(i, [i - 1]));
    const start = Date.now();
    const r = buildLockTree(rows);
    expect(r.root_blockers).toHaveLength(1);
    expect(r.root_blockers[0].blocked_count).toBe(199);
    expect(r.waiters.every((w) => w.root_blockers[0] === 1)).toBe(true);
    expect(Date.now() - start).toBeLessThan(1000);
  });
});

describe('collectLockTree transaction guard', () => {
  function fakePool(opts: { failOn?: RegExp; rollbackFails?: boolean } = {}) {
    const calls: string[] = [];
    const released: unknown[] = [];
    const client = {
      query: async (sql: string) => {
        calls.push(sql);
        if (/^ROLLBACK/.test(sql) && opts.rollbackFails) throw new Error('connection lost');
        if (opts.failOn?.test(sql)) throw new Error('canceling statement due to statement timeout');
        return { rows: [] as LockRow[] };
      },
      release: (arg?: unknown) => { released.push(arg); },
    };
    return { calls, released, pool: { connect: async () => client } as unknown as pg.Pool };
  }

  it('runs read-only with a 100ms local statement_timeout and commits', async () => {
    const { calls, pool, released } = fakePool();
    const r = await collectLockTree(pool);
    expect(LOCK_STATEMENT_TIMEOUT_MS).toBe(100);
    expect(calls[0]).toBe('BEGIN READ ONLY');
    expect(calls[1]).toBe("SET LOCAL statement_timeout = '100ms'");
    expect(calls[2]).toMatch(/pg_blocking_pids/);
    expect(calls[3]).toBe('COMMIT');
    expect(r.blocked_sessions).toBe(0);
    expect(released).toEqual([false]);
  });

  it('rolls back, rethrows and returns the client when the query times out', async () => {
    const { calls, pool, released } = fakePool({ failOn: /pg_blocking_pids/ });
    await expect(collectLockTree(pool)).rejects.toThrow(/statement timeout/);
    expect(calls.at(-1)).toBe('ROLLBACK');
    expect(released).toEqual([false]);
  });

  it('discards the connection when ROLLBACK itself fails', async () => {
    const { pool, released } = fakePool({ failOn: /pg_blocking_pids/, rollbackFails: true });
    await expect(collectLockTree(pool)).rejects.toThrow(/statement timeout/);
    expect(released).toEqual([true]);
  });
});

// ---------------------------------------------------------------------------
// Against a real database (skipped when none is reachable): a live
// holder -> waiter -> waiter chain is attributed to the right root.
// ---------------------------------------------------------------------------

async function dbReachable(cs: string | undefined): Promise<boolean> {
  if (!cs) return false;
  const c = new pg.Client({ connectionString: cs, connectionTimeoutMillis: 2000 });
  try {
    await c.connect();
    await c.query('SELECT 1');
    await c.end();
    return true;
  } catch {
    try { await c.end(); } catch { /* ignore */ }
    return false;
  }
}

const cs = process.env.ADMIN_DATABASE_URL;
const d = (await dbReachable(cs)) ? describe : describe.skip;

d('integration: collectLockTree on a live chain', () => {
  const sleep = (ms: number): Promise<void> => new Promise((r) => setTimeout(r, ms));

  it('finds the root blocker and both waiters, then reports nothing after rollback', async () => {
    const pool = new pg.Pool({ connectionString: cs, max: 2 });
    const mk = async (name: string): Promise<pg.Client> => {
      const c = new pg.Client({ connectionString: cs, application_name: name });
      await c.connect();
      return c;
    };
    const table = `lock_test_${process.pid}`;
    const admin = await mk('locktest-admin');
    await admin.query(`CREATE TABLE ${table} (id int PRIMARY KEY, v int)`);
    await admin.query(`INSERT INTO ${table} VALUES (1, 0), (2, 0)`);
    const a = await mk('locktest-a');
    const b = await mk('locktest-b');
    const c = await mk('locktest-c');
    let pendingB: Promise<unknown> = Promise.resolve();
    let pendingC: Promise<unknown> = Promise.resolve();
    try {
      await a.query('BEGIN');
      await a.query(`SELECT * FROM ${table} WHERE id = 1 FOR UPDATE`);
      await b.query('BEGIN');
      pendingB = b.query(`UPDATE ${table} SET v = 1 WHERE id = 1`).catch(() => undefined);
      await sleep(200);
      await c.query('BEGIN');
      pendingC = c.query(`UPDATE ${table} SET v = 2 WHERE id = 1`).catch(() => undefined);
      await sleep(300);

      const report = await collectLockTree(pool);
      const waiter = (name: string) => report.waiters.find((w) => w.application_name === name);
      expect(report.root_blockers).toHaveLength(1);
      const root = report.root_blockers[0];
      expect(root).toMatchObject({ application_name: 'locktest-a', state: 'idle in transaction', blocked_count: 2, in_cycle: false });
      expect(waiter('locktest-b')?.root_blockers).toEqual([root.pid]);
      expect(waiter('locktest-c')?.root_blockers).toEqual([root.pid]);
      expect(waiter('locktest-b')?.direct_blockers).toEqual([root.pid]);
      expect(waiter('locktest-b')?.wait_ms).toBeGreaterThan(100);
    } finally {
      // Release in chain order so each waiter finishes before the next rollback.
      await a.query('ROLLBACK').catch(() => undefined);
      await pendingB;
      await b.query('ROLLBACK').catch(() => undefined);
      await pendingC;
      await c.query('ROLLBACK').catch(() => undefined);
      await Promise.all([a.end(), b.end(), c.end()]);
      await admin.query(`DROP TABLE ${table}`);
      await admin.end();
    }
    const after = await collectLockTree(pool);
    expect(after.waiters.filter((w) => w.application_name?.startsWith('locktest-'))).toEqual([]);
    await pool.end();
  });
});
