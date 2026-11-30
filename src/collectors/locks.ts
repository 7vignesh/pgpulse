import type pg from 'pg';
import { normalizeQuery } from './normalize.js';

/**
 * Lock-tree collector: who is blocked, by whom, on what, and for how long.
 *
 * Sources:
 *   - pg_stat_activity            session state, query text, transaction age
 *   - pg_blocking_pids(pid)       direct blockers (includes sessions queued
 *                                 ahead on the same lock, not just holders)
 *   - pg_locks (granted = false)  locktype / mode / relation / waitstart
 *
 * The query runs in a READ ONLY transaction with SET LOCAL statement_timeout =
 * 100ms, so diagnostics can never pile onto a database that is already in
 * trouble. SET LOCAL is transaction scoped, which also makes it safe through
 * PgBouncer transaction mode.
 *
 * Version notes: pg_locks.waitstart exists from PostgreSQL 14. It is read via
 * to_jsonb() so the same SQL parses on older servers; where it is NULL the wait
 * is approximated by pg_stat_activity.state_change (when the session last went
 * active). pg_blocking_pids needs 9.6+.
 *
 * Everything after the SQL (buildLockTree) is pure and unit tested.
 */

export const LOCK_STATEMENT_TIMEOUT_MS = 100;
const MAX_SESSIONS = 200;

export interface LockRow {
  pid: number;
  blocked_by: number[] | null;
  usename: string | null;
  application_name: string | null;
  state: string | null;
  wait_event_type: string | null;
  wait_event: string | null;
  query: string | null;
  xact_age_ms: number | null;
  wait_ms: number | null;
  locktype: string | null;
  mode: string | null;
  relation: string | null;
}

export interface Waiter {
  pid: number;
  usename: string | null;
  application_name: string | null;
  query: string | null;
  wait_ms: number | null;
  wait_event_type: string | null;
  wait_event: string | null;
  lock: { locktype: string | null; mode: string | null; relation: string | null } | null;
  direct_blockers: number[];
  root_blockers: number[];
}

export interface RootBlocker {
  pid: number;
  /** false when the blocker is not visible in pg_stat_activity (other database, backend gone). */
  known: boolean;
  usename: string | null;
  application_name: string | null;
  state: string | null;
  query: string | null;
  xact_age_ms: number | null;
  /** Sessions waiting on this one, directly or transitively. */
  blocked_count: number;
  max_wait_ms: number | null;
  /** Part of a wait cycle (deadlock not yet resolved by deadlock_timeout). */
  in_cycle: boolean;
}

export interface LockReport {
  blocked_sessions: number;
  deadlock_suspected: boolean;
  root_blockers: RootBlocker[];
  waiters: Waiter[];
}

const LOCK_SQL = `
WITH s AS (
  SELECT a.pid, pg_blocking_pids(a.pid) AS blocked_by, a.usename, a.application_name,
         a.state, a.wait_event_type, a.wait_event, a.query, a.xact_start, a.state_change
    FROM pg_stat_activity a
   WHERE a.datname = current_database()
     AND a.backend_type = 'client backend'
     AND a.pid <> pg_backend_pid()
), involved AS (
  SELECT pid FROM s WHERE cardinality(blocked_by) > 0
  UNION
  SELECT unnest(blocked_by) FROM s
)
SELECT s.pid, s.blocked_by, s.usename, s.application_name, s.state,
       s.wait_event_type, s.wait_event, s.query,
       (EXTRACT(EPOCH FROM clock_timestamp() - s.xact_start) * 1000)::float8 AS xact_age_ms,
       CASE WHEN cardinality(s.blocked_by) > 0
            THEN (EXTRACT(EPOCH FROM clock_timestamp() - COALESCE(w.waitstart, s.state_change)) * 1000)::float8
       END AS wait_ms,
       w.locktype, w.mode, w.relation
  FROM s
  JOIN involved i ON i.pid = s.pid
  LEFT JOIN LATERAL (
    SELECT l.locktype, l.mode, l.relation::regclass::text AS relation,
           (to_jsonb(l) ->> 'waitstart')::timestamptz AS waitstart
      FROM pg_locks l
     WHERE l.pid = s.pid AND NOT l.granted
     LIMIT 1
  ) w ON cardinality(s.blocked_by) > 0
 ORDER BY s.pid
 LIMIT ${MAX_SESSIONS}`;

export async function collectLockTree(pool: Pick<pg.Pool, 'connect'>): Promise<LockReport> {
  const client = await pool.connect();
  let broken = false;
  try {
    await client.query('BEGIN READ ONLY');
    await client.query(`SET LOCAL statement_timeout = '${LOCK_STATEMENT_TIMEOUT_MS}ms'`);
    const { rows } = await client.query<LockRow>(LOCK_SQL);
    await client.query('COMMIT');
    return buildLockTree(rows);
  } catch (err) {
    try {
      await client.query('ROLLBACK');
    } catch {
      broken = true; // do not return a client in an unknown state to the pool
    }
    throw err;
  } finally {
    client.release(broken);
  }
}

// ---------------------------------------------------------------------------
// Pure graph logic
// ---------------------------------------------------------------------------

const ms = (v: number | null | undefined): number | null =>
  typeof v === 'number' && Number.isFinite(v) ? Math.max(0, Math.round(v)) : null;

/**
 * Turn session rows into blocking chains. Tolerates NULL columns, blockers
 * missing from the rows, self references, duplicate edges and wait cycles.
 */
export function buildLockTree(rows: LockRow[]): LockReport {
  const sessions = new Map<number, LockRow>();
  for (const r of rows) sessions.set(r.pid, r);

  // pid -> direct blockers
  const blockers = new Map<number, number[]>();
  for (const r of rows) {
    const list = [...new Set((r.blocked_by ?? []).filter((p) => p !== r.pid))];
    if (list.length > 0) blockers.set(r.pid, list);
  }

  // Everything a session is (transitively) waiting on. Contains the session
  // itself only when it sits on a wait cycle. Memoized, iterative.
  const reachCache = new Map<number, Set<number>>();
  const reach = (start: number): Set<number> => {
    const cached = reachCache.get(start);
    if (cached) return cached;
    const seen = new Set<number>();
    const stack = [...(blockers.get(start) ?? [])];
    while (stack.length > 0) {
      const p = stack.pop() as number;
      if (seen.has(p)) continue;
      seen.add(p);
      for (const next of blockers.get(p) ?? []) stack.push(next);
    }
    reachCache.set(start, seen);
    return seen;
  };

  const inCycle = (pid: number): boolean => reach(pid).has(pid);
  const isRoot = (pid: number): boolean => !blockers.has(pid) || inCycle(pid);

  const waiterPids = [...blockers.keys()].sort((a, b) => a - b);

  const waiters: Waiter[] = waiterPids.map((pid) => {
    const r = sessions.get(pid) as LockRow;
    return {
      pid,
      usename: r.usename ?? null,
      application_name: r.application_name ?? null,
      query: r.query == null ? null : normalizeQuery(r.query),
      wait_ms: ms(r.wait_ms),
      wait_event_type: r.wait_event_type ?? null,
      wait_event: r.wait_event ?? null,
      lock: r.locktype ? { locktype: r.locktype, mode: r.mode ?? null, relation: r.relation ?? null } : null,
      direct_blockers: [...(blockers.get(pid) as number[])].sort((a, b) => a - b),
      root_blockers: [...reach(pid)].filter((p) => isRoot(p)).sort((a, b) => a - b),
    };
  });

  const rootPids = new Set<number>();
  for (const w of waiters) for (const p of w.root_blockers) rootPids.add(p);

  const root_blockers: RootBlocker[] = [...rootPids].map((pid) => {
    const r = sessions.get(pid);
    const victims = waiters.filter((w) => w.pid !== pid && reach(w.pid).has(pid));
    const waits = victims.map((v) => v.wait_ms).filter((v): v is number => v !== null);
    return {
      pid,
      known: r !== undefined,
      usename: r?.usename ?? null,
      application_name: r?.application_name ?? null,
      state: r?.state ?? null,
      query: r?.query == null ? null : normalizeQuery(r.query),
      xact_age_ms: ms(r?.xact_age_ms),
      blocked_count: victims.length,
      max_wait_ms: waits.length > 0 ? Math.max(...waits) : null,
      in_cycle: inCycle(pid),
    };
  });
  root_blockers.sort((a, b) => b.blocked_count - a.blocked_count || a.pid - b.pid);

  waiters.sort((a, b) => (b.wait_ms ?? -1) - (a.wait_ms ?? -1) || a.pid - b.pid);

  return {
    blocked_sessions: waiters.length,
    deadlock_suspected: waiterPids.some(inCycle),
    root_blockers,
    waiters,
  };
}
