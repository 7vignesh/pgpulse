import pg from 'pg';
import process from 'node:process';
import { parseArgs } from 'node:util';

/**
 * Contention simulator: produces realistic pg_stat_* telemetry on demand so
 * /internal/db-health (locks, slow_queries, connections) has something to show.
 *
 *   npm run simulate                       # all scenarios for 60 s
 *   npm run simulate -- --duration 30 --scenarios locks,idle
 *
 * Scenarios (all non-mutating: lock sessions only ever ROLLBACK, the rest are reads):
 *   locks    multi-hop blocking chain. A holds tenant 1 (and one event row)
 *            FOR UPDATE; B holds tenant 2 and waits on tenant 1; C waits on
 *            B. Extra waiters queue on tenant 1 and on the event row.
 *   seqscan  unindexed ILIKE / metadata::text scans over events
 *   idle     sessions left "idle in transaction" holding a snapshot
 *   burst    high-frequency parameterized point and range queries
 *
 * Connects with SIMULATE_DATABASE_URL (or --url); the default is the demo
 * sandbox from docker-compose.demo.yml. The role must bypass row-level
 * security on events (the demo superuser does). Refuses non-local hosts
 * unless --allow-remote is given, because it holds row locks.
 */

const { Client, Pool } = pg;

function fail(message: string): never {
  console.error(message);
  process.exit(1);
}

const DEFAULT_URL = 'postgres://pgpulse:pgpulse_secret@localhost:5433/pgpulse';
const ALL = ['locks', 'seqscan', 'idle', 'burst'] as const;
type Scenario = (typeof ALL)[number];

const { values } = parseArgs({
  options: {
    url: { type: 'string' },
    duration: { type: 'string', default: '60' },
    scenarios: { type: 'string', default: ALL.join(',') },
    waiters: { type: 'string', default: '2' },
    'idle-sessions': { type: 'string', default: '3' },
    'burst-workers': { type: 'string', default: '8' },
    'allow-remote': { type: 'boolean', default: false },
    help: { type: 'boolean', short: 'h', default: false },
  },
});

if (values.help) {
  console.log(`Usage: simulate-load [--duration SECONDS] [--scenarios ${ALL.join(',')}]
                     [--waiters N] [--idle-sessions N] [--burst-workers N]
                     [--url postgres://...] [--allow-remote]`);
  process.exit(0);
}

function positiveInt(name: string, raw: string | undefined): number {
  const n = Number(raw);
  if (!Number.isInteger(n) || n < 1) fail(`--${name} must be a positive integer, got '${raw}'`);
  return n;
}

const duration = positiveInt('duration', values.duration);
const waiterCount = positiveInt('waiters', values.waiters);
const idleCount = positiveInt('idle-sessions', values['idle-sessions']);
const burstWorkers = positiveInt('burst-workers', values['burst-workers']);
const scenarios = new Set<Scenario>(
  (values.scenarios as string).split(',').map((s) => {
    const name = s.trim() as Scenario;
    if (!ALL.includes(name)) fail(`unknown scenario '${s}'. Choose from: ${ALL.join(', ')}`);
    return name;
  }),
);

const url = values.url ?? process.env.SIMULATE_DATABASE_URL ?? DEFAULT_URL;
const host = new URL(url).hostname;
if (!values['allow-remote'] && !['localhost', '127.0.0.1', '::1', '[::1]'].includes(host)) {
  fail(`refusing to run against non-local host '${host}' (it holds row locks); pass --allow-remote to override`);
}

// --- plumbing ---------------------------------------------------------------

const sleep = (ms: number): Promise<void> => new Promise((r) => setTimeout(r, ms));

let stopping = false;
let wake: () => void = () => {};
const stopSignal = new Promise<void>((r) => { wake = r; });
const stop = (): void => { stopping = true; wake(); };
process.on('SIGINT', stop);
process.on('SIGTERM', stop);

const clients: pg.Client[] = [];
// Fire-and-forget statements that stay blocked for the whole run.
const blocked: Promise<unknown>[] = [];

async function session(role: string): Promise<pg.Client> {
  const c = new Client({ connectionString: url, application_name: `pgpulse-sim:${role}` });
  c.on('error', () => { /* connection killed (e.g. by an operator): not fatal */ });
  await c.connect();
  clients.push(c);
  return c;
}

/** Issue a statement that is expected to block; failures are swallowed on shutdown. */
function waitOn(c: pg.Client, sql: string, params: unknown[] = []): void {
  blocked.push(c.query(sql, params).catch(() => undefined));
}

const stats = { burst: 0, scans: 0 };

// --- scenarios --------------------------------------------------------------

async function locks(): Promise<void> {
  const setup = await session('setup');
  const { rows: tenants } = await setup.query<{ id: string }>('SELECT id FROM tenants ORDER BY name LIMIT 2');
  if (tenants.length < 2) throw new Error('need at least 2 tenants; is the demo database seeded?');
  const [t1, t2] = [tenants[0].id, tenants[1].id];
  const { rows: ev } = await setup.query<{ id: string; ingested_at: string }>(
    'SELECT id, ingested_at::text AS ingested_at FROM events WHERE tenant_id = $1 ORDER BY ingested_at DESC LIMIT 1',
    [t1],
  );
  if (ev.length === 0) throw new Error('no events for the first tenant; is the demo database seeded?');
  // Keep the timestamp as text: a JS Date truncates microseconds and would miss the row.
  const [evId, evAt] = [ev[0].id, ev[0].ingested_at];

  const a = await session('lock-holder');
  await a.query('BEGIN');
  await a.query('SELECT id FROM tenants WHERE id = $1 FOR UPDATE', [t1]);
  await a.query('SELECT id FROM events WHERE id = $1 AND ingested_at = $2::timestamptz FOR UPDATE', [evId, evAt]);

  const b = await session('lock-middle');
  await b.query('BEGIN');
  await b.query('SELECT id FROM tenants WHERE id = $1 FOR UPDATE', [t2]);
  waitOn(b, 'UPDATE tenants SET plan = plan WHERE id = $1', [t1]);
  await sleep(150);

  const c = await session('lock-tail');
  await c.query('BEGIN');
  waitOn(c, 'UPDATE tenants SET plan = plan WHERE id = $1', [t2]);

  for (let i = 0; i < waiterCount; i++) {
    const w = await session(`lock-waiter-${i + 1}`);
    await w.query('BEGIN');
    if (i % 2 === 0) waitOn(w, 'UPDATE tenants SET plan = plan WHERE id = $1', [t1]);
    else waitOn(w, 'UPDATE events SET latency_ms = latency_ms WHERE id = $1 AND ingested_at = $2::timestamptz', [evId, evAt]);
    await sleep(50);
  }
}

async function idle(): Promise<void> {
  for (let i = 0; i < idleCount; i++) {
    const c = await session(`idle-in-tx-${i + 1}`);
    await c.query('BEGIN');
    await c.query('SELECT count(*) FROM tenants');
  }
}

async function seqscan(pool: pg.Pool): Promise<void> {
  const queries = [
    `SELECT endpoint, count(*) FROM events WHERE user_agent ILIKE $1 GROUP BY endpoint`,
    `SELECT status_code, count(*) FROM events WHERE metadata::text LIKE $1 GROUP BY status_code`,
  ];
  const patterns = ['%curl%', '%iPhone%', '%region%eu-west%', '%Postman%'];
  for (let i = 0; !stopping; i++) {
    await pool.query(queries[i % 2], [patterns[i % patterns.length]]);
    stats.scans++;
    await sleep(200);
  }
}

async function burst(pool: pg.Pool): Promise<void> {
  const { rows: keys } = await pool.query<{ id: string; api_key: string }>('SELECT id, api_key FROM tenants');
  const pick = (): { id: string; api_key: string } => keys[Math.floor(Math.random() * keys.length)];
  const workers = Array.from({ length: burstWorkers }, async () => {
    while (!stopping) {
      const t = pick();
      const r = Math.random();
      if (r < 0.5) {
        await pool.query('SELECT id, name, plan FROM tenants WHERE api_key = $1', [t.api_key]);
      } else if (r < 0.8) {
        await pool.query(
          `SELECT endpoint, count(*), avg(latency_ms) FROM events
            WHERE tenant_id = $1 AND ingested_at > now() - ($2::int * interval '1 minute') GROUP BY endpoint`,
          [t.id, 5 + Math.floor(Math.random() * 120)],
        );
      } else {
        await pool.query(
          'SELECT count(*) FROM events WHERE tenant_id = $1 AND status_code = ANY($2::int[]) AND ingested_at > now() - interval \'1 day\'',
          [t.id, [500, 429, 404].slice(0, 1 + Math.floor(Math.random() * 3))],
        );
      }
      stats.burst++;
      await sleep(5);
    }
  });
  await Promise.all(workers);
}

// --- main -------------------------------------------------------------------

async function main(): Promise<void> {
  console.log(`simulate-load: ${[...scenarios].join(', ')} for ${duration}s against ${host} (Ctrl-C to stop early)`);
  const pool = new Pool({ connectionString: url, max: burstWorkers + 2, application_name: 'pgpulse-sim:load' });
  pool.on('error', () => { /* idle client dropped */ });
  const loops: Promise<void>[] = [];

  try {
    if (scenarios.has('locks')) await locks();
    if (scenarios.has('idle')) await idle();
    if (scenarios.has('seqscan')) loops.push(seqscan(pool));
    if (scenarios.has('burst')) loops.push(burst(pool));
    console.log(`running: ${clients.length} sessions; inspect with  curl -s -H "Authorization: Bearer $INTERNAL_API_TOKEN" localhost:3000/internal/db-health`);

    const deadline = Date.now() + duration * 1000;
    while (!stopping && Date.now() < deadline) {
      await Promise.race([sleep(5000), stopSignal]);
      if (!stopping) console.log(`  t+${Math.round(duration - (deadline - Date.now()) / 1000)}s  burst queries: ${stats.burst}  scans: ${stats.scans}`);
    }
  } finally {
    stop();
    // Roll back in creation order so each waiter acquires its lock after its
    // blocker is gone and then releases it, instead of hanging on shutdown.
    await Promise.allSettled(clients.map((c) => c.query('ROLLBACK')));
    await Promise.allSettled(blocked);
    await Promise.allSettled(loops);
    await Promise.allSettled(clients.map((c) => c.end()));
    await pool.end();
  }
  console.log(`done: ${stats.burst} burst queries, ${stats.scans} scans; all transactions rolled back`);
}

main().then(
  () => process.exit(0),
  (err) => {
    console.error(err instanceof Error ? err.message : String(err));
    process.exit(1);
  },
);
