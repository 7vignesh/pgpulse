import { describe, it, expect } from 'vitest';
import { normalizeQuery } from '../src/collectors/normalize.js';

describe('normalizeQuery', () => {
  it('replaces string and numeric literals with $1', () => {
    expect(normalizeQuery(`SELECT * FROM tenants WHERE name = 'acme' AND plan = 'pro' LIMIT 10`)).toBe(
      'SELECT * FROM tenants WHERE name = $1 AND plan = $1 LIMIT $1',
    );
    expect(normalizeQuery('SELECT 1.5, 2e3, -4, 0x1F, .5')).toBe('SELECT $1, $1, -$1, $1, $1');
  });

  it('handles doubled quotes, E-strings and dollar quoting', () => {
    expect(normalizeQuery(`WHERE e = 'o''brien@x.com'`)).toBe('WHERE e = $1');
    expect(normalizeQuery(String.raw`WHERE b = E'a\'b' AND c = 1`)).toBe('WHERE b = $1 AND c = $1');
    expect(normalizeQuery(`WHERE a = $$it's$$ AND b = $tag$x'y$tag$`)).toBe('WHERE a = $1 AND b = $1');
  });

  it('collapses IN lists of any length to the same text', () => {
    const a = normalizeQuery('SELECT 1 FROM t WHERE id IN (1, 2, 3)');
    const b = normalizeQuery('SELECT 1 FROM t WHERE id IN (7)');
    const c = normalizeQuery(`SELECT 1 FROM t WHERE id in ('a','b')`);
    expect(a).toBe('SELECT $1 FROM t WHERE id IN ($N)');
    expect(b).toBe(a);
    expect(c).toBe(a);
  });

  it('treats raw and pg_stat_statements text as the same fingerprint', () => {
    expect(normalizeQuery('SELECT * FROM t WHERE api_key = $1 AND x IN ($2, $3)')).toBe(
      normalizeQuery(`SELECT * FROM t WHERE api_key = 'k-123' AND x IN (4, 5, 6)`),
    );
  });

  it('keeps identifiers, including digits and quoted names', () => {
    expect(normalizeQuery('SELECT t1.col2 FROM events_2026_01 t1 WHERE id = 5')).toBe(
      'SELECT t1.col2 FROM events_2026_01 t1 WHERE id = $1',
    );
    expect(normalizeQuery('SELECT "Order 1", "a""b" FROM "My Table" WHERE x = 3')).toBe(
      'SELECT "Order 1", "a""b" FROM "My Table" WHERE x = $1',
    );
  });

  it('does not treat comment text or quote characters in comments as SQL', () => {
    expect(normalizeQuery("SELECT 1 -- it's 'secret' 42\nFROM t /* 'x' 9 */ WHERE a = 2")).toBe(
      'SELECT $1 FROM t WHERE a = $1',
    );
  });

  it('collapses whitespace and is idempotent', () => {
    const once = normalizeQuery("SELECT  a,\n\t b\n FROM   t WHERE x = 'v' AND y IN (1,2)");
    expect(once).toBe('SELECT a, b FROM t WHERE x = $1 AND y IN ($N)');
    expect(normalizeQuery(once)).toBe(once);
  });

  it('never leaks the tail of an unterminated literal or comment', () => {
    // pg_stat_activity.query is cut at track_activity_query_size (1024 bytes).
    expect(normalizeQuery(`SELECT * FROM users WHERE email = 'alice@exa`)).toBe('SELECT * FROM users WHERE email = $1');
    expect(normalizeQuery('SELECT 1 /* secret token abc')).toBe('SELECT $1');
    expect(normalizeQuery(`SELECT $$half`)).toBe('SELECT $1');
  });

  it('is safe on empty, null and undefined input', () => {
    expect(normalizeQuery('')).toBe('');
    expect(normalizeQuery(null)).toBe('');
    expect(normalizeQuery(undefined)).toBe('');
    expect(normalizeQuery('   \n ')).toBe('');
    expect(normalizeQuery('-- only a comment')).toBe('');
  });

  it('caps the output length', () => {
    const out = normalizeQuery(`SELECT ${'col_name, '.repeat(200)}x FROM t`, 40);
    expect(out).toHaveLength(40);
    expect(out.endsWith('...')).toBe(true);
  });

  it('stays linear on long adversarial input', () => {
    const start = Date.now();
    normalizeQuery(`SELECT ${"'a''".repeat(20_000)}`);
    normalizeQuery(`SELECT ${'/*'.repeat(20_000)}`);
    normalizeQuery(`SELECT ${'$a$'.repeat(20_000)}`);
    expect(Date.now() - start).toBeLessThan(2000);
  });
});
