/**
 * Deterministic SQL normalizer for fingerprinting and for keeping literal
 * values (emails, ids, tokens) out of diagnostics output.
 *
 * Pure and dependency-free so it can be unit tested without a database.
 *
 *  - string literals ('x', E'x\n', $$x$$, $tag$x$tag$) and numeric constants
 *    become $1
 *  - existing $n placeholders (pg_stat_statements) become $1, so raw and
 *    already-normalized text produce the same fingerprint
 *  - IN (...) lists of constants/placeholders collapse to IN ($N)
 *  - comments are dropped, whitespace is collapsed
 *  - quoted identifiers ("Order 1") are left alone
 *
 * pg_stat_activity.query is cut at track_activity_query_size (1024 bytes by
 * default), so an unterminated string or comment runs to the end of the input
 * instead of leaking its tail.
 */

const TOKEN = new RegExp(
  [
    // comments: -- to end of line, /* ... */ (unterminated runs to the end)
    String.raw`(?<cmt>--[^\n]*|/\*[\s\S]*?(?:\*/|$))`,
    // quoted identifiers are kept verbatim
    String.raw`|(?<ident>"(?:[^"]|"")*(?:"|$))`,
    // literals
    String.raw`|(?<lit>`,
    String.raw`(?<![\w$])[eE]'(?:[^'\\]|\\[\s\S]|'')*(?:'|$)`, // E'..' with backslash escapes
    String.raw`|'(?:[^']|'')*(?:'|$)`, // standard string
    String.raw`|\$(?<tag>[A-Za-z_]\w*)?\$[\s\S]*?(?:\$\k<tag>\$|$)`, // $$..$$ / $tag$..$tag$
    String.raw`|\$\d+`, // $1 placeholder
    String.raw`|(?<![\w$.])(?:0[xX][0-9a-fA-F]+|(?:\d+(?:\.\d+)?|\.\d+)(?:[eE][+-]?\d+)?)(?!\w)`, // numbers
    String.raw`)`,
  ].join(''),
  'g',
);

const IN_LIST = /\bIN\s*\(\s*\$1(?:\s*,\s*\$1)*\s*\)/gi;

export function normalizeQuery(sql: string | null | undefined, maxLength = 500): string {
  if (!sql) return '';
  const flat = sql
    .replace(TOKEN, (match: string, ...args: unknown[]) => {
      const groups = args[args.length - 1] as { cmt?: string; ident?: string };
      if (groups.cmt !== undefined) return ' ';
      if (groups.ident !== undefined) return match;
      return '$1';
    })
    .replace(/\s+/g, ' ')
    .replace(IN_LIST, 'IN ($N)')
    .trim();
  return flat.length > maxLength ? `${flat.slice(0, maxLength - 3)}...` : flat;
}
