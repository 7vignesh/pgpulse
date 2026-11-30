-- ===========================================================================
-- Demo dataset: 5 tenants of different plans and sizes, ~300k events over the
-- last 30 days with a long-tail latency distribution and weighted endpoints,
-- methods and status codes. Deterministic row counts; values use random().
-- ===========================================================================

SELECT ensure_events_daily_partitions(7, 31);

INSERT INTO tenants (name, plan) VALUES
  ('acme',          'enterprise'),
  ('stripe-clone',  'pro'),
  ('devtools-co',   'pro'),
  ('hobby-blog',    'free'),
  ('indie-saas',    'free');

-- Weight per tenant (share of traffic), by name.
WITH weights(name, share) AS (
  VALUES ('acme', 0.45), ('stripe-clone', 0.25), ('devtools-co', 0.15),
         ('hobby-blog', 0.05), ('indie-saas', 0.10)
),
gen AS (
  SELECT g,
         random() AS r_tenant, random() AS r_ep, random() AS r_m,
         random() AS r_s, random() AS r_lat, random() AS r_ts, random() AS r_ua, random() AS r_meta
    FROM generate_series(1, 300000) AS g
),
cum AS (
  SELECT t.id, w.share,
         SUM(w.share) OVER (ORDER BY t.name) - w.share AS lo,
         SUM(w.share) OVER (ORDER BY t.name)           AS hi
    FROM tenants t JOIN weights w ON w.name = t.name
)
INSERT INTO events (tenant_id, endpoint, method, status_code, latency_ms,
                    user_agent, ip_address, metadata, ingested_at)
SELECT c.id,
       (ARRAY['/api/login','/api/login','/api/checkout','/api/products','/api/products',
              '/api/search','/api/search','/api/user/profile','/api/orders','/api/orders'])
         [1 + floor(g.r_ep * 10)::int],
       CASE WHEN g.r_m < 0.60 THEN 'GET' WHEN g.r_m < 0.90 THEN 'POST'
            WHEN g.r_m < 0.95 THEN 'PUT'  ELSE 'DELETE' END,
       CASE WHEN g.r_s < 0.90 THEN 200 WHEN g.r_s < 0.94 THEN 201 WHEN g.r_s < 0.96 THEN 400
            WHEN g.r_s < 0.975 THEN 404 WHEN g.r_s < 0.99 THEN 429 ELSE 500 END,
       floor(power(g.r_lat, 2) * 1990)::int + 10,
       (ARRAY['Mozilla/5.0 (Windows NT 10.0; Win64; x64) Chrome/120.0 Safari/537.36',
              'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) Version/17.1 Safari/605.1.15',
              'Mozilla/5.0 (iPhone; CPU iPhone OS 17_1 like Mac OS X) Mobile/15E148',
              'curl/8.4.0', 'PostmanRuntime/7.36.0'])[1 + floor(g.r_ua * 5)::int],
       ('203.0.113.' || (1 + floor(g.r_ts * 250)::int))::inet,
       CASE WHEN g.r_meta < 0.5 THEN '{}'::jsonb
            WHEN g.r_meta < 0.8 THEN '{"region":"us-east-1"}'::jsonb
            WHEN g.r_meta < 0.95 THEN '{"region":"eu-west-1"}'::jsonb
            ELSE '{"user_tier":"enterprise"}'::jsonb END,
       now() - (random() * interval '30 days')
  FROM gen g
  JOIN cum c ON g.r_tenant >= c.lo AND g.r_tenant < c.hi;

ANALYZE tenants;
ANALYZE events;
