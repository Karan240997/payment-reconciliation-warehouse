WITH journal AS (
  SELECT
    batch,
    processor,
    currency,
    COUNT(*) AS events,
    SUM(CASE WHEN kind = 'capture' THEN cents ELSE -cents END) AS net,
    MAX(DATE_DIFF(ingested_day, effective_day, DAY)) AS late_days
  FROM canonical
  GROUP BY batch, processor, currency
),
blocked AS (
  -- Include every candidate destination and any surviving fallback close.
  SELECT o.batch, o.processor, o.currency
  FROM observed AS o
  JOIN contested AS q ON o.event_id = q.event_id AND o.version = q.version
  UNION DISTINCT
  SELECT c.batch, c.processor, c.currency
  FROM canonical AS c
  JOIN contested AS q ON c.event_id = q.event_id
),
close_keys AS (
  SELECT batch, processor, currency FROM journal
  UNION DISTINCT
  SELECT batch, processor, currency FROM statements
  UNION DISTINCT
  SELECT batch, processor, currency FROM blocked
)
SELECT
  k.batch,
  k.processor,
  k.currency,
  COALESCE(j.events, 0) AS events,
  COALESCE(j.net, 0) AS net,
  s.deposit,
  COALESCE(j.net, 0) - s.deposit AS variance,
  COALESCE(j.late_days, 0) AS late_days,
  CASE
    WHEN b.batch IS NOT NULL THEN 'quarantine'
    WHEN s.batch IS NULL THEN 'missing_statement'
    WHEN COALESCE(j.net, 0) <> s.deposit THEN 'variance'
    ELSE 'balanced'
  END AS status
FROM close_keys AS k
LEFT JOIN journal AS j USING (batch, processor, currency)
LEFT JOIN statements AS s USING (batch, processor, currency)
LEFT JOIN blocked AS b USING (batch, processor, currency)
