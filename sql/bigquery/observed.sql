-- Redeliveries can arrive on different days. Keep the first observation of
-- each distinct financial payload so a later duplicate cannot move its age.
SELECT
  event_id,
  version,
  processor,
  currency,
  batch,
  effective_day,
  MIN(ingested_day) AS ingested_day,
  kind,
  cents
FROM deliveries
GROUP BY event_id, version, processor, currency, batch, effective_day, kind, cents
