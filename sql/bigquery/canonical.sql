-- Remove equivocal versions before ranking so a clean older version survives.
SELECT
  o.event_id,
  o.version,
  o.processor,
  o.currency,
  o.batch,
  o.effective_day,
  o.ingested_day,
  o.kind,
  o.cents
FROM observed AS o
LEFT JOIN contested AS q
  ON o.event_id = q.event_id AND o.version = q.version
WHERE q.event_id IS NULL
QUALIFY ROW_NUMBER() OVER (PARTITION BY o.event_id ORDER BY o.version DESC) = 1
