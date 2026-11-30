CREATE TABLE IF NOT EXISTS observed (
 event_id VARCHAR NOT NULL, version INTEGER NOT NULL CHECK (version > 0),
 processor VARCHAR NOT NULL, currency VARCHAR NOT NULL CHECK(currency IN ('USD','EUR')),
 batch VARCHAR NOT NULL, effective_day DATE NOT NULL, ingested_day DATE NOT NULL,
 kind VARCHAR NOT NULL CHECK(kind IN ('capture','refund','fee')),
 cents BIGINT NOT NULL CHECK (cents >= 0),
 CHECK (ingested_day >= effective_day),
 UNIQUE(event_id,version,processor,currency,batch,effective_day,kind,cents)
);
CREATE TABLE IF NOT EXISTS completed_runs (
 run_id VARCHAR PRIMARY KEY, content_sha VARCHAR NOT NULL,
 completed_at TIMESTAMPTZ DEFAULT current_timestamp
);
CREATE OR REPLACE VIEW quarantined AS
SELECT event_id,version,count(*) AS variants FROM observed GROUP BY event_id,version
HAVING count(*) > 1;
CREATE OR REPLACE VIEW canonical AS
SELECT o.* FROM observed o ANTI JOIN quarantined q USING(event_id,version)
QUALIFY row_number() OVER(PARTITION BY event_id ORDER BY version DESC)=1;
CREATE TABLE IF NOT EXISTS statements (
 batch VARCHAR NOT NULL, processor VARCHAR NOT NULL, currency VARCHAR NOT NULL,
 deposit BIGINT NOT NULL, PRIMARY KEY(batch,processor,currency)
);
CREATE OR REPLACE VIEW closes AS
WITH journal AS (
 SELECT batch,processor,currency,count(*) AS events,
 sum(CASE WHEN kind='capture' THEN cents ELSE -cents END) AS net,
 max(ingested_day - effective_day) AS late_days
 FROM canonical GROUP BY batch,processor,currency
), blocked AS (
 SELECT DISTINCT o.batch,o.processor,o.currency FROM observed o JOIN quarantined q USING(event_id,version)
)
SELECT coalesce(j.batch,s.batch) AS batch,
 coalesce(j.processor,s.processor) AS processor,coalesce(j.currency,s.currency) AS currency,
 coalesce(j.events,0) AS events,coalesce(j.net,0) AS net,s.deposit,
 coalesce(j.net,0)-s.deposit AS variance,coalesce(j.late_days,0) AS late_days,
 CASE WHEN b.batch IS NOT NULL THEN 'quarantine' WHEN s.batch IS NULL THEN 'missing_statement'
 WHEN coalesce(j.net,0)<>s.deposit THEN 'variance'
 ELSE 'balanced' END AS status
FROM journal j FULL JOIN statements s USING(batch,processor,currency)
LEFT JOIN blocked b ON b.batch=coalesce(j.batch,s.batch)
 AND b.processor=coalesce(j.processor,s.processor) AND b.currency=coalesce(j.currency,s.currency);
