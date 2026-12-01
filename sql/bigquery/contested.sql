SELECT event_id, version, COUNT(*) AS variants
FROM observed
GROUP BY event_id, version
HAVING COUNT(*) > 1
