SELECT e.dataset, e.name AS regla, sum(e.passed_records) AS pasan, sum(e.failed_records) AS fallan
FROM (
  SELECT explode(from_json(
    details:flow_progress:data_quality:expectations,
    'array<struct<name: string, dataset: string, passed_records: bigint, failed_records: bigint>>'
  )) AS e
  FROM event_log(TABLE(lima_transit.silver.posiciones))
  WHERE event_type = 'flow_progress'
)
GROUP BY e.dataset, e.name
ORDER BY fallan DESC
