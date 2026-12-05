SELECT
  date_trunc('HOUR', ts_ingesta) AS hora_ingesta_utc,
  count(*) AS eventos,
  round(percentile(latencia_s, 0.5), 2) AS latencia_p50_s,
  round(percentile(latencia_s, 0.95), 2) AS latencia_p95_s,
  round(percentile(latencia_s, 0.99), 2) AS latencia_p99_s,
  round(max(latencia_s), 2) AS latencia_max_s
FROM lima_transit.silver.posiciones
GROUP BY 1
ORDER BY 1
