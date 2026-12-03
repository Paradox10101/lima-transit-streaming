SELECT 'bronze.eventos_crudos' AS tabla, count(*) AS filas FROM lima_transit.bronze.eventos_crudos
UNION ALL SELECT 'silver.posiciones', count(*) FROM lima_transit.silver.posiciones
UNION ALL SELECT 'silver.eventos_rechazados', count(*) FROM lima_transit.silver.eventos_rechazados
UNION ALL SELECT 'gold.velocidad_tramo_5min', count(*) FROM lima_transit.gold.velocidad_tramo_5min
UNION ALL SELECT 'gold.episodios_congestion', count(*) FROM lima_transit.gold.episodios_congestion;

SELECT count(*) - count(DISTINCT get_json_object(valor, '$.evento_id')) AS duplicados_en_bronze
FROM lima_transit.bronze.eventos_crudos;

WITH crudos AS (
  SELECT DISTINCT get_json_object(valor, '$.evento_id') AS evento_id FROM lima_transit.bronze.eventos_crudos
)
SELECT count(*) AS descartados_por_watermark
FROM crudos
LEFT ANTI JOIN lima_transit.silver.posiciones USING (evento_id)
LEFT ANTI JOIN (SELECT DISTINCT evento_id FROM lima_transit.silver.eventos_rechazados WHERE evento_id IS NOT NULL) USING (evento_id);

SELECT regla, count(*) AS eventos
FROM lima_transit.silver.eventos_rechazados
LATERAL VIEW explode(reglas_fallidas) AS regla
GROUP BY regla
ORDER BY eventos DESC;

SELECT
  percentile(latencia_s, 0.5) AS latencia_p50_s,
  percentile(latencia_s, 0.95) AS latencia_p95_s,
  percentile(latencia_s, 0.99) AS latencia_p99_s,
  max(latencia_s) AS latencia_max_s
FROM lima_transit.silver.posiciones;

SELECT corredor, sentido, tramo_km, inicio, fin, duracion_min, velocidad_promedio_kmh
FROM lima_transit.gold.episodios_congestion
ORDER BY inicio DESC;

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
ORDER BY fallan DESC;
