WITH crudos AS (
  SELECT DISTINCT get_json_object(valor, '$.evento_id') AS evento_id
  FROM lima_transit.bronze.eventos_crudos
),
rechazados AS (
  SELECT DISTINCT evento_id FROM lima_transit.silver.eventos_rechazados WHERE evento_id IS NOT NULL
)
SELECT count(*) AS descartados_por_watermark
FROM crudos
LEFT ANTI JOIN lima_transit.silver.posiciones USING (evento_id)
LEFT ANTI JOIN rechazados USING (evento_id)
