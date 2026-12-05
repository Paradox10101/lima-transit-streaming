SELECT regla, count(*) AS filas, count(DISTINCT evento_id) AS eventos_distintos
FROM lima_transit.silver.eventos_rechazados
LATERAL VIEW explode(reglas_fallidas) AS regla
GROUP BY regla
ORDER BY eventos_distintos DESC
