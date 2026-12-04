SELECT regla, count(*) AS eventos
FROM lima_transit.silver.eventos_rechazados
LATERAL VIEW explode(reglas_fallidas) AS regla
GROUP BY regla
ORDER BY eventos DESC
