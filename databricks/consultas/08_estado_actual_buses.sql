SELECT corredor, count(*) AS buses, round(avg(velocidad_kmh), 1) AS velocidad_promedio_kmh, max(ts_evento) AS ultimo_evento
FROM lima_transit.gold.estado_actual_buses
GROUP BY corredor
ORDER BY corredor
