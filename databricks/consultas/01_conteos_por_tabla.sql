SELECT 'bronze.eventos_crudos' AS tabla, count(*) AS filas FROM lima_transit.bronze.eventos_crudos
UNION ALL SELECT 'silver.posiciones', count(*) FROM lima_transit.silver.posiciones
UNION ALL SELECT 'silver.eventos_rechazados', count(*) FROM lima_transit.silver.eventos_rechazados
UNION ALL SELECT 'gold.velocidad_tramo_5min', count(*) FROM lima_transit.gold.velocidad_tramo_5min
UNION ALL SELECT 'gold.estado_actual_buses', count(*) FROM lima_transit.gold.estado_actual_buses
UNION ALL SELECT 'gold.episodios_congestion', count(*) FROM lima_transit.gold.episodios_congestion
