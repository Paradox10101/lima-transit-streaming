SELECT corredor, sentido, tramo_km, inicio, fin, duracion_min, velocidad_promedio_kmh, eventos
FROM lima_transit.gold.episodios_congestion
ORDER BY inicio
