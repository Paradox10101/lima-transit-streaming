SELECT
  corredor,
  count(*) AS ventanas,
  round(avg(velocidad_promedio_kmh), 1) AS velocidad_promedio_kmh,
  round(min(velocidad_promedio_kmh), 1) AS velocidad_minima_kmh,
  sum(eventos) AS eventos,
  round(avg(ocupacion_promedio), 3) AS ocupacion_promedio
FROM lima_transit.gold.velocidad_tramo_5min
GROUP BY corredor
ORDER BY corredor
