SELECT
  count(*) AS mensajes_en_bronze,
  count(DISTINCT get_json_object(valor, '$.evento_id')) AS eventos_distintos,
  count(*) - count(DISTINCT get_json_object(valor, '$.evento_id')) AS duplicados
FROM lima_transit.bronze.eventos_crudos
