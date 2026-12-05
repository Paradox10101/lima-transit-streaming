#!/usr/bin/env bash
source "$(dirname "$0")/comun.sh"

preparar_cli_databricks

paso "Bundle de la alerta"
bundle_alerta PAUSED destroy --auto-approve || echo "La alerta no estaba desplegada"

paso "Bundle principal: pipeline con sus tablas, job de la ventana, SQL warehouse y secret scope"
bundle_principal destroy --auto-approve

paso "Catálogo lima_transit"
correr_sql "$RAIZ/databricks/bootstrap/borrar_catalogo.sql"

paso "Grupo de recursos $GRUPO: Event Hubs, workspace, Container Apps y registros"
az group delete --name "$GRUPO" --yes --no-wait
for intento in $(seq 1 60); do
  if [ "$(az group exists --name "$GRUPO")" = "false" ]; then
    break
  fi
  echo "Borrando... ($intento)"
  sleep 30
done
EXISTE="$(az group exists --name "$GRUPO")"
echo "¿Existe todavía el grupo? $EXISTE"
if [ "$EXISTE" = "true" ]; then
  echo "Azure sigue borrando el grupo por su cuenta, aunque se cierre esta sesión."
  echo "Para confirmarlo más tarde: az group exists --name $GRUPO"
fi
az group list --output table
