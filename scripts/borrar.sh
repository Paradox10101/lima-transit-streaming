#!/usr/bin/env bash
source "$(dirname "$0")/comun.sh"

preparar_cli_databricks

paso "Bundle de la alerta"
bundle_alerta PAUSED destroy --auto-approve || echo "La alerta no estaba desplegada"

paso "Bundle principal: pipeline con sus tablas, SQL warehouse y secret scope"
bundle_principal destroy --auto-approve

paso "Catálogo lima_transit"
correr_sql "$RAIZ/databricks/bootstrap/borrar_catalogo.sql"

paso "Grupo de recursos $GRUPO: Event Hubs, workspace, Container Apps y registros"
az group delete --name "$GRUPO" --yes
echo "¿Existe todavía el grupo? $(az group exists --name "$GRUPO")"
az group list --output table
