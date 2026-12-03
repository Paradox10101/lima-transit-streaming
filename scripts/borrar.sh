#!/usr/bin/env bash
source "$(dirname "$0")/comun.sh"

preparar_cli_databricks

paso "Recursos del bundle: pipeline con sus tablas, warehouse, alerta y secret scope"
cd "$RAIZ/databricks"
databricks bundle destroy -t dev --auto-approve

paso "Catálogo lima_transit"
correr_sql "$RAIZ/databricks/bootstrap/borrar_catalogo.sql"

paso "Grupo de recursos $GRUPO: Event Hubs, workspace, Container Apps y registros"
az group delete --name "$GRUPO" --yes
echo "¿Existe todavía el grupo? $(az group exists --name "$GRUPO")"
