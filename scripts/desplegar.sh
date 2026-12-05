#!/usr/bin/env bash
source "$(dirname "$0")/comun.sh"

IMAGEN="${IMAGEN_SIMULADOR:-}"
SIMULADOR=false
if [ -n "$IMAGEN" ]; then SIMULADOR=true; fi

paso "Proveedores de recursos de la suscripción"
for proveedor in Microsoft.EventHub Microsoft.Databricks Microsoft.App Microsoft.OperationalInsights Microsoft.Insights; do
  az provider register --namespace "$proveedor" --wait --output none
  echo "$proveedor: $(az provider show --namespace "$proveedor" --query registrationState --output tsv)"
done

paso "Grupo de recursos $GRUPO en $UBICACION"
az group create --name "$GRUPO" --location "$UBICACION" --output none

paso "Validación de la plantilla Bicep"
az deployment group validate --resource-group "$GRUPO" --template-file "$RAIZ/infra/main.bicep" \
  --parameters desplegarSimulador="$SIMULADOR" imagenSimulador="$IMAGEN" --output none

paso "Infraestructura: Event Hubs, workspace serverless de Databricks y, si hay imagen, el job del simulador"
az deployment group create --resource-group "$GRUPO" --name "$DESPLIEGUE" --template-file "$RAIZ/infra/main.bicep" \
  --parameters desplegarSimulador="$SIMULADOR" imagenSimulador="$IMAGEN" --output none
az deployment group show --resource-group "$GRUPO" --name "$DESPLIEGUE" --query properties.outputs --output table

paso "CLI de Databricks"
preparar_cli_databricks
databricks version

paso "Catálogo y schemas, con SQL en un job serverless de una sola corrida"
if ! correr_sql "$RAIZ/databricks/bootstrap/crear_catalogo.sql"; then
  echo "No se pudo crear el catálogo por SQL. Créelo en Catalog Explorer con Use default storage y vuelva a correr este script."
  exit 1
fi
databricks schemas list lima_transit --output json | python3 -c 'import json, sys; print("Schemas:", ", ".join(s["name"] for s in json.load(sys.stdin)))'

paso "Bundle principal: secret scope, pipeline y SQL warehouse"
bundle_principal validate
bundle_principal deploy

paso "Cadena de conexión de solo escucha, guardada en el secret scope"
CONEXION="$(az eventhubs eventhub authorization-rule keys list --resource-group "$GRUPO" \
  --namespace-name "$EH_NAMESPACE" --eventhub-name "$EH_TOPICO" \
  --authorization-rule-name "$(salida reglaEscucha)" --query primaryConnectionString --output tsv)"
databricks secrets put-secret "$SCOPE" conexion-escucha --string-value "$CONEXION"
unset CONEXION
databricks secrets list-secrets "$SCOPE" --output json | python3 -c 'import json, sys; print("Secretos:", ", ".join(s["key"] for s in json.load(sys.stdin)))'

paso "Listo"
echo "Workspace: $DATABRICKS_HOST"
echo "Event Hubs: $EH_NAMESPACE / $EH_TOPICO"
echo "Job del simulador: $SIMULADOR"
echo "Siguiente paso: bash scripts/ventana_demo.sh"
