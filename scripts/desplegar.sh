#!/usr/bin/env bash
source "$(dirname "$0")/comun.sh"

IMAGEN="${IMAGEN_SIMULADOR:-}"
SIMULADOR=false
if [ -n "$IMAGEN" ]; then SIMULADOR=true; fi

paso "Grupo de recursos $GRUPO en $UBICACION"
az group create --name "$GRUPO" --location "$UBICACION" --output none

paso "Validación de la plantilla Bicep"
az deployment group validate --resource-group "$GRUPO" --template-file "$RAIZ/infra/main.bicep" \
  --parameters desplegarSimulador="$SIMULADOR" imagenSimulador="$IMAGEN" --output none

paso "Infraestructura: Event Hubs, workspace serverless de Databricks y, si hay imagen, el job del simulador"
az deployment group create --resource-group "$GRUPO" --name "$DESPLIEGUE" --template-file "$RAIZ/infra/main.bicep" \
  --parameters desplegarSimulador="$SIMULADOR" imagenSimulador="$IMAGEN" --output none

paso "CLI de Databricks"
preparar_cli_databricks

paso "Catálogo y schemas, con SQL en un job serverless de una sola corrida"
if ! correr_sql "$RAIZ/databricks/bootstrap/crear_catalogo.sql"; then
  echo "No se pudo crear el catálogo por SQL. Créelo en Catalog Explorer con Use default storage y vuelva a correr este script."
  exit 1
fi

paso "Bundle: secret scope, pipeline, warehouse y alerta (pausada)"
cd "$RAIZ/databricks"
databricks bundle validate -t dev
databricks bundle deploy -t dev

paso "Cadena de conexión de solo escucha, guardada en el secret scope"
CONEXION="$(az eventhubs eventhub authorization-rule keys list --resource-group "$GRUPO" \
  --namespace-name "$(salida ehNamespace)" --eventhub-name "$(salida ehTopico)" \
  --authorization-rule-name "$(salida reglaEscucha)" --query primaryConnectionString --output tsv)"
databricks secrets put-secret "$SCOPE" conexion-escucha --string-value "$CONEXION"
unset CONEXION

paso "Listo"
echo "Workspace: $DATABRICKS_HOST"
echo "Event Hubs: $(salida ehNamespace) / $(salida ehTopico)"
echo "Job del simulador: ${SIMULADOR}"
