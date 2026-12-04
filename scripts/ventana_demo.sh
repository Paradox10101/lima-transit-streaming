#!/usr/bin/env bash
source "$(dirname "$0")/comun.sh"

SIMULADOR="${SIMULADOR:-azure}"

preparar_cli_databricks

if [ "$SIMULADOR" = "azure" ]; then
  paso "Simulador en Container Apps: $(salida jobSimulador), 60 minutos"
  az extension add --name containerapp --upgrade --only-show-errors
  az containerapp job start --resource-group "$GRUPO" --name "$(salida jobSimulador)" --output table
  sleep 60
fi

paso "Primera corrida del pipeline: crea las tablas de Bronze, Silver y Gold"
bundle_principal run lima_streaming

paso "Alerta de congestión activa"
bundle_alerta UNPAUSED deploy

paso "Ventana de demostración como job de Databricks (corre sola en Azure)"
bundle_principal run lima_ventana --no-wait

echo
echo "La ventana dura unos 70 minutos y no depende de esta sesión: puede cerrar Cloud Shell."
echo "Avance: en Databricks, Jobs & Pipelines > lima_transit_ventana."
echo "Al terminar: bash scripts/evidencia.sh"
echo "Si no va a borrar todo el mismo día: bash scripts/pausar_alerta.sh"
