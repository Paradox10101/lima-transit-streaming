#!/usr/bin/env bash
source "$(dirname "$0")/comun.sh"

MINUTOS="${MINUTOS:-60}"
CADA_MIN="${CADA_MIN:-3}"
SIMULADOR="${SIMULADOR:-azure}"

preparar_cli_databricks
cd "$RAIZ/databricks"

pausar_alerta() {
  paso "Alerta pausada otra vez"
  BUNDLE_VAR_estado_alerta=PAUSED databricks bundle deploy -t dev > /dev/null
}
trap pausar_alerta EXIT

paso "Alerta activa durante la ventana"
BUNDLE_VAR_estado_alerta=UNPAUSED databricks bundle deploy -t dev > /dev/null

if [ "$SIMULADOR" = "azure" ]; then
  paso "Simulador en Container Apps por $(salida jobSimulador)"
  az containerapp job start --resource-group "$GRUPO" --name "$(salida jobSimulador)" --output none
fi

paso "Pipeline cada $CADA_MIN minutos durante $MINUTOS minutos"
FIN=$(( $(date +%s) + MINUTOS * 60 ))
while [ "$(date +%s)" -lt "$FIN" ]; do
  databricks bundle run -t dev lima_streaming
  sleep $(( CADA_MIN * 60 ))
done

paso "Corrida final para cerrar las últimas ventanas"
databricks bundle run -t dev lima_streaming
