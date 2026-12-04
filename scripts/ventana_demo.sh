#!/usr/bin/env bash
source "$(dirname "$0")/comun.sh"

MINUTOS="${MINUTOS:-60}"
CADA_MIN="${CADA_MIN:-3}"
SIMULADOR="${SIMULADOR:-azure}"

preparar_cli_databricks

if [ "$SIMULADOR" = "azure" ]; then
  paso "Simulador en Container Apps: $(salida jobSimulador)"
  az extension add --name containerapp --upgrade --only-show-errors
  az containerapp job start --resource-group "$GRUPO" --name "$(salida jobSimulador)" --output table
  sleep 60
fi

paso "Primera corrida del pipeline: crea las tablas de Bronze, Silver y Gold"
bundle_principal run lima_streaming

paso "Alerta de congestión activa durante la ventana"
bundle_alerta UNPAUSED deploy
pausar_alerta() {
  paso "Alerta pausada otra vez"
  bundle_alerta PAUSED deploy > /dev/null
}
trap pausar_alerta EXIT

paso "Pipeline cada $CADA_MIN minutos durante $MINUTOS minutos"
FIN=$(( $(date +%s) + MINUTOS * 60 ))
while [ "$(date +%s)" -lt "$FIN" ]; do
  sleep $(( CADA_MIN * 60 ))
  echo "Corrida de las $(date -u +%H:%M) UTC"
  bundle_principal run lima_streaming
done

paso "Espera de 8 minutos y corrida final, para cerrar las últimas ventanas de Gold"
sleep 480
bundle_principal run lima_streaming
echo "Siguiente paso: bash scripts/evidencia.sh"
