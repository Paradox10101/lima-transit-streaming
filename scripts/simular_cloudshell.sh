#!/usr/bin/env bash
source "$(dirname "$0")/comun.sh"

MINUTOS="${MINUTOS:-15}"

paso "Dependencias del simulador"
python3 -m pip install --user --quiet -r "$RAIZ/simulador/requirements.txt"

paso "Simulador hacia Event Hubs por $MINUTOS minutos"
EVENTHUB_CONNECTION_STRING="$(az eventhubs eventhub authorization-rule keys list --resource-group "$GRUPO" \
  --namespace-name "$(salida ehNamespace)" --eventhub-name "$(salida ehTopico)" \
  --authorization-rule-name "$(salida reglaEnvio)" --query primaryConnectionString --output tsv)"
export EVENTHUB_CONNECTION_STRING
EVENTHUB_TOPICO="$(salida ehTopico)"
export EVENTHUB_TOPICO
cd "$RAIZ/simulador"
python3 -m lima_sim --destino kafka --duracion-min "$MINUTOS"
