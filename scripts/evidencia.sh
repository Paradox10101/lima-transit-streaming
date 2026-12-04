#!/usr/bin/env bash
source "$(dirname "$0")/comun.sh"

preparar_cli_databricks
az extension add --name containerapp --upgrade --only-show-errors
export BUNDLE_VAR_eh_namespace="$EH_NAMESPACE" BUNDLE_VAR_eh_topico="$EH_TOPICO"

DESTINO="$HOME/evidencia_lima_transit_$(date -u +%Y%m%d_%H%M).md"
cd "$RAIZ/databricks"
python3 "$RAIZ/scripts/evidencia.py" "$GRUPO" "$EH_NAMESPACE" "$(salida jobSimulador)" "$DESTINO"
