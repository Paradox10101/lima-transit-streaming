#!/usr/bin/env bash
set -euo pipefail

GRUPO="${GRUPO:-rg-lima-transit}"
UBICACION="${UBICACION:-westus2}"
DESPLIEGUE="lima-transit"
VERSION_CLI="1.27.0"
SCOPE="lima-transit"
RAIZ="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

paso() { printf '\n== %s\n' "$1"; }

salida() {
  az deployment group show --resource-group "$GRUPO" --name "$DESPLIEGUE" \
    --query "properties.outputs.$1.value" --output tsv
}

preparar_cli_databricks() {
  export PATH="$HOME/bin:$PATH"
  if ! command -v databricks >/dev/null || ! databricks version | grep -q "$VERSION_CLI"; then
    mkdir -p "$HOME/bin"
    curl -fsSL "https://github.com/databricks/cli/releases/download/v${VERSION_CLI}/databricks_cli_${VERSION_CLI}_linux_amd64.tar.gz" \
      | tar -xz -C "$HOME/bin"
  fi
  export DATABRICKS_HOST="https://$(salida workspaceUrl)"
  export DATABRICKS_AUTH_TYPE=azure-cli
  USUARIO="$(databricks current-user me --output json | python3 -c 'import json, sys; print(json.load(sys.stdin)["userName"])')"
  EH_NAMESPACE="$(salida ehNamespace)"
  EH_TOPICO="$(salida ehTopico)"
}

bundle_principal() {
  (cd "$RAIZ/databricks" && BUNDLE_VAR_eh_namespace="$EH_NAMESPACE" BUNDLE_VAR_eh_topico="$EH_TOPICO" \
    databricks bundle "$@" -t dev)
}

bundle_alerta() {
  local estado="$1"
  shift
  (cd "$RAIZ/databricks/alerta" && BUNDLE_VAR_correo_alertas="$USUARIO" BUNDLE_VAR_estado_alerta="$estado" \
    databricks bundle "$@" -t dev)
}

correr_sql() {
  local archivo="$1" nombre carpeta
  nombre="$(basename "$archivo" .sql)"
  carpeta="/Users/$USUARIO/lima-transit"
  databricks workspace mkdirs "$carpeta"
  databricks workspace import "$carpeta/$nombre" --file "$archivo" --language SQL --format SOURCE --overwrite
  python3 -c 'import json, sys; print(json.dumps({"run_name": "lima-transit-" + sys.argv[2], "tasks": [{"task_key": sys.argv[2], "notebook_task": {"notebook_path": sys.argv[1], "source": "WORKSPACE"}}]}))' \
    "$carpeta/$nombre" "$nombre" > /tmp/lima_transit_sql.json
  databricks jobs submit --json @/tmp/lima_transit_sql.json --output json > /dev/null
}
