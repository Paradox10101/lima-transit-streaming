#!/usr/bin/env bash
source "$(dirname "$0")/comun.sh"

preparar_cli_databricks

paso "Alerta de congestión pausada"
bundle_alerta PAUSED deploy
