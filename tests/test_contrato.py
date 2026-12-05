import ast
import json
from datetime import datetime, timezone
from pathlib import Path

import pytest

from lima_sim.modelo import Configuracion, Simulador
from lima_sim.rutas import cargar_corredores

jsonschema = pytest.importorskip("jsonschema")

RAIZ = Path(__file__).resolve().parent.parent
CONTRATO = json.loads((RAIZ / "contratos" / "evento_posicion.schema.json").read_text(encoding="utf-8"))
VALIDADOR = jsonschema.Draft202012Validator(CONTRATO, format_checker=jsonschema.Draft202012Validator.FORMAT_CHECKER)
INICIO = datetime(2026, 12, 5, 3, 46, tzinfo=timezone.utc)
SIN_ANOMALIAS = dict(prob_duplicado=0, prob_atrasado=0, prob_gps_invalido=0, prob_campo_nulo=0, prob_inicio_congestion=0)
TIPOS_SPARK = {"STRING": {"string"}, "TIMESTAMP": {"string"}, "DOUBLE": {"number"}, "INT": {"integer"}}


def eventos(**cambios):
    simulador = Simulador(cargar_corredores(), Configuracion(**{**SIN_ANOMALIAS, **cambios}), semilla=5, inicio=INICIO)
    return [evento for _ in range(5) for _, evento in simulador.paso()]


def constante_de_silver(nombre):
    arbol = ast.parse((RAIZ / "databricks" / "src" / "transformations" / "silver.py").read_text(encoding="utf-8"))
    for nodo in arbol.body:
        if isinstance(nodo, ast.Assign) and any(isinstance(t, ast.Name) and t.id == nombre for t in nodo.targets):
            return ast.literal_eval(nodo.value)
    raise LookupError(nombre)


def test_el_contrato_es_un_json_schema_valido():
    jsonschema.Draft202012Validator.check_schema(CONTRATO)


def test_los_eventos_sin_fallas_cumplen_el_contrato():
    for evento in eventos():
        assert list(VALIDADOR.iter_errors(evento)) == []


@pytest.mark.parametrize("falla", ["prob_gps_invalido", "prob_campo_nulo"])
def test_las_fallas_inyectadas_rompen_el_contrato(falla):
    for evento in eventos(**{falla: 1.0}):
        assert list(VALIDADOR.iter_errors(evento))


def test_el_contrato_y_el_esquema_de_silver_tienen_los_mismos_campos_y_tipos():
    columnas = {}
    for definicion in constante_de_silver("ESQUEMA").split(","):
        nombre, tipo = definicion.strip().split(" ", 1)
        columnas[nombre] = tipo.strip()
    propiedades = CONTRATO["properties"]
    assert set(columnas) == set(propiedades) == set(CONTRATO["required"])
    for nombre, tipo in columnas.items():
        assert propiedades[nombre]["type"] in TIPOS_SPARK[tipo], nombre
