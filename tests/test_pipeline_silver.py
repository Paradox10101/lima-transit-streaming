import json
import sys
import uuid
from datetime import datetime, timedelta, timezone

import pytest
from pipeline_local import aplicar_expectativas, cargar, ejecutar, flujo

from lima_sim.modelo import Configuracion, Simulador
from lima_sim.rutas import cargar_corredores

pytest.importorskip("pyspark")
pytestmark = pytest.mark.skipif(
    sys.platform == "win32",
    reason=(
        "En Windows, Spark necesita las bibliotecas nativas de Hadoop (winutils) para leer archivos en streaming; "
        "estas pruebas corren en Linux y en GitHub Actions"
    ),
)

BRONZE = "lima_transit.bronze.eventos_crudos"
ESQUEMA_BRONZE = "valor STRING, particion INT, desplazamiento LONG, ts_ingesta TIMESTAMP"
INICIO = datetime(2026, 12, 5, 3, 46, tzinfo=timezone.utc)
SIN_ANOMALIAS = dict(prob_duplicado=0, prob_atrasado=0, prob_gps_invalido=0, prob_campo_nulo=0, prob_inicio_congestion=0)
PASOS = 3
BUSES = 21


def eventos(**cambios):
    simulador = Simulador(cargar_corredores(), Configuracion(**{**SIN_ANOMALIAS, **cambios}), semilla=8, inicio=INICIO)
    return [evento for _ in range(PASOS) for _, evento in simulador.paso()]


class Silver:
    def __init__(self, spark, carpeta, lista):
        filas = [
            (json.dumps(evento), i % 2, i, datetime.fromisoformat(evento["ts_evento"]) + timedelta(milliseconds=100))
            for i, evento in enumerate(lista)
        ]
        self._spark = spark
        self._carpeta = carpeta
        self._modulo = cargar("silver.py", spark, {BRONZE: flujo(spark, filas, ESQUEMA_BRONZE, carpeta / "bronze")})

    def _tabla(self, nombre):
        consulta = f"{nombre}_{uuid.uuid4().hex}"
        return ejecutar(self._spark, self._modulo[nombre](), consulta, self._carpeta / consulta)

    def posiciones_sin_reglas(self):
        return self._tabla("posiciones")

    def posiciones(self):
        reglas = self._modulo["_registro"]["posiciones"]["descartar_si_falla"]
        return aplicar_expectativas(self.posiciones_sin_reglas(), reglas)

    def rechazados(self):
        return self._tabla("eventos_rechazados")


def test_eventos_sin_fallas_pasan_todas_las_reglas(spark, tmp_path):
    silver = Silver(spark, tmp_path, eventos())
    assert silver.posiciones().count() == BUSES * PASOS
    assert silver.rechazados().count() == 0


def test_gps_en_cero_falla_solo_la_regla_de_gps(spark, tmp_path):
    silver = Silver(spark, tmp_path, eventos(prob_gps_invalido=1.0))
    assert {tuple(fila.reglas_fallidas) for fila in silver.rechazados().collect()} == {("gps_en_lima",)}
    assert silver.posiciones().count() == 0


def test_campos_vacios_fallan_la_regla_de_su_campo(spark, tmp_path):
    lista = eventos(prob_campo_nulo=1.0)
    esperadas = {e["evento_id"]: ("velocidad_valida",) if e["velocidad_kmh"] is None else ("pasajeros_validos",) for e in lista}
    rechazados = Silver(spark, tmp_path, lista).rechazados().collect()
    assert {fila.evento_id: tuple(fila.reglas_fallidas) for fila in rechazados} == esperadas


def test_la_cuarentena_conserva_el_mensaje_y_su_offset(spark, tmp_path):
    lista = eventos(prob_gps_invalido=1.0)
    rechazado = Silver(spark, tmp_path, lista).rechazados().orderBy("desplazamiento").first()
    assert rechazado.desplazamiento == 0
    assert json.loads(rechazado.valor) == lista[0]


def test_silver_deja_una_sola_copia_de_cada_duplicado(spark, tmp_path):
    lista = eventos(prob_duplicado=1.0)
    assert len(lista) == 2 * BUSES * PASOS
    posiciones = Silver(spark, tmp_path, lista).posiciones_sin_reglas()
    assert posiciones.count() == BUSES * PASOS
    assert posiciones.select("evento_id").distinct().count() == BUSES * PASOS


def test_silver_calcula_tramo_ocupacion_y_latencia(spark, tmp_path):
    lista = eventos()
    por_id = {e["evento_id"]: e for e in lista}
    for fila in Silver(spark, tmp_path, lista).posiciones().collect():
        evento = por_id[fila.evento_id]
        assert fila.tramo_km == int(evento["km_ruta"])
        assert fila.ocupacion == pytest.approx(round(evento["pasajeros"] / evento["capacidad"], 3))
        assert fila.latencia_s == pytest.approx(0.1)
