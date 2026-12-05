from datetime import datetime, timedelta, timezone

import pytest
from pipeline_local import a_utc, cargar

pytest.importorskip("pyspark")

SILVER = "lima_transit.silver.posiciones"
VENTANAS = "lima_transit.gold.velocidad_tramo_5min"
BASE = datetime(2026, 12, 5, 4, 0, tzinfo=timezone.utc)
ESQUEMA_SILVER = (
    "bus_id STRING, corredor STRING, sentido STRING, ts_evento TIMESTAMP, lat DOUBLE, lon DOUBLE, km_ruta DOUBLE, "
    "tramo_km INT, velocidad_kmh DOUBLE, pasajeros INT, ocupacion DOUBLE, latencia_s DOUBLE"
)
ESQUEMA_VENTANAS = (
    "inicio TIMESTAMP, fin TIMESTAMP, corredor STRING, sentido STRING, tramo_km INT, velocidad_promedio_kmh DOUBLE, eventos LONG"
)


def minuto(n):
    return BASE + timedelta(minutes=n)


def posicion(bus, minutos, velocidad, km=3.4, ocupacion=0.5, latencia=0.1):
    return (bus, "via_expresa", "ida", minuto(minutos), -12.1, -77.0, km, int(km), velocidad, 45, ocupacion, latencia)


def gold(spark, posiciones=(), ventanas=()):
    tablas = {
        SILVER: spark.createDataFrame(list(posiciones), ESQUEMA_SILVER),
        VENTANAS: spark.createDataFrame(list(ventanas), ESQUEMA_VENTANAS),
    }
    return cargar("gold.py", spark, tablas)


def ventana(inicio_min, velocidad, tramo=5, corredor="via_expresa", sentido="ida", eventos=20):
    return (minuto(inicio_min), minuto(inicio_min + 5), corredor, sentido, tramo, velocidad, eventos)


def test_ventanas_de_cinco_minutos_por_tramo(spark):
    modulo = gold(spark, posiciones=[posicion("VE-01", 1, 10.0), posicion("VE-02", 3, 20.0), posicion("VE-01", 6, 30.0)])
    filas = modulo["velocidad_tramo_5min"]().orderBy("inicio").collect()
    assert [(a_utc(f.inicio), a_utc(f.fin)) for f in filas] == [(minuto(0), minuto(5)), (minuto(5), minuto(10))]
    assert [(f.velocidad_promedio_kmh, f.eventos, f.buses) for f in filas] == [(15.0, 2, 2), (30.0, 1, 1)]
    assert filas[0].tramo_km == 3


def test_estado_actual_toma_la_ultima_posicion_de_cada_bus(spark):
    modulo = gold(spark, posiciones=[posicion("VE-01", 1, 10.0, km=1.0), posicion("VE-01", 9, 40.0, km=4.0)])
    fila = modulo["estado_actual_buses"]().collect()[0]
    assert (fila.bus_id, a_utc(fila.ts_evento), fila.km_ruta, fila.velocidad_kmh) == ("VE-01", minuto(9), 4.0, 40.0)


def test_un_episodio_une_ventanas_lentas_seguidas(spark):
    modulo = gold(spark, ventanas=[ventana(0, 2.0), ventana(5, 3.0), ventana(10, 4.0)])
    episodio = modulo["episodios_congestion"]().collect()[0]
    assert (a_utc(episodio.inicio), a_utc(episodio.fin), episodio.duracion_min, episodio.eventos) == (minuto(0), minuto(15), 15.0, 60)
    assert episodio.velocidad_promedio_kmh == pytest.approx(3.0)


def test_menos_de_15_minutos_no_es_episodio(spark):
    modulo = gold(spark, ventanas=[ventana(0, 2.0), ventana(5, 3.0)])
    assert modulo["episodios_congestion"]().count() == 0


def test_una_ventana_rapida_o_un_hueco_cortan_el_episodio(spark):
    ventanas = [
        ventana(0, 2.0), ventana(5, 2.0), ventana(10, 30.0), ventana(15, 2.0), ventana(20, 2.0), ventana(25, 2.0),
        ventana(0, 2.0, tramo=7), ventana(5, 2.0, tramo=7), ventana(15, 2.0, tramo=7), ventana(20, 2.0, tramo=7),
    ]
    filas = gold(spark, ventanas=ventanas)["episodios_congestion"]().collect()
    assert [(f.tramo_km, a_utc(f.inicio), a_utc(f.fin)) for f in filas] == [(5, minuto(15), minuto(30))]


def test_los_sentidos_y_los_corredores_no_se_mezclan(spark):
    ventanas = [ventana(0, 2.0), ventana(5, 2.0, sentido="vuelta"), ventana(10, 2.0, corredor="javier_prado")]
    assert gold(spark, ventanas=ventanas)["episodios_congestion"]().count() == 0
