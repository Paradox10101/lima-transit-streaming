import json
from datetime import datetime, timedelta, timezone

import pytest

from lima_sim.__main__ import main
from lima_sim.emisores import parametros_kafka
from lima_sim.modelo import CAPACIDAD, Configuracion, Congestion, Simulador
from lima_sim.rutas import cargar_corredores

LIMA = {"lat": (-12.35, -11.70), "lon": (-77.25, -76.70)}
INICIO = datetime(2026, 12, 3, 13, 0, tzinfo=timezone.utc)
SIN_ANOMALIAS = dict(prob_duplicado=0, prob_atrasado=0, prob_gps_invalido=0, prob_campo_nulo=0, prob_inicio_congestion=0)


@pytest.fixture(scope="module")
def corredores():
    return cargar_corredores()


def en_lima(lat, lon):
    return LIMA["lat"][0] <= lat <= LIMA["lat"][1] and LIMA["lon"][0] <= lon <= LIMA["lon"][1]


def test_tres_corredores_con_su_longitud_real(corredores):
    longitudes = {codigo: round(c.longitud_m / 1000, 1) for codigo, c in corredores.items()}
    assert set(longitudes) == {"javier_prado", "via_expresa", "panamericana_sur"}
    assert longitudes["javier_prado"] == pytest.approx(10.7, abs=0.3)
    assert longitudes["via_expresa"] == pytest.approx(9.0, abs=0.3)
    assert longitudes["panamericana_sur"] == pytest.approx(32.1, abs=0.5)


def test_posiciones_dentro_de_lima(corredores):
    for corredor in corredores.values():
        for fraccion in (0, 0.25, 0.5, 0.75, 1):
            assert en_lima(*corredor.posicion(corredor.longitud_m * fraccion))
        assert corredor.posicion(-50) == corredor.puntos[0]


def test_misma_semilla_mismos_eventos(corredores):
    a = Simulador(corredores, semilla=7, inicio=INICIO)
    b = Simulador(corredores, semilla=7, inicio=INICIO)
    assert [a.paso() for _ in range(20)] == [b.paso() for _ in range(20)]


def test_esquema_y_rangos_sin_anomalias(corredores):
    sim = Simulador(corredores, Configuracion(**SIN_ANOMALIAS), semilla=1, inicio=INICIO)
    for _ in range(200):
        for clave, evento in sim.paso():
            assert clave == evento["bus_id"]
            assert set(evento) == {"evento_id", "bus_id", "corredor", "sentido", "ts_evento", "lat", "lon", "km_ruta",
                                   "velocidad_kmh", "pasajeros", "capacidad", "version_esquema"}
            assert en_lima(evento["lat"], evento["lon"])
            assert 0 <= evento["pasajeros"] <= CAPACIDAD
            assert 0 < evento["velocidad_kmh"] <= 80
            assert evento["sentido"] in ("ida", "vuelta")
            assert evento["ts_evento"].endswith("Z")
    for bus in sim.buses:
        assert 0 <= bus.recorrido_m <= corredores[bus.corredor].longitud_m


def test_veintiun_buses_por_defecto(corredores):
    sim = Simulador(corredores, semilla=3, inicio=INICIO)
    assert len(sim.buses) == 21
    assert {b.bus_id for b in sim.buses if b.corredor == "via_expresa"} == {f"VE-{n:02d}" for n in range(1, 8)}


def test_duplicados_repiten_el_mismo_evento(corredores):
    config = Configuracion(**{**SIN_ANOMALIAS, "prob_duplicado": 1.0})
    sim = Simulador(corredores, config, semilla=2, inicio=INICIO)
    salida = sim.paso()
    ids = [evento["evento_id"] for _, evento in salida]
    assert len(ids) == 2 * len(sim.buses)
    assert len(set(ids)) == len(sim.buses)


def test_atrasados_llegan_despues_con_su_hora_original(corredores):
    config = Configuracion(**{**SIN_ANOMALIAS, "prob_atrasado": 1.0, "atraso_s": (120, 120)})
    sim = Simulador(corredores, config, semilla=4, inicio=INICIO)
    assert sim.paso() == []
    for _ in range(int(120 / config.intervalo_s) - 1):
        assert all(datetime.fromisoformat(e["ts_evento"]) < sim.reloj for _, e in sim.paso())
    llegados = sim.paso()
    primeros = [e for _, e in llegados if e["ts_evento"] == "2026-12-03T13:00:05.000Z"]
    assert len(primeros) == len(sim.buses)


def test_congestion_baja_la_velocidad(corredores):
    sim = Simulador(corredores, Configuracion(**SIN_ANOMALIAS), semilla=5, inicio=INICIO)
    fin = INICIO + timedelta(hours=1)
    sim.congestiones = [Congestion(c, -1, corredores[c].longitud_m + 1, fin) for c in corredores]
    for _ in range(3):
        for _, evento in sim.paso():
            assert evento["velocidad_kmh"] <= 4.5


def test_gps_invalido_y_nulos_se_inyectan(corredores):
    config = Configuracion(**{**SIN_ANOMALIAS, "prob_gps_invalido": 1.0, "prob_campo_nulo": 1.0})
    sim = Simulador(corredores, config, semilla=6, inicio=INICIO)
    for _, evento in sim.paso():
        assert (evento["lat"], evento["lon"]) == (0.0, 0.0)
        assert evento["velocidad_kmh"] is None or evento["pasajeros"] is None


def test_parametros_kafka_desde_cadena_de_conexion():
    cadena = "Endpoint=sb://ehns-demo.servicebus.windows.net/;SharedAccessKeyName=envio;SharedAccessKey=abc=;EntityPath=posiciones-buses"
    configuracion, entidad = parametros_kafka(cadena)
    assert configuracion["bootstrap.servers"] == "ehns-demo.servicebus.windows.net:9093"
    assert configuracion["sasl.username"] == "$ConnectionString"
    assert configuracion["sasl.password"] == cadena
    assert entidad == "posiciones-buses"
    with pytest.raises(ValueError):
        parametros_kafka("SharedAccessKey=abc")


def test_en_tiempo_real_espera_antes_de_emitir(monkeypatch, capsys):
    import lima_sim.__main__ as principal

    registro = []

    class EmisorDePrueba:
        def enviar(self, clave, evento):
            registro.append("envio")

        def cerrar(self):
            pass

    monkeypatch.setattr(principal, "crear_emisor", lambda args: EmisorDePrueba())
    monkeypatch.setattr(principal.time, "sleep", lambda segundos: registro.append("espera"))
    principal.main(["--duracion-min", "0.25", "--semilla", "3"])
    assert registro[0] == "espera"
    assert registro.count("espera") == 3
    capsys.readouterr()


def test_main_genera_archivo_sin_esperar(tmp_path, capsys):
    destino = tmp_path / "eventos.jsonl"
    main(["--destino", "archivo", "--archivo", str(destino), "--duracion-min", "1", "--sin-espera", "--semilla", "9"])
    lineas = destino.read_text(encoding="utf-8").splitlines()
    resumen = json.loads(capsys.readouterr().err)["resumen"]
    assert len(lineas) == resumen["eventos_emitidos"]
    assert resumen["eventos_generados"] == 21 * 12
